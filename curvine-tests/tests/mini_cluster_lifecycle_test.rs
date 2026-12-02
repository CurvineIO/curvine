// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A dropped `MiniCluster` must leave nothing running.
//!
//! Reported as #2689: every test in `replication_test` started a cluster that
//! was never stopped, so open file descriptors and threads grew with the number
//! of tests and the last one failed with `TooManyOpenFiles` under the default
//! 1024 soft limit. This binary holds a single test on purpose: it measures the
//! whole process, so a concurrently running cluster in the same binary would
//! blur the counts.

#[cfg(target_os = "linux")]
mod linux {
    use curvine_tests::Testing;
    use std::time::{Duration, Instant};

    /// How long a shut-down cluster has to release everything it held.
    const RELEASE_TIMEOUT: Duration = Duration::from_secs(30);

    /// Slack above the baseline for one-time process setup: the logger's file
    /// and appender thread, the metrics singletons, and the test harness. A
    /// cluster that is not stopped holds far more than this (measured: ~120
    /// descriptors and ~350 threads per master+3 workers).
    const FD_SLACK: usize = 24;
    const THREAD_SLACK: usize = 16;

    /// Open descriptors and live threads of this process.
    fn counts() -> (usize, usize) {
        let fds = std::fs::read_dir("/proc/self/fd")
            .expect("this test is Linux-only")
            .count();
        let threads = std::fs::read_dir("/proc/self/task")
            .expect("this test is Linux-only")
            .count();
        (fds, threads)
    }

    /// What a leaked cluster left behind, grouped so a failure names the holder
    /// instead of only counting it.
    fn residue() -> String {
        let mut threads: Vec<String> = Vec::new();
        if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
            for entry in entries.flatten() {
                let comm = std::path::Path::new("/proc/self/task")
                    .join(entry.file_name())
                    .join("comm");
                if let Ok(name) = std::fs::read_to_string(comm) {
                    threads.push(name.trim().to_string());
                }
            }
        }
        threads.sort();

        // Group descriptors by target so runtime and RocksDB handles stand out
        // from plain files.
        let mut fds: std::collections::BTreeMap<String, usize> = Default::default();
        if let Ok(entries) = std::fs::read_dir("/proc/self/fd") {
            for entry in entries.flatten() {
                let target = std::fs::read_link(entry.path())
                    .map(|path| path.to_string_lossy().into_owned())
                    .unwrap_or_default();
                let kind = if target.starts_with("socket:") {
                    "socket".to_string()
                } else if target.starts_with("anon_inode:") {
                    "anon_inode".to_string()
                } else if target.starts_with("pipe:") {
                    "pipe".to_string()
                } else {
                    target
                        .rsplit_once('/')
                        .map(|(dir, _)| dir.to_string())
                        .unwrap_or_else(|| "<none>".to_string())
                };
                *fds.entry(kind).or_default() += 1;
            }
        }

        format!("threads {threads:?}; descriptors {fds:?}")
    }

    #[test]
    fn dropping_a_cluster_releases_its_descriptors_and_threads() {
        let (base_fds, base_threads) = counts();

        {
            let testing = Testing::builder().default().workers(2).build().unwrap();
            let cluster = testing.start_cluster().unwrap();

            // A live cluster must be visibly holding resources, otherwise the
            // assertion below would pass without proving anything.
            let (live_fds, live_threads) = counts();
            assert!(
                live_fds > base_fds + FD_SLACK,
                "a running cluster must hold descriptors: baseline {base_fds}, running {live_fds}"
            );
            assert!(
                live_threads > base_threads + THREAD_SLACK,
                "a running cluster must hold threads: baseline {base_threads}, running {live_threads}"
            );

            // `Testing` keeps the cluster alive, so both handles have to go.
            drop(cluster);
            drop(testing);
        }

        let deadline = Instant::now() + RELEASE_TIMEOUT;
        loop {
            let (fds, threads) = counts();
            if fds <= base_fds + FD_SLACK && threads <= base_threads + THREAD_SLACK {
                return;
            }
            if Instant::now() >= deadline {
                panic!(
                    "a dropped cluster still held {} descriptors and {} threads \
                     after {}s (baseline {base_fds} descriptors, {base_threads} threads); \
                     the mini cluster was not shut down: {}",
                    fds.saturating_sub(base_fds),
                    threads.saturating_sub(base_threads),
                    RELEASE_TIMEOUT.as_secs(),
                    residue()
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}
