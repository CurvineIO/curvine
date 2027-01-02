// Copyright 2026 OPPO.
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

//! Single-threaded durable journal append and reopen microbenchmark.
//! Run: cargo run --release -p curvine-raft --example journal_backend_bench -- 10000
//! This does not model a cluster, concurrent requests, or compaction.

use curvine_config::{JournalConf, LogBackend};
use curvine_raft::raft::storage::{LogStorage, LogStore};
use curvine_runtime::common::Utils;
use raft::eraftpb::Entry;
use raft::Storage;
use std::time::Instant;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count: u64 = std::env::args()
        .nth(1)
        .as_deref()
        .unwrap_or("10000")
        .parse()?;
    if count == 0 {
        return Err("count must be positive".into());
    }
    for backend in [LogBackend::Rocksdb, LogBackend::RaftEngine] {
        let root = std::env::temp_dir().join(format!("curvine-journal-bench-{}", Utils::rand_id()));
        let conf = JournalConf {
            journal_dir: root.to_string_lossy().into_owned(),
            log_backend: backend,
            ..Default::default()
        };
        let store = LogStore::from_conf(&conf, true);
        let payload: Vec<u8> = (0..256).map(|i| ((i * 31 + 17) % 251) as u8).collect();
        let mut samples = Vec::with_capacity(count as usize);
        let start = Instant::now();
        for index in 1..=count {
            let entry = Entry {
                index,
                term: 1,
                data: payload.clone(),
                ..Default::default()
            };
            let started = Instant::now();
            store.append(&[entry])?;
            samples.push(started.elapsed());
        }
        let elapsed = start.elapsed();
        drop(store);
        let started = Instant::now();
        let store = LogStore::from_conf(&conf, false);
        store.initial_state()?;
        let reopen = started.elapsed();
        assert_eq!(store.last_index()?, count);
        drop(store);
        samples.sort_unstable();
        let p99 = samples[((count as usize * 99).div_ceil(100)).saturating_sub(1)];
        println!("{backend:?}: entries={count}, bytes/entry=256, entries/s={:.1}, append p99={:.3}ms, reopen={:.3}ms", count as f64 / elapsed.as_secs_f64(), p99.as_secs_f64() * 1000.0, reopen.as_secs_f64() * 1000.0);
        std::fs::remove_dir_all(root)?;
    }
    Ok(())
}
