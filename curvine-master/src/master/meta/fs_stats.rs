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

use crate::master::{Master, MasterMetrics};
use curvine_core_error::CommonResult;
use std::sync::atomic::{AtomicI64, Ordering};

/// File system statistics tracker for maintaining real-time counts
/// of files and directories without expensive traversal operations.
///
/// The instance-local atomics are the authoritative source for `counts()`;
/// the `inode_*_num` Prometheus gauges are the exported mirror kept in
/// sync by `apply`. Production constructs exactly one instance per
/// master, so the two always agree there; independent instances (tests)
/// stay isolated from the shared gauges.
#[derive(Debug)]
pub struct FileSystemStats {
    metrics: &'static MasterMetrics,
    file_count: AtomicI64,
    dir_count: AtomicI64,
}

impl FileSystemStats {
    pub fn new() -> CommonResult<Self> {
        Ok(Self {
            metrics: Master::get_metrics()?,
            file_count: AtomicI64::new(0),
            dir_count: AtomicI64::new(0),
        })
    }

    pub fn increment_file_count(&self) {
        self.apply(1, 0);
    }

    pub fn increment_dir_count(&self) {
        self.apply(0, 1);
    }

    pub fn decrement_file_count(&self) {
        self.apply(-1, 0);
    }

    pub fn add_file_count(&self, count: i64) {
        self.apply(count, 0);
    }

    pub fn add_dir_count(&self, count: i64) {
        self.apply(0, count);
    }

    /// Single funnel for all counter mutators so the instance-local
    /// atomics and the exported gauges can never diverge.
    fn apply(&self, delta_file: i64, delta_dir: i64) {
        if delta_file != 0 {
            self.file_count.fetch_add(delta_file, Ordering::Relaxed);
            self.metrics.inode_file_num.add(delta_file);
        }
        if delta_dir != 0 {
            self.dir_count.fetch_add(delta_dir, Ordering::Relaxed);
            self.metrics.inode_dir_num.add(delta_dir);
        }
    }

    pub fn counts(&self) -> (i64, i64) {
        (
            self.dir_count.load(Ordering::Relaxed),
            self.file_count.load(Ordering::Relaxed),
        )
    }

    /// Overwrite both counts. Only sound when no inode mutation can
    /// interleave (bootstrap tree scans); the isolation test relies on it
    /// to prove per-instance independence.
    pub fn set_counts(&self, file_count: i64, dir_count: i64) {
        self.file_count.store(file_count, Ordering::Relaxed);
        self.dir_count.store(dir_count, Ordering::Relaxed);
        self.metrics.inode_file_num.set(file_count);
        self.metrics.inode_dir_num.set(dir_count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_are_scoped_to_the_filesystem_stats_instance() -> CommonResult<()> {
        Master::init_test_metrics();
        let first = FileSystemStats::new()?;
        let second = FileSystemStats::new()?;

        first.set_counts(900, 300);
        second.set_counts(0, 1);

        assert_eq!(first.counts(), (300, 900));
        assert_eq!(second.counts(), (1, 0));
        Ok(())
    }
}
