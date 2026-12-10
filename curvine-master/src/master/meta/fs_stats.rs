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
        self.file_count.fetch_add(1, Ordering::Relaxed);
        self.metrics.inode_file_num.inc();
    }

    pub fn increment_dir_count(&self) {
        self.dir_count.fetch_add(1, Ordering::Relaxed);
        self.metrics.inode_dir_num.inc()
    }

    pub fn decrement_file_count(&self) {
        self.file_count.fetch_sub(1, Ordering::Relaxed);
        self.metrics.inode_file_num.dec();
    }

    pub fn add_file_count(&self, count: i64) {
        self.file_count.fetch_add(count, Ordering::Relaxed);
        self.metrics.inode_file_num.add(count);
    }

    pub fn add_dir_count(&self, count: i64) {
        self.dir_count.fetch_add(count, Ordering::Relaxed);
        self.metrics.inode_dir_num.add(count)
    }

    pub fn counts(&self) -> (i64, i64) {
        (
            self.dir_count.load(Ordering::Relaxed),
            self.file_count.load(Ordering::Relaxed),
        )
    }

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
