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

use crate::master::meta::inode::ttl::ttl_bucket::{TtlBucket, TtlBucketList};
use crate::master::meta::inode::ttl::InodeTtlExecutor;
use curvine_error::{FsError, FsResult};
use curvine_runtime::common::LocalTime;
use log::{debug, info, warn};
use std::sync::Arc;

// TTL Checker Module
//
// This module provides the core TTL (Time-To-Live) checking and cleanup functionality.
// It processes expired inodes using a bucket-based approach for efficient batch operations.
//
// Key Features:
// - Bucket-based expiration processing for efficient batch operations
// - Atomic inode removal with rollback protection
// - Two-tier bucket management with sorted processing by time
// - Error handling and recovery mechanisms
// - Background cleanup integration
//
// Design Notes:
// The checker uses a two-phase approach:
// 1. Bucket scanning phase: Identify all expired buckets
// 2. Inode processing phase: Process each expired inode individually
//
// Rollback protection ensures that partially processed buckets can be safely
// recovered in case of failures or interruptions.

/// Inodes that could not be cleaned yet and are re-inserted in batches.
///
/// Coalescing them into the current interval bucket keeps the scan moving, and
/// flushing in chunks bounds how many ids one lock acquisition has to carry, so
/// writers are not starved while a long backlog is restored.
const DEFERRED_FLUSH_BATCH: usize = 1024;

/// Counters for one cleanup pass.
#[derive(Debug, Default)]
struct TtlCleanupStats {
    buckets: usize,
    executed: u64,
    deferred: u64,
    reindexed: u64,
    dropped: u64,
    missing: u64,
    failed: u64,
    not_serving_skipped: u64,
}

impl TtlCleanupStats {
    fn total_processed(&self) -> u64 {
        self.executed
            + self.deferred
            + self.reindexed
            + self.dropped
            + self.missing
            + self.failed
            + self.not_serving_skipped
    }
}

/// What one popped bucket left behind for the pass that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BucketOutcome {
    /// Every id in the bucket was handed to the executor.
    Done,
    /// The pass lost its serving state; `unvisited` ids in the bucket were
    /// never looked at and the guard restores them on drop.
    Demoted { unvisited: usize },
}

/// Owns one popped bucket and puts its leftover inodes back if the pass is
/// interrupted, so a demotion mid-bucket cannot lose them.
struct ActiveBucketGuard<'a> {
    list: &'a TtlBucketList,
    bucket: Option<Arc<TtlBucket>>,
}

impl<'a> ActiveBucketGuard<'a> {
    fn new(list: &'a TtlBucketList, bucket: Arc<TtlBucket>) -> Self {
        Self {
            list,
            bucket: Some(bucket),
        }
    }

    fn bucket(&self) -> &TtlBucket {
        self.bucket
            .as_deref()
            .expect("active bucket guard is empty")
    }
}

impl Drop for ActiveBucketGuard<'_> {
    fn drop(&mut self) {
        if let Some(bucket) = self.bucket.take() {
            self.list.put_back(&bucket);
        }
    }
}

pub struct InodeTtlChecker {
    bucket_list: Arc<TtlBucketList>,
    action_executor: InodeTtlExecutor,
}

impl InodeTtlChecker {
    /// Create checker with external bucket list (for integration with InodeStore)
    pub fn new(
        action_executor: InodeTtlExecutor,
        bucket_list: Arc<TtlBucketList>,
    ) -> FsResult<Self> {
        Ok(Self {
            bucket_list,
            action_executor,
        })
    }

    pub fn is_serving(&self) -> bool {
        self.action_executor.is_serving()
    }

    pub fn is_stop(&self) -> bool {
        self.action_executor.is_stop()
    }

    pub fn cleanup_once(&self) -> FsResult<i64> {
        let start_time = LocalTime::mills() as i64;
        let expired_keys = self.bucket_list.expired_bucket_keys_at(start_time);
        if expired_keys.is_empty() {
            return Ok(0);
        }

        let mut stats = TtlCleanupStats::default();
        // Still-expired inodes are coalesced into this pass's interval instead
        // of the historical bucket they came from. Re-inserting the original
        // bucket revived a bucket that expired days ago, on every pass, so the
        // bucket map grew without bound while the same inodes were deferred
        // forever. The current interval keeps them in the future, where the
        // next pass picks them up once the deferral reason is gone.
        let mut deferred_ids = Vec::new();

        // Newest bucket first: an inode's expiry follows its mtime, so children
        // are usually bucketed after their parent directory. Cleaning the
        // newest bucket first therefore hits child files before the parent that
        // contains them, and a directory tree can be emptied in one pass.
        for index in (0..expired_keys.len()).rev() {
            if !self.is_serving() {
                // Demoted mid-pass: leave the untouched buckets alone so the new
                // leader inherits the original expiry times.
                stats.not_serving_skipped += self
                    .bucket_list
                    .count_inodes_in_buckets(&expired_keys[..=index]);
                break;
            }

            let key = expired_keys[index];
            let Some(bucket) = self.bucket_list.take_bucket(key) else {
                continue;
            };
            stats.buckets += 1;

            let guard = ActiveBucketGuard::new(&self.bucket_list, bucket);
            let outcome = self.process_expired_bucket(
                guard.bucket(),
                start_time,
                &mut stats,
                &mut deferred_ids,
            );
            if let BucketOutcome::Demoted { unvisited } = outcome {
                // The ids this bucket never reached and every older bucket are
                // still queued for the next pass, so both count as skipped.
                stats.not_serving_skipped += unvisited as u64
                    + self
                        .bucket_list
                        .count_inodes_in_buckets(&expired_keys[..index]);
                break;
            }
        }

        if !deferred_ids.is_empty() {
            self.bucket_list
                .requeue_batch_if_absent(&mut deferred_ids, start_time);
        }

        if stats.buckets > 0 {
            info!(
                "ttl cleanup: buckets={}, executed={}, deferred={}, reindexed={}, dropped={}, \
                 missing={}, failed={}, not_serving_skipped={}, spend={}ms",
                stats.buckets,
                stats.executed,
                stats.deferred,
                stats.reindexed,
                stats.dropped,
                stats.missing,
                stats.failed,
                stats.not_serving_skipped,
                LocalTime::mills() as i64 - start_time,
            );
        }

        Ok(stats.total_processed() as i64)
    }

    /// Flushes the deferred backlog once it fills a batch, so one lock
    /// acquisition never has to carry a whole backlog.
    fn flush_deferred_if_full(&self, deferred_ids: &mut Vec<i64>, start_time: i64) {
        if deferred_ids.len() >= DEFERRED_FLUSH_BATCH {
            self.bucket_list
                .requeue_batch_if_absent(deferred_ids, start_time);
            deferred_ids.clear();
        }
    }

    /// Processes one popped bucket. [`BucketOutcome::Demoted`] means the pass
    /// lost its serving state, so the remaining buckets belong to the new leader.
    fn process_expired_bucket(
        &self,
        bucket: &TtlBucket,
        start_time: i64,
        stats: &mut TtlCleanupStats,
        deferred_ids: &mut Vec<i64>,
    ) -> BucketOutcome {
        // Drain first: whatever is still in the bucket when the guard drops is
        // restored, so the pass has to re-add only the ids it did not reach.
        let mut ids: Vec<i64> = bucket.drain().iter().copied().collect();
        // Descending id order: inode ids are allocated in creation order, so a
        // child always has a larger id than its parent. Removing children first
        // lets one pass collapse a whole expired directory tree instead of
        // deferring the parent until the next interval.
        ids.sort_unstable();

        let total = ids.len();
        let mut remaining = total;
        while remaining > 0 {
            remaining -= 1;
            let inode_id = ids[remaining];

            if !self.is_serving() {
                // Re-index only the ids this pass never looked at. The guard
                // puts the bucket back on drop; already visited ids keep the
                // state the executor left them in.
                bucket.extend(ids[..=remaining].iter().copied());
                // Reported, not counted here: one place owns the counter, so a
                // later assignment cannot overwrite what this bucket skipped.
                return BucketOutcome::Demoted {
                    unvisited: remaining + 1,
                };
            }

            match self.action_executor.execute_by_id(inode_id) {
                Ok((true, _, _)) => {
                    stats.executed += 1;
                }
                Ok((false, inode, _)) => {
                    // The entry is still expired, but cleanup has to wait (a
                    // non-empty directory, an in-flight writer, a deferred
                    // free). Look up the current expiry instead of assuming the
                    // one that put it in this bucket: a concurrent write may
                    // have moved it.
                    match inode.expiration_ms() {
                        Ok(Some(expiration_ms)) if expiration_ms > start_time => {
                            self.bucket_list
                                .requeue_if_absent(inode.id(), expiration_ms);
                            stats.reindexed += 1;
                        }
                        Ok(Some(_)) | Err(_) => {
                            stats.deferred += 1;
                            deferred_ids.push(inode.id());
                            self.flush_deferred_if_full(deferred_ids, start_time);
                        }
                        Ok(None) => {
                            // A released `Free` file has no Curvine copy left, so
                            // no TTL work is owed: do not re-index it.
                            stats.dropped += 1;
                        }
                    }
                }
                Err(FsError::FileNotFound(_)) => {
                    debug!("ttl cleanup: inode {} is already gone", inode_id);
                    stats.missing += 1;
                }
                Err(e) => {
                    // A journal or replication write can fail while the cluster
                    // changes leader, so keep the inode for the next interval
                    // instead of dropping its TTL work for good. A permanently
                    // failing inode therefore stays indexed and is retried once
                    // per interval, which the warning below makes visible.
                    warn!(
                        "ttl cleanup: inode {} failed: {} (retried next interval)",
                        inode_id, e
                    );
                    stats.failed += 1;
                    deferred_ids.push(inode_id);
                    self.flush_deferred_if_full(deferred_ids, start_time);
                }
            }
        }

        debug!(
            "ttl cleanup: bucket {} processed {} inodes",
            bucket.interval_start_ms, total
        );
        BucketOutcome::Done
    }
}
