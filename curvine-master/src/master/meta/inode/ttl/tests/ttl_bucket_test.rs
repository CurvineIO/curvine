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

//! Index-level contract of the TTL bucket list: every inode owns exactly one
//! position, and a cleanup pass publishes or restores buckets atomically.

use super::*;
use crate::master::meta::inode::{InodeFile, InodeView};
use curvine_model::TtlAction;

const INTERVAL_MS: i64 = 1000;

fn file_with_ttl(id: i64, mtime: i64, ttl_ms: i64) -> InodeView {
    let mut f = InodeFile::new(id, mtime);
    f.storage_policy.ttl_ms = ttl_ms;
    f.storage_policy.ttl_action = TtlAction::Delete;
    InodeView::new_file("t".to_string(), f)
}

fn ttl_bucket_list() -> TtlBucketList {
    TtlBucketList::new(INTERVAL_MS).expect("valid ttl bucket interval")
}

fn snapshot(bucket: &TtlBucket) -> Vec<i64> {
    let mut ids: Vec<i64> = bucket.snapshot().to_vec();
    ids.sort_unstable();
    ids
}

// Re-indexing an inode moves its single entry and reclaims the bucket it left
// empty; no second position may stay behind.
#[test]
fn same_inode_reindexing_moves_its_entry_and_drops_the_emptied_bucket() {
    let list = ttl_bucket_list();
    let early = file_with_ttl(7, 0, 500);
    let late = file_with_ttl(7, 1500, 500);

    list.add(&early);
    assert_eq!(list.total_inodes(), 1);
    assert_eq!(list.buckets_len(), 1);
    assert_eq!(snapshot(&list.take_bucket(0).expect("early bucket")), [7]);

    list.add(&late);
    assert_eq!(list.total_inodes(), 1);
    assert_eq!(list.buckets_len(), 1);
    assert_eq!(snapshot(&list.take_bucket(2000).expect("late bucket")), [7]);

    list.add(&early);
    assert_eq!(list.total_inodes(), 1);
    assert_eq!(list.buckets_len(), 1);
    assert_eq!(snapshot(&list.take_bucket(0).expect("early bucket")), [7]);
}

// The leak regression: a still-expired inode that cleanup could not finish must
// land in the pass's own interval, never back in the bucket it came from.
#[test]
fn requeue_if_absent_coalesces_a_deferred_inode_into_the_target_interval() {
    let list = ttl_bucket_list();
    list.add(&file_with_ttl(7, 0, 500));
    let popped = list.take_bucket(0).expect("expired bucket");
    assert_eq!(snapshot(&popped), [7]);
    assert!(
        list.take_bucket(0).is_none(),
        "the popped bucket must be gone"
    );

    // 5_500 was already expired when the pass started, so a pass that re-added
    // it to its own interval would revive the historical bucket forever.
    list.requeue_if_absent(7, 5_500);
    assert_eq!(list.buckets_len(), 1);
    assert_eq!(list.total_inodes(), 1);
    assert_eq!(list.expired_bucket_keys_at(6_000), [5000]);
    assert_eq!(
        snapshot(&list.take_bucket(5000).expect("target bucket")),
        [7]
    );
}

// A concurrent write owns the newer position; a late requeue must not pull the
// inode back into an older bucket and postpone its next cleanup by a full TTL.
#[test]
fn requeue_if_absent_leaves_a_concurrently_reindexed_inode_alone() {
    let list = ttl_bucket_list();
    list.add(&file_with_ttl(7, 0, 500));
    let _ = list.take_bucket(0);

    list.add(&file_with_ttl(7, 9_000, 500));
    list.requeue_if_absent(7, 5_500);

    assert_eq!(list.buckets_len(), 1);
    assert_eq!(list.total_inodes(), 1);
    assert_eq!(
        snapshot(&list.take_bucket(9000).expect("newer bucket")),
        [7]
    );
    assert!(list.take_bucket(5000).is_none());
}

// Popping one bucket must clear exactly its reverse-index entries and leave the
// other expired buckets where a demotion can find them.
#[test]
fn take_bucket_clears_positions_and_leaves_other_buckets() {
    let list = ttl_bucket_list();
    list.add(&file_with_ttl(1, 0, 500));
    list.add(&file_with_ttl(2, 1_000, 500));
    list.add(&file_with_ttl(3, 5_000, 500));

    let expired = list.expired_bucket_keys_at(2_000);
    assert_eq!(expired, [0, 1_000]);
    assert_eq!(list.count_inodes_in_buckets(&expired), 2);
    assert_eq!(list.buckets_len(), 3);
    assert_eq!(list.total_inodes(), 3);

    let taken = list.take_bucket(1_000).expect("bucket 1_000 present");
    assert_eq!(snapshot(&taken), [2]);
    assert_eq!(list.buckets_len(), 2);
    assert_eq!(list.count_inodes_in_buckets(&expired), 1);
    assert!(list.take_bucket(1_000).is_none());

    // The popped ids have no position left, so a put_back restores them.
    list.put_back(&taken);
    assert_eq!(list.buckets_len(), 3);
    assert_eq!(list.total_inodes(), 3);
    assert_eq!(list.count_inodes_in_buckets(&expired), 2);
}

// Batch requeue spans several 1_024-entry lock acquisitions and must skip ids a
// writer already moved, without double counting duplicates.
#[test]
fn requeue_batch_if_absent_skips_duplicates_and_concurrent_positions() {
    let list = ttl_bucket_list();
    list.add(&file_with_ttl(1, 0, 500));
    list.add(&file_with_ttl(3, 5_000, 500));
    list.add(&file_with_ttl(42, 9_000, 500));
    list.add(&file_with_ttl(1_100, 9_000, 500));

    let mut batch: Vec<i64> = (10..1_260).rev().collect();
    batch.push(42);
    batch.push(500);
    list.requeue_batch_if_absent(&mut batch, 6_500);

    // 1_250 unique ids in [10, 1_260): 42 and 1_100 keep their 9_000 slot, the
    // other 1_248 land in 6_000. Ids 1 and 3 are untouched.
    assert_eq!(list.count_inodes_in_buckets(&[6_000]), 1_248);
    assert_eq!(list.count_inodes_in_buckets(&[9_000]), 2);
    assert_eq!(list.total_inodes(), 1_252);
    assert_eq!(list.buckets_len(), 4);

    let mut empty = Vec::new();
    list.requeue_batch_if_absent(&mut empty, 7_500);
    assert_eq!(list.buckets_len(), 4);
}

// put_back is the rollback path of an interrupted pass: the bucket holds only
// the ids the pass never reached, so restoring it must not disturb an inode a
// writer already moved.
#[test]
fn put_back_restores_only_ids_without_a_position() {
    let list = ttl_bucket_list();
    list.add(&file_with_ttl(1, 0, 500));
    list.add(&file_with_ttl(2, 0, 500));

    let bucket = list.take_bucket(0).expect("expired bucket");
    assert_eq!(snapshot(&bucket), [1, 2]);

    // The pass executed inode 1 and hit a demotion with inode 2 unvisited.
    bucket.remove(1);
    // A writer moved inode 2 to a newer interval meanwhile.
    list.add(&file_with_ttl(2, 9_000, 500));
    list.put_back(&bucket);

    assert_eq!(list.total_inodes(), 1);
    assert_eq!(list.buckets_len(), 1);
    assert_eq!(
        snapshot(&list.take_bucket(9000).expect("newer bucket")),
        [2]
    );
    assert!(list.take_bucket(0).is_none());
}
