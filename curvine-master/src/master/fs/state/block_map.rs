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

use crate::master::fs::DeleteResult;
use curvine_model::{DeleteBlockCmd, WorkerCommand};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

// Manage all blocks in the cluster
pub struct BlockMap {
    // Mark the block that needs to be deleted.
    remove_blocks: HashMap<u32, HashSet<i64>>,
    /// Workers holding a quarantined replica. In memory only; rebuilt from full reports.
    quarantined: HashMap<i64, HashSet<u32>>,
    /// Number of block IDs with at least one quarantine marker. Shared with
    /// commit paths so a zero count can skip the worker-manager lock.
    quarantined_block_count: Arc<AtomicUsize>,
    /// Active `(block, worker)` marker epoch.
    quarantine_epoch: HashMap<(i64, u32), u64>,
    quarantine_epoch_watchers: HashMap<(i64, u32), u64>,
    next_quarantine_epoch: u64,
}

impl Default for BlockMap {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockMap {
    pub fn new() -> Self {
        Self {
            remove_blocks: Default::default(),
            quarantined: Default::default(),
            quarantined_block_count: Default::default(),
            quarantine_epoch: Default::default(),
            quarantine_epoch_watchers: Default::default(),
            next_quarantine_epoch: 0,
        }
    }

    pub(crate) fn quarantined_block_count(&self) -> Arc<AtomicUsize> {
        self.quarantined_block_count.clone()
    }

    fn increment_quarantined_block_count(&self) {
        self.quarantined_block_count.fetch_add(1, Ordering::Release);
    }

    fn decrement_quarantined_block_count(&self, count: usize) {
        if count == 0 {
            return;
        }
        let previous = self
            .quarantined_block_count
            .fetch_sub(count, Ordering::AcqRel);
        debug_assert!(previous >= count, "quarantine block count underflow");
    }

    pub fn remove_block(&mut self, worker_id: u32, block_id: i64) {
        self.remove_blocks
            .entry(worker_id)
            .or_default()
            .insert(block_id);
    }

    /// Queue a delete on every location, and on quarantined workers (not
    /// locations) so they learn the block is gone. The marker goes with the block.
    /// Also reached from truncate/free/resize, where the inode survives: the
    /// worker's next full report then re-marks and re-arms one repair for a
    /// block the file no longer holds (`block_inode_state` is per inode).
    pub fn remove_blocks(&mut self, del_res: &DeleteResult) {
        for (block_id, locs) in &del_res.blocks {
            for loc in locs {
                let entry = self.remove_blocks.entry(loc.worker_id).or_default();

                entry.insert(*block_id);
            }
            if let Some(workers) = self.quarantined.remove(block_id) {
                self.decrement_quarantined_block_count(1);
                for worker_id in workers {
                    self.remove_quarantine_epoch_pair(worker_id, *block_id);
                    self.remove_block(worker_id, *block_id);
                }
            }
        }
    }

    // Handle heartbeat and return the relevant commands that the worker needs to execute.
    // @todo Exception scene, the heartbeat response failed, the delete block data has been cleared, the next time the heartbeat is successful, but the worker block will not be deleted.
    // hdfs solution: regular block full reporting.
    // alluxio solution: remove only after block report is deleted.This solution is adopted.
    pub fn handle_heartbeat(&mut self, worker_id: u32) -> Vec<WorkerCommand> {
        let mut cmds = vec![];
        let sets = match self.remove_blocks.get(&worker_id) {
            None => return cmds,
            Some(v) => v.iter().copied(),
        };
        let cmd = DeleteBlockCmd {
            blocks: Vec::from_iter(sets),
        };
        cmds.push(WorkerCommand::DeleteBlock(cmd));
        cmds
    }

    /// Acknowledges only a deletion requested for this replica. Unsolicited
    /// and repeated reports must not settle a different reservation.
    pub fn deleted_block(&mut self, worker_id: u32, block_id: i64) -> bool {
        let Some(blocks) = self.remove_blocks.get_mut(&worker_id) else {
            return false;
        };
        let removed = blocks.remove(&block_id);
        // Once drained, omit the worker so heartbeats stop sending empty
        // DeleteBlock commands. Keep the match result for reservation settlement.
        if blocks.is_empty() {
            self.remove_blocks.remove(&worker_id);
        }
        removed
    }

    /// Mark the replica quarantined and drop its pending delete (the worker
    /// parks it anyway). `remove_blocks` re-issues it when the block goes; that
    /// delete stays pending until the worker releases the extent.
    /// Every observation advances the pair epoch, including a repeat of an
    /// already-quarantined pair, so a stale reconcile answer can't match it.
    /// Returns true if the marker is new. The boolean is currently test-facing; production callers ignore whether the marker was new.
    pub fn quarantine_block(&mut self, worker_id: u32, block_id: i64) -> bool {
        let workers = self.quarantined.entry(block_id).or_default();
        let block_was_unmarked = workers.is_empty();
        let inserted = workers.insert(worker_id);
        if block_was_unmarked {
            self.increment_quarantined_block_count();
        }
        self.advance_quarantine_epoch();
        self.quarantine_epoch
            .insert((block_id, worker_id), self.next_quarantine_epoch);
        // BlockMap-level drop on purpose: the extent still uses space, so the
        // scheduled-bytes reservation is not settled here.
        self.deleted_block(worker_id, block_id);
        inserted
    }

    /// The worker no longer holds a quarantined replica (deleted or finalized).
    pub fn release_quarantine(&mut self, worker_id: u32, block_id: i64) {
        let removed = self
            .quarantined
            .get_mut(&block_id)
            .is_some_and(|workers| workers.remove(&worker_id));
        if !removed {
            return;
        }

        if self
            .quarantined
            .get(&block_id)
            .is_some_and(HashSet::is_empty)
        {
            self.quarantined.remove(&block_id);
            self.decrement_quarantined_block_count(1);
        }
        self.remove_quarantine_epoch_pair(worker_id, block_id);
    }

    /// Marker-set count for the pair; 0 if never marked and no reconcile watches it.
    pub fn quarantine_epoch(&self, worker_id: u32, block_id: i64) -> u64 {
        self.quarantine_epoch
            .get(&(block_id, worker_id))
            .copied()
            .unwrap_or(0)
    }

    /// Capture the pair epoch and register a reconcile watch. Removal tombstones
    /// remain while the watch exists; otherwise no historical entry is retained.
    pub fn watch_quarantine_epoch(&mut self, worker_id: u32, block_id: i64) -> u64 {
        let epoch = self.quarantine_epoch(worker_id, block_id);
        let pair = (block_id, worker_id);
        let count = self.quarantine_epoch_watchers.entry(pair).or_insert(0);
        *count = count.saturating_add(1);
        epoch
    }

    /// Drop one reconcile watch. The pair tombstone is pruned when neither the
    /// marker nor an active reconcile watch remains.
    pub fn unwatch_quarantine_epoch(&mut self, worker_id: u32, block_id: i64) {
        let pair = (block_id, worker_id);
        let mut remove_watch = false;
        if let Some(count) = self.quarantine_epoch_watchers.get_mut(&pair) {
            if *count <= 1 {
                remove_watch = true;
            } else {
                *count -= 1;
            }
        }
        if remove_watch {
            self.quarantine_epoch_watchers.remove(&pair);
        }
        if !self
            .quarantined
            .get(&block_id)
            .is_some_and(|w| w.contains(&worker_id))
            && !self.quarantine_epoch_watchers.contains_key(&pair)
        {
            self.quarantine_epoch.remove(&pair);
        }
    }

    fn advance_quarantine_epoch(&mut self) {
        // Saturation prevents wrap-around and reuse of an earlier snapshot.
        self.next_quarantine_epoch = self.next_quarantine_epoch.saturating_add(1);
    }

    fn remove_quarantine_epoch_pair(&mut self, worker_id: u32, block_id: i64) {
        let pair = (block_id, worker_id);
        self.advance_quarantine_epoch();
        if self.quarantine_epoch_watchers.contains_key(&pair) {
            self.quarantine_epoch
                .insert(pair, self.next_quarantine_epoch);
        } else {
            self.quarantine_epoch.remove(&pair);
        }
    }

    pub fn quarantined_workers(&self, block_id: i64) -> Vec<u32> {
        self.quarantined
            .get(&block_id)
            .map(|w| w.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Every quarantined (block, workers) pair, for operator views.
    pub fn quarantined_blocks(&self) -> Vec<(i64, Vec<u32>)> {
        self.quarantined
            .iter()
            .map(|(block, workers)| (*block, workers.iter().copied().collect()))
            .collect()
    }

    /// Drop all markers of a removed worker.
    pub fn clear_worker_quarantine(&mut self, worker_id: u32) {
        let removed_blocks: Vec<(i64, bool)> = self
            .quarantined
            .iter_mut()
            .filter_map(|(block_id, workers)| {
                workers
                    .remove(&worker_id)
                    .then_some((*block_id, workers.is_empty()))
            })
            .collect();
        let emptied_blocks = removed_blocks
            .iter()
            .filter(|(_, became_empty)| *became_empty)
            .count();
        self.quarantined.retain(|_, workers| !workers.is_empty());
        self.decrement_quarantined_block_count(emptied_blocks);
        for (block_id, _) in removed_blocks {
            self.remove_quarantine_epoch_pair(worker_id, block_id);
        }
    }

    /// Drop `worker_id`'s markers for blocks not in its full report `reported`.
    pub fn retain_worker_quarantine(&mut self, worker_id: u32, reported: &HashSet<i64>) {
        let removed_blocks: Vec<(i64, bool)> = self
            .quarantined
            .iter_mut()
            .filter_map(|(block_id, workers)| {
                if !reported.contains(block_id) && workers.remove(&worker_id) {
                    Some((*block_id, workers.is_empty()))
                } else {
                    None
                }
            })
            .collect();
        let emptied_blocks = removed_blocks
            .iter()
            .filter(|(_, became_empty)| *became_empty)
            .count();
        self.quarantined.retain(|_, workers| !workers.is_empty());
        self.decrement_quarantined_block_count(emptied_blocks);
        for (block_id, _) in removed_blocks {
            self.remove_quarantine_epoch_pair(worker_id, block_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::BlockLocation;

    fn pending(map: &mut BlockMap, worker_id: u32) -> Vec<i64> {
        let mut ids: Vec<i64> = map
            .handle_heartbeat(worker_id)
            .into_iter()
            .flat_map(|cmd| match cmd {
                WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Deleting the inode tells the quarantined worker and drops the marker.
    #[test]
    fn remove_blocks_reissues_delete_to_quarantined_workers_and_clears_marker() {
        let mut map = BlockMap::new();
        map.remove_block(200, 7);
        assert!(map.quarantine_block(200, 7));
        assert!(
            pending(&mut map, 200).is_empty(),
            "quarantine parks the delete"
        );
        assert!(!map.quarantine_block(200, 7), "re-report is not new");

        let mut del_res = DeleteResult::default();
        del_res.blocks.insert(7, vec![BlockLocation::with_id(100)]);
        map.remove_blocks(&del_res);

        assert_eq!(pending(&mut map, 100), vec![7]);
        assert_eq!(
            pending(&mut map, 200),
            vec![7],
            "quarantined worker is told too"
        );
        assert!(map.quarantined_workers(7).is_empty());
        assert!(map.quarantined_blocks().is_empty());
    }

    /// A full report that omits the block prunes that worker's marker only.
    #[test]
    fn retain_worker_quarantine_prunes_unreported_markers_of_that_worker() {
        let mut map = BlockMap::new();
        map.quarantine_block(200, 7);
        map.quarantine_block(300, 7);
        map.quarantine_block(200, 8);

        map.retain_worker_quarantine(200, &HashSet::from([8]));

        assert_eq!(map.quarantined_workers(7), vec![300]);
        assert_eq!(map.quarantined_workers(8), vec![200]);

        map.retain_worker_quarantine(300, &HashSet::new());
        assert!(map.quarantined_workers(7).is_empty());
        assert_eq!(map.quarantined_blocks(), vec![(8, vec![200])]);
    }

    #[test]
    fn deleted_block_matches_pending_replica_once() {
        let mut map = BlockMap::new();
        map.remove_block(1, 10);
        map.remove_block(2, 10);
        assert!(!map.deleted_block(3, 10));
        assert!(!map.deleted_block(1, 11));
        assert!(map.deleted_block(1, 10));
        assert!(!map.deleted_block(1, 10));
        assert!(map.deleted_block(2, 10));
    }

    #[test]
    fn deleted_block_drops_empty_worker_set() {
        let mut map = BlockMap::new();
        map.remove_block(1, 10);
        map.remove_block(1, 11);
        map.remove_block(2, 20);

        assert!(map.deleted_block(1, 10));
        let commands = map.handle_heartbeat(1);
        let [WorkerCommand::DeleteBlock(cmd)] = commands.as_slice() else {
            panic!("the remaining block must still be scheduled for deletion");
        };
        assert_eq!(cmd.blocks, vec![11]);

        assert!(map.deleted_block(1, 11));
        assert!(map.handle_heartbeat(1).is_empty());
        assert!(!map.deleted_block(1, 11));
        assert!(map.handle_heartbeat(1).is_empty());

        let commands = map.handle_heartbeat(2);
        let [WorkerCommand::DeleteBlock(cmd)] = commands.as_slice() else {
            panic!("another worker's pending deletion must remain intact");
        };
        assert_eq!(cmd.blocks, vec![20]);
        assert!(map.deleted_block(2, 20));
        assert!(map.handle_heartbeat(2).is_empty());
    }

    /// Clearing a lost worker's markers must leave other workers' markers on
    /// the same blocks in place; only a block marked by that worker alone
    /// disappears.
    #[test]
    fn quarantine_epoch_tracks_active_markers_only_and_increases_on_remark() {
        let mut map = BlockMap::new();

        assert!(map.quarantine_block(200, 7));
        let first = map.quarantine_epoch(200, 7);
        assert!(first > 0);

        map.release_quarantine(200, 7);
        assert_eq!(map.quarantine_epoch(200, 7), 0);

        assert!(map.quarantine_block(200, 7));
        let second = map.quarantine_epoch(200, 7);
        assert!(second > first);

        map.retain_worker_quarantine(200, &HashSet::new());
        assert_eq!(map.quarantine_epoch(200, 7), 0);

        assert!(map.quarantine_block(200, 7));
        let third = map.quarantine_epoch(200, 7);
        assert!(third > second);

        map.clear_worker_quarantine(200);
        assert_eq!(map.quarantine_epoch(200, 7), 0);
    }

    #[test]
    fn duplicate_quarantine_report_advances_pair_epoch_unrelated_traffic_does_not() {
        let mut map = BlockMap::new();

        assert!(map.quarantine_block(200, 7));
        let pair_epoch = map.quarantine_epoch(200, 7);

        assert!(!map.quarantine_block(200, 7));
        assert!(
            map.quarantine_epoch(200, 7) > pair_epoch,
            "a repeated marker report must advance the pair epoch"
        );
        let pair_epoch = map.quarantine_epoch(200, 7);

        assert!(map.quarantine_block(300, 8));
        assert_eq!(
            map.quarantine_epoch(200, 7),
            pair_epoch,
            "unrelated quarantine traffic must not change the pair epoch"
        );
    }

    #[test]
    fn watched_mark_then_release_keeps_tombstone_until_unwatch() {
        let mut map = BlockMap::new();

        let snapshot = map.watch_quarantine_epoch(200, 7);
        assert_eq!(snapshot, 0);

        assert!(map.quarantine_block(200, 7));
        let marked_epoch = map.quarantine_epoch(200, 7);
        assert_ne!(marked_epoch, snapshot);

        map.release_quarantine(200, 7);
        let removed_epoch = map.quarantine_epoch(200, 7);
        assert_ne!(removed_epoch, snapshot);

        map.unwatch_quarantine_epoch(200, 7);
        assert_eq!(
            map.quarantine_epoch(200, 7),
            0,
            "unwatched tombstone is pruned"
        );
    }

    #[test]
    fn multiple_watches_require_all_unwatch_calls_before_tombstone_prune() {
        let mut map = BlockMap::new();
        assert_eq!(map.watch_quarantine_epoch(200, 7), 0);
        assert_eq!(map.watch_quarantine_epoch(200, 7), 0);

        assert!(map.quarantine_block(200, 7));
        map.release_quarantine(200, 7);
        assert_ne!(map.quarantine_epoch(200, 7), 0);

        map.unwatch_quarantine_epoch(200, 7);
        assert_ne!(map.quarantine_epoch(200, 7), 0);

        map.unwatch_quarantine_epoch(200, 7);
        assert_eq!(map.quarantine_epoch(200, 7), 0);
    }

    #[test]
    fn extra_unwatch_does_not_underflow_watcher_count() {
        let mut map = BlockMap::new();

        assert_eq!(map.watch_quarantine_epoch(200, 7), 0);
        map.unwatch_quarantine_epoch(200, 7);
        assert_eq!(map.quarantine_epoch(200, 7), 0);

        map.unwatch_quarantine_epoch(200, 7);
        assert_eq!(map.quarantine_epoch(200, 7), 0);

        assert_eq!(map.watch_quarantine_epoch(200, 7), 0);
        map.unwatch_quarantine_epoch(200, 7);
        assert_eq!(map.quarantine_epoch(200, 7), 0);
    }

    #[test]
    fn removal_paths_create_watched_tombstones() {
        let mut map = BlockMap::new();

        assert_eq!(map.watch_quarantine_epoch(200, 7), 0);
        assert!(map.quarantine_block(200, 7));
        map.release_quarantine(200, 7);
        assert_ne!(map.quarantine_epoch(200, 7), 0);
        map.unwatch_quarantine_epoch(200, 7);

        assert_eq!(map.watch_quarantine_epoch(200, 8), 0);
        assert!(map.quarantine_block(200, 8));
        map.retain_worker_quarantine(200, &HashSet::new());
        assert_ne!(map.quarantine_epoch(200, 8), 0);
        map.unwatch_quarantine_epoch(200, 8);

        assert_eq!(map.watch_quarantine_epoch(200, 9), 0);
        assert!(map.quarantine_block(200, 9));
        map.clear_worker_quarantine(200);
        assert_ne!(map.quarantine_epoch(200, 9), 0);
        map.unwatch_quarantine_epoch(200, 9);

        assert_eq!(map.watch_quarantine_epoch(200, 10), 0);
        assert!(map.quarantine_block(200, 10));
        let mut del_res = DeleteResult::default();
        del_res.blocks.insert(10, vec![BlockLocation::with_id(100)]);
        map.remove_blocks(&del_res);
        assert_ne!(map.quarantine_epoch(200, 10), 0);
        map.unwatch_quarantine_epoch(200, 10);
    }

    #[test]
    fn clear_worker_quarantine_keeps_other_workers_markers() {
        let mut map = BlockMap::new();
        assert!(map.quarantine_block(200, 7));
        assert!(map.quarantine_block(300, 7));
        assert!(map.quarantine_block(200, 8));

        map.clear_worker_quarantine(200);

        assert_eq!(map.quarantined_workers(7), vec![300]);
        assert!(map.quarantined_workers(8).is_empty());
        assert_eq!(map.quarantined_blocks(), vec![(7, vec![300])]);
    }

    #[test]
    fn quarantine_block_count_tracks_marker_set_transitions() {
        let mut map = BlockMap::new();
        let count = map.quarantined_block_count();
        let current = || count.load(Ordering::Acquire);

        assert_eq!(current(), 0);
        assert!(map.quarantine_block(200, 7));
        assert_eq!(current(), 1, "the first worker marks a block");
        assert!(!map.quarantine_block(200, 7));
        assert_eq!(current(), 1, "duplicate pairs do not add blocks");
        assert!(map.quarantine_block(300, 7));
        assert_eq!(current(), 1, "one block still counts once");
        assert!(map.quarantine_block(200, 8));
        assert_eq!(current(), 2);

        map.release_quarantine(200, 7);
        assert_eq!(current(), 2, "another marker keeps block 7 counted");
        map.release_quarantine(300, 7);
        assert_eq!(current(), 1, "releasing the last marker decrements");
        map.release_quarantine(300, 7);
        assert_eq!(current(), 1, "duplicate releases do not decrement");

        let mut delete = DeleteResult::default();
        delete.blocks.insert(8, Vec::new());
        map.remove_blocks(&delete);
        assert_eq!(current(), 0, "block removal clears its marker set");

        map.quarantine_block(200, 9);
        map.quarantine_block(300, 9);
        map.quarantine_block(200, 10);
        assert_eq!(current(), 2);
        map.clear_worker_quarantine(200);
        assert_eq!(current(), 1, "only the emptied block-10 set disappears");
        map.clear_worker_quarantine(300);
        assert_eq!(current(), 0);

        map.quarantine_block(400, 11);
        map.quarantine_block(500, 11);
        map.quarantine_block(400, 12);
        assert_eq!(current(), 2);
        map.retain_worker_quarantine(400, &HashSet::from([11]));
        assert_eq!(current(), 1, "pruning worker 400 removes only block 12");
        map.retain_worker_quarantine(500, &HashSet::new());
        assert_eq!(current(), 1, "worker 400 still marks block 11");
        map.retain_worker_quarantine(400, &HashSet::new());
        assert_eq!(current(), 0);
    }
}
