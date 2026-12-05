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

use crate::conf::{JournalConf, JournalConfExt};
use crate::proto::raft::SnapshotData;
use crate::raft::storage::rocks_storage_core::CoveringSnapshot;
use crate::raft::storage::{LogStorage, RocksStorageCore};
use crate::raft::{LibRaftResult, RaftError, RaftResult};
use curvine_core_error::CommonResult;
use log::debug;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::util::limit_size;
use raft::{GetEntriesContext, RaftState, Storage};
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[derive(Clone)]
pub struct RocksLogStorage {
    core: Arc<RwLock<RocksStorageCore>>,
    compact_retain_entries: u64,
    snapshot_catchup_entries: u64,
    /// This node's raft id; `0` (unknown) turns the snapshot redirect off.
    local_node_id: u64,
}

impl RocksLogStorage {
    pub fn new(core: RocksStorageCore) -> Self {
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: 0,
            snapshot_catchup_entries: 0,
            local_node_id: 0,
        }
    }

    pub fn from_conf(conf: &JournalConf, format: bool) -> Self {
        let core = RocksStorageCore::new(conf.db_conf(), format);
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: (conf.retain_checkpoint_num as u64)
                .saturating_mul(conf.snapshot_entries),
            snapshot_catchup_entries: conf.snapshot_catchup_entries,
            local_node_id: conf.node_id().unwrap_or(0),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, RocksStorageCore> {
        self.core.read().unwrap()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, RocksStorageCore> {
        self.core.write().unwrap()
    }

    pub fn lib_error(error: RaftError) -> raft::Error {
        match error {
            RaftError::Raft(e) => e.source,
            e => raft::Error::Io(io::Error::other(e)),
        }
    }

    pub fn clone_store(&self) -> Arc<RwLock<RocksStorageCore>> {
        self.core.clone()
    }

    pub fn hard_state(&self) -> HardState {
        self.core.read().unwrap().hard_state().clone()
    }

    // RocksDB metrics of the journal DB. Takes only the read lock: a scrape runs
    // alongside other readers and holds off log writes only while it reads the
    // RocksDB properties.
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.read().get_rocksdb_metrics()
    }

    /// Snapshot to ship instead of the log when an append to a follower would
    /// replay at least `snapshot_catchup_entries` entries the latest snapshot
    /// already covers. Only an append to a follower may fetch asynchronously,
    /// which is how that caller is recognised.
    fn snapshot_instead_of_log(
        &self,
        core: &RocksStorageCore,
        low: u64,
        context: &GetEntriesContext,
    ) -> LibRaftResult<Option<CoveringSnapshot>> {
        let lag = core.last_index().saturating_sub(low);
        if self.snapshot_catchup_entries == 0
            || self.local_node_id == 0
            || lag < self.snapshot_catchup_entries
            || !context.can_async()
        {
            return Ok(None);
        }
        let covering = core
            .snapshot_covering(low, self.snapshot_catchup_entries)
            .map_err(Self::lib_error)?;
        Ok(covering.filter(|s| self.redirect_may_ship(s)))
    }

    /// The redirect only ships a snapshot this node owns and whose UFS replay
    /// watermark reaches its index. Otherwise the follower keeps the log path:
    /// - a follower installing it downloads the checkpoint from its owner, so
    ///   only the sending leader is sure to be up to serve it (and a wiped
    ///   member could never install a copy it owns itself);
    /// - the checkpoint does not carry entries above `ufs_applied`, and UFS
    ///   replay reads them from the log if the follower is promoted.
    fn redirect_may_ship(&self, snapshot: &CoveringSnapshot) -> bool {
        snapshot.owner == self.local_node_id && snapshot.ufs_applied >= snapshot.index
    }

    /// `snapshot()` reads SNAP_KEY in its own lock acquisition, after the
    /// `entries()` call that chose the redirect. `create_snapshot` (the local
    /// checkpoint job, a follower's report) can replace the record in between,
    /// so the record about to be sent must pass the predicate itself. A newer
    /// eligible record is as good; anything else is reported temporarily
    /// unavailable, which raft-rs retries by deciding the next append afresh.
    /// See `specs/SnapshotRedirect.tla`.
    fn redirect_still_valid(&self, validated: &CoveringSnapshot, snap: &Snapshot) -> bool {
        match CoveringSnapshot::of(snap) {
            Ok(sending) if sending.index >= validated.index && self.redirect_may_ship(&sending) => {
                true
            }
            sending => {
                debug!(
                    "redirect validated snapshot {:?} but would send {:?}; deciding again",
                    validated, sending
                );
                false
            }
        }
    }
}

impl LogStorage for RocksLogStorage {
    fn append(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.write();
        store.append(entries)
    }

    fn set_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.write();
        store.set_entries(entries)
    }

    fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>> {
        let store = self.read();
        store.scan_entries(low, high)
    }

    fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
        let mut store = self.write();
        store.set_hard_state(hard_state.clone())
    }

    fn set_hard_state_commit(&self, commit: u64) -> RaftResult<HardState> {
        let mut store = self.write();
        store.set_hard_state_commit(commit)
    }

    fn set_conf_state(&self, conf_state: &ConfState) -> RaftResult<()> {
        let mut store = self.write();
        store.set_conf_state(conf_state.clone())
    }

    fn create_snapshot(&self, data: SnapshotData) -> RaftResult<()> {
        let store = self.read();
        let _ = store.create_snapshot(data)?;
        Ok(())
    }

    fn apply_snapshot(&self, snapshot: Snapshot) -> RaftResult<()> {
        let mut store = self.write();
        store.apply_snapshot(snapshot)?;
        Ok(())
    }

    fn compact(&self, index: u64) -> RaftResult<()> {
        let index = index.saturating_sub(self.compact_retain_entries);
        let mut store = self.write();
        store.compact(index)?;
        Ok(())
    }

    fn recovery_state(&self) -> RaftResult<Option<u64>> {
        let store = self.read();
        Ok(store.recovery_state())
    }

    fn set_recovery_state(&self, state: Option<u64>) -> RaftResult<()> {
        let mut store = self.write();
        store.set_recovery_state(state)
    }

    fn trigger_snap_unavailable(&mut self) {
        self.write().trigger_snap_unavailable();
    }
}

impl Storage for RocksLogStorage {
    fn initial_state(&self) -> LibRaftResult<RaftState> {
        let mut store = self.write();
        store.init_state().map_err(Self::lib_error)
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> LibRaftResult<Vec<Entry>> {
        let mut core = self.write();
        // The decision belongs to the `snapshot()` call raft makes right after
        // this one; one that call never consumed must not outlive it.
        core.snapshot_redirect = None;
        if core.trigger_log_unavailable && context.can_async() {
            core.get_entries_context = Some(context);
            return Err(raft::Error::Store(
                raft::StorageError::LogTemporarilyUnavailable,
            ));
        }

        if let Some(snapshot) = self.snapshot_instead_of_log(&core, low, &context)? {
            debug!(
                "follower needs entries from {} that snapshot {} covers; sending the snapshot",
                low, snapshot.index
            );
            core.snapshot_redirect = Some(snapshot);
            // Raft answers `Compacted` on an append by sending the snapshot.
            return Err(raft::Error::Store(raft::StorageError::Compacted));
        }

        let max_size = max_size.into();
        let mut entries = core
            .get_entries(low, high, max_size)
            .map_err(Self::lib_error)?;
        // Same trim raft applies; the bounded read above already stops there.
        limit_size(&mut entries, max_size);
        Ok(entries)
    }

    fn term(&self, idx: u64) -> LibRaftResult<u64> {
        let core = self.read();
        if idx == core.snapshot_metadata.index {
            return Ok(core.snapshot_metadata.term);
        }

        let offset = core.first_index();
        if idx < offset {
            return Err(raft::Error::Store(raft::StorageError::Compacted));
        }

        if idx > core.last_index() {
            return Err(raft::Error::Store(raft::StorageError::Unavailable));
        }

        // @todo This interface will query rocksdb every time, and then consider optimization.
        let entry = core.get_check(idx).map_err(Self::lib_error)?;
        Ok(entry.term)
    }

    fn first_index(&self) -> LibRaftResult<u64> {
        Ok(self.read().first_index())
    }

    fn last_index(&self) -> LibRaftResult<u64> {
        Ok(self.read().last_index())
    }

    fn snapshot(&self, request_index: u64, _: u64) -> LibRaftResult<Snapshot> {
        let mut core = self.write();
        let redirect = core.snapshot_redirect.take();
        if core.trigger_snap_unavailable {
            core.trigger_snap_unavailable = false;
            Err(raft::Error::Store(
                raft::StorageError::SnapshotTemporarilyUnavailable,
            ))
        } else {
            let snap = core.last_snapshot().map_err(Self::lib_error)?;

            if let Some(validated) = redirect {
                if !self.redirect_still_valid(&validated, &snap) {
                    return Err(raft::Error::Store(
                        raft::StorageError::SnapshotTemporarilyUnavailable,
                    ));
                }
            }

            // A snapshot must describe the state machine at the index it
            // advertises. The persisted payload still carries the state at
            // `snapshot_metadata.index`, so relabelling it to a higher index
            // would hand the receiver a (term, index) pair it trusts for commit
            // and log matching while the entries in between were never applied.
            // Report it as temporarily unavailable and let raft retry once a
            // newer snapshot exists; raft-rs tolerates only
            // SnapshotTemporarilyUnavailable here and treats anything else as
            // fatal.
            if snap.get_metadata().index < request_index {
                return Err(raft::Error::Store(
                    raft::StorageError::SnapshotTemporarilyUnavailable,
                ));
            }

            Ok(snap)
        }
    }
}

/*impl Drop for RocksLogStorage {
    fn drop(&mut self) {
        let store = self.write();
        let _ = try_log!(store.store_meta());
    }
}*/

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_runtime::common::{FileUtils, Utils};
    use prost::Message as _;

    fn test_store(
        name: &str,
        snapshot_entries: u64,
        retain_checkpoint_num: usize,
    ) -> RocksLogStorage {
        let conf = JournalConf {
            journal_dir: Utils::test_sub_dir(format!(
                "rocks-compact-{}-{}",
                name,
                Utils::rand_id()
            )),
            snapshot_entries,
            retain_checkpoint_num,
            ..Default::default()
        };
        FileUtils::delete_path(&conf.journal_dir, true).unwrap();
        RocksLogStorage::from_conf(&conf, true)
    }

    fn indexed_entries(low: u64, high: u64) -> Vec<Entry> {
        (low..=high)
            .map(|index| Entry {
                index,
                term: 1,
                ..Default::default()
            })
            .collect()
    }

    #[test]
    fn compact_keeps_the_retention_window() {
        // Window = retain_checkpoint_num x snapshot_entries = 3 x 10.
        let store = test_store("window", 10, 3);
        store.append(&indexed_entries(1, 100)).unwrap();

        store.compact(70).unwrap();
        assert_eq!(store.first_index().unwrap(), 40);
        assert_eq!(store.last_index().unwrap(), 100);

        // Compacting inside the window must not trim anything further.
        store.compact(70).unwrap();
        assert_eq!(store.first_index().unwrap(), 40);
    }

    #[test]
    fn compact_without_a_retention_window_trims_up_to_the_target() {
        // snapshot_entries = 0 leaves the retention window empty.
        let store = test_store("no-window", 0, 3);
        store.append(&indexed_entries(1, 100)).unwrap();

        store.compact(70).unwrap();
        assert_eq!(store.first_index().unwrap(), 70);
        assert_eq!(store.last_index().unwrap(), 100);
    }

    #[test]
    fn rocksdb_metrics_cover_both_journal_column_families() {
        let store = test_store("metrics", 0, 0);
        store.append(&indexed_entries(1, 10)).unwrap();

        let metrics = store.get_rocksdb_metrics().unwrap();
        for cf in [RocksStorageCore::CF_ENTRIES, RocksStorageCore::CF_META] {
            let key = format!("cf_{}_rocksdb_num-files-at-level0", cf);
            assert!(
                metrics.contains_key(&key),
                "missing {} in {:?}",
                key,
                metrics
            );
        }
        assert_eq!(metrics.get("db_rocksdb_is-write-stopped"), Some(&0));
    }

    fn snapshot_at(index: u64, term: u64) -> Snapshot {
        let mut snap = Snapshot::default();
        snap.mut_metadata().index = index;
        snap.mut_metadata().term = term;
        snap.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];
        snap
    }

    // Installing a snapshot must not drop the entries it covers: UFS replay can
    // still owe the range above `ufs_applied`, and that range is only readable
    // from the log.
    #[test]
    fn apply_snapshot_keeps_the_covered_entries_replayable() {
        let store = test_store("snapshot-keeps-log", 10, 1);
        store.append(&indexed_entries(1, 10)).unwrap();

        store.apply_snapshot(snapshot_at(6, 2)).unwrap();

        assert_eq!(store.first_index().unwrap(), 7);
        let replay = store.scan_entries(5, 8).unwrap();
        assert_eq!(
            replay.iter().map(|e| e.index).collect::<Vec<_>>(),
            vec![5, 6, 7],
            "entries covered by the snapshot must stay replayable"
        );
    }

    // The keys a snapshot installed over are kept for UFS replay, but they must
    // not be unreclaimable: compaction below `first_index` has to remove the
    // prefix once replay has passed it, and leave the advertised floor alone.
    #[test]
    fn compact_reclaims_the_keys_a_snapshot_installed_over() {
        let store = test_store("snapshot-reclaim", 0, 0);
        store.append(&indexed_entries(1, 10)).unwrap();
        store.apply_snapshot(snapshot_at(6, 2)).unwrap();
        assert_eq!(store.first_index().unwrap(), 7);

        // UFS replay has passed index 4, so everything below it may go even
        // though the logical floor is still 7.
        store.compact(5).unwrap();
        assert_eq!(
            store.first_index().unwrap(),
            7,
            "compaction below the floor must not move the advertised first_index"
        );
        assert!(
            store.scan_entries(1, 5).unwrap().is_empty(),
            "the snapshot-covered prefix below the compaction target must be reclaimed"
        );
        assert_eq!(
            store
                .scan_entries(4, 8)
                .unwrap()
                .iter()
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            vec![5, 6, 7],
            "entries at or above the target stay replayable for UFS"
        );

        // Once replay passes the floor, compaction moves it and drops the extra
        // boundary: retention is not pinned forever.
        store.compact(9).unwrap();
        assert_eq!(store.first_index().unwrap(), 9);
        assert!(store.scan_entries(5, 9).unwrap().is_empty());
    }

    // A snapshot installed from a newer term invalidates any vote cast in the
    // old term. Keeping the stale vote could let a crash-restart appear to vote
    // twice in the higher term and break election safety.
    #[test]
    fn apply_snapshot_from_a_newer_term_clears_the_prior_vote() {
        let store = test_store("vote-clear", 10, 1);
        store.append(&indexed_entries(1, 5)).unwrap();
        store
            .set_hard_state(&HardState {
                term: 5,
                vote: 3,
                commit: 5,
            })
            .unwrap();
        assert_eq!(store.hard_state().vote, 3);

        store.apply_snapshot(snapshot_at(4, 9)).unwrap();

        let hard_state = store.hard_state();
        assert_eq!(hard_state.term, 9);
        assert_eq!(
            hard_state.vote, 0,
            "a newer-term snapshot must clear the stale vote"
        );
        assert_eq!(hard_state.commit, 5);
    }

    // The inverse guard: a snapshot at the same term must not discard a vote
    // legitimately cast in that term.
    #[test]
    fn apply_snapshot_at_the_same_term_preserves_the_vote() {
        let store = test_store("vote-keep", 10, 1);
        store.append(&indexed_entries(1, 5)).unwrap();
        store
            .set_hard_state(&HardState {
                term: 9,
                vote: 3,
                commit: 5,
            })
            .unwrap();

        store.apply_snapshot(snapshot_at(4, 9)).unwrap();

        let hard_state = store.hard_state();
        assert_eq!(hard_state.term, 9);
        assert_eq!(
            hard_state.vote, 3,
            "a same-term snapshot must preserve the vote"
        );
    }

    // A snapshot must not be relabelled to a higher index: the persisted payload
    // still carries the base index state, so advertising a newer (term, index)
    // would let a peer commit past entries it never applied.
    #[test]
    fn snapshot_past_the_persisted_index_is_temporarily_unavailable() {
        let store = test_store("relabel", 10, 1);
        let entries: Vec<Entry> = (1..=10u64)
            .map(|index| Entry {
                index,
                term: index,
                ..Default::default()
            })
            .collect();
        store.append(&entries).unwrap();
        store
            .set_hard_state(&HardState {
                term: 10,
                commit: 10,
                ..Default::default()
            })
            .unwrap();
        // Seed a base snapshot at index 3 (term 3); entries 4..=10 stay.
        store.apply_snapshot(snapshot_at(3, 3)).unwrap();

        // Requests at or below the persisted snapshot index are served as-is.
        let base = store.snapshot(3, 0).unwrap();
        assert_eq!(base.get_metadata().index, 3);
        assert_eq!(base.get_metadata().term, 3);

        let below = store.snapshot(0, 0).unwrap();
        assert_eq!(below.get_metadata().index, 3);

        // A higher request index cannot be satisfied without fabricating state.
        for request_index in [7, 20] {
            let err = store.snapshot(request_index, 0).unwrap_err();
            assert!(
                matches!(
                    err,
                    raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable)
                ),
                "request {request_index} past the persisted snapshot must be temporarily \
                 unavailable, got {err:?}"
            );
        }
    }

    fn sized_entries(low: u64, high: u64, data_len: usize) -> Vec<Entry> {
        (low..=high)
            .map(|index| Entry {
                index,
                term: 1,
                data: vec![7u8; data_len],
                ..Default::default()
            })
            .collect()
    }

    // The bounded read must hand raft exactly what `limit_size` would keep from
    // the full range, including the "at least one entry" rule.
    #[test]
    fn entries_stop_where_limit_size_would_trim() {
        let store = test_store("bounded-read", 0, 0);
        store.append(&sized_entries(1, 50, 100)).unwrap();
        let one = sized_entries(1, 1, 100)[0].encoded_len() as u64;

        for max in [0, one - 1, one, 3 * one + 1, 1_000_000, u64::MAX] {
            let mut expected = store.scan_entries(1, 51).unwrap();
            limit_size(&mut expected, Some(max));
            let got = store
                .entries(1, 51, max, GetEntriesContext::empty(false))
                .unwrap();
            assert_eq!(got, expected, "max_size {max}");
        }
        let all = store
            .entries(1, 51, None, GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(all.len(), 50);
    }

    fn snapshot_data(index: u64, owner: u64, ufs_applied: u64) -> SnapshotData {
        let applied = |index| crate::proto::raft::AppliedIndex {
            term: 1,
            index,
            op_id: 0,
            rpc_id: 0,
        };
        SnapshotData {
            snapshot_id: index,
            node_id: owner,
            create_time: 0,
            bytes_data: None,
            files_data: None,
            fsm_state: crate::proto::raft::FsmState {
                applied: applied(index),
                ufs_applied: applied(ufs_applied),
            },
        }
    }

    /// A registered snapshot: index, owner node, UFS replay watermark.
    type SnapshotSpec = (u64, u64, u64);

    /// Storage of node 1 in a 3-member group over a committed log of `entries`,
    /// with an optional registered snapshot.
    fn catchup_store(
        name: &str,
        conf: &mut JournalConf,
        entries: &[Entry],
        snapshot: Option<SnapshotSpec>,
    ) -> RocksLogStorage {
        conf.journal_dir =
            Utils::test_sub_dir(format!("rocks-catchup-{}-{}", name, Utils::rand_id()));
        FileUtils::delete_path(&conf.journal_dir, true).unwrap();
        let last = entries.last().map_or(0, |e| e.index);
        let mut store = RocksLogStorage::from_conf(conf, true);
        store.local_node_id = 1;
        store
            .set_conf_state(&ConfState {
                voters: vec![1, 2, 3],
                ..Default::default()
            })
            .unwrap();
        store.append(entries).unwrap();
        store
            .set_hard_state(&HardState {
                term: 1,
                vote: 0,
                commit: last,
            })
            .unwrap();
        if let Some((index, owner, ufs_applied)) = snapshot {
            store
                .create_snapshot(snapshot_data(index, owner, ufs_applied))
                .unwrap();
        }
        store
    }

    /// Node 1 leading a 3-member group, built with the production raft config
    /// from `conf`, over a log of `entries` with an optional registered
    /// snapshot.
    fn leader_over(
        name: &str,
        mut conf: JournalConf,
        entries: Vec<Entry>,
        snapshot: Option<SnapshotSpec>,
    ) -> raft::RawNode<RocksLogStorage> {
        use raft::eraftpb::{Message, MessageType};

        let last = entries.last().map_or(0, |e| e.index);
        let store = catchup_store(name, &mut conf, &entries, snapshot);
        let config = conf.new_raft_conf(1, last);
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let mut node = raft::RawNode::new(&config, store, &logger).unwrap();
        node.campaign().unwrap();
        fn vote(node: &mut raft::RawNode<RocksLogStorage>, msg_type: MessageType, term: u64) {
            node.step(Message {
                msg_type: msg_type.into(),
                from: 2,
                to: 1,
                term,
                ..Default::default()
            })
            .unwrap()
        }
        if node.raft.state == raft::StateRole::PreCandidate {
            let term = node.raft.term + 1;
            vote(&mut node, MessageType::MsgRequestPreVoteResponse, term);
        }
        let term = node.raft.term;
        vote(&mut node, MessageType::MsgRequestVoteResponse, term);
        assert_eq!(node.raft.state, raft::StateRole::Leader);
        node.raft.msgs.clear();
        node
    }

    /// Node 2 answers the leader's first probe with "my log is empty".
    fn follower_2_is_empty(
        node: &mut raft::RawNode<RocksLogStorage>,
    ) -> Vec<raft::eraftpb::Message> {
        use raft::eraftpb::{Message, MessageType};
        let probe = node.raft.prs().get(2).unwrap().next_idx - 1;
        node.step(Message {
            msg_type: MessageType::MsgAppendResponse.into(),
            from: 2,
            to: 1,
            term: node.raft.term,
            index: probe,
            reject: true,
            reject_hint: 0,
            ..Default::default()
        })
        .unwrap();
        node.raft.msgs.drain(..).filter(|m| m.to == 2).collect()
    }

    fn catch_up_follower_2(
        name: &str,
        last: u64,
        snapshot: SnapshotSpec,
        catchup_entries: u64,
    ) -> Vec<raft::eraftpb::Message> {
        let conf = JournalConf {
            snapshot_catchup_entries: catchup_entries,
            ..Default::default()
        };
        let mut node = leader_over(name, conf, indexed_entries(1, last), Some(snapshot));
        follower_2_is_empty(&mut node)
    }

    // Once the follower accepts the probe, raft sends up to
    // `raft_max_inflight_msgs` appends at once. With batching on, raft-rs folds
    // them into one message with no size cap (a 247 MB frame against a 64 MiB
    // RPC limit was observed); the default must keep each within the cap.
    #[test]
    fn catch_up_appends_stay_within_the_message_size_cap() {
        use raft::eraftpb::{Message, MessageType};
        let max_size = 64 * 1024;
        let conf = JournalConf {
            raft_max_size_per_msg: max_size,
            snapshot_catchup_entries: 0,
            ..Default::default()
        };
        let mut node = leader_over("frame-cap", conf, sized_entries(1, 4_000, 1024), None);
        let probe = follower_2_is_empty(&mut node);
        assert_eq!(kinds(&probe), vec![MessageType::MsgAppend]);
        let accepted = probe[0].entries.last().unwrap().index;

        node.step(Message {
            msg_type: MessageType::MsgAppendResponse.into(),
            from: 2,
            to: 1,
            term: node.raft.term,
            index: accepted,
            ..Default::default()
        })
        .unwrap();
        let appends: Vec<_> = node
            .raft
            .msgs
            .drain(..)
            .filter(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgAppend)
            .collect();
        assert!(appends.len() > 1, "replicate state sends several appends");
        for m in &appends {
            let bytes: u64 = m.entries.iter().map(|e| e.encoded_len() as u64).sum();
            assert!(
                m.entries.len() == 1 || bytes <= max_size,
                "append of {} entries carries {} bytes, cap {}",
                m.entries.len(),
                bytes,
                max_size
            );
        }
    }

    fn kinds(msgs: &[raft::eraftpb::Message]) -> Vec<raft::eraftpb::MessageType> {
        msgs.iter().map(|m| m.get_msg_type()).collect()
    }

    #[test]
    fn far_behind_follower_gets_the_snapshot_instead_of_the_log() {
        use raft::eraftpb::MessageType;
        let msgs = catch_up_follower_2("far", 2_000, (1_500, 1, 1_500), 1_000);
        assert_eq!(kinds(&msgs), vec![MessageType::MsgSnapshot]);
        assert_eq!(msgs[0].get_snapshot().get_metadata().index, 1_500);
    }

    fn assert_log_from_empty(msgs: &[raft::eraftpb::Message]) {
        assert_eq!(kinds(msgs), vec![raft::eraftpb::MessageType::MsgAppend]);
        assert_eq!(
            msgs[0].index, 0,
            "append starts from the follower's empty log"
        );
    }

    // The follower would download the checkpoint from its owner. Only the
    // sending leader is sure to be up, and a wiped member cannot install a copy
    // it owns itself, so another node's snapshot keeps the log path.
    #[test]
    fn a_snapshot_owned_by_another_node_is_not_shipped() {
        assert_log_from_empty(&catch_up_follower_2(
            "owner-3",
            2_000,
            (1_500, 3, 1_500),
            1_000,
        ));
        assert_log_from_empty(&catch_up_follower_2(
            "owner-2",
            2_000,
            (1_500, 2, 1_500),
            1_000,
        ));
    }

    // Entries above the snapshot's UFS watermark are not in the checkpoint; a
    // promoted follower must still find them in its log for UFS replay.
    #[test]
    fn a_snapshot_with_owed_ufs_replay_is_not_shipped() {
        assert_log_from_empty(&catch_up_follower_2(
            "ufs-owed",
            2_000,
            (1_500, 1, 1_499),
            1_000,
        ));
    }

    #[test]
    fn small_lag_or_zero_threshold_keeps_the_log_path() {
        use raft::eraftpb::MessageType;
        // The snapshot covers fewer entries than the threshold.
        let msgs = catch_up_follower_2("small", 2_000, (500, 1, 500), 1_000);
        assert_eq!(kinds(&msgs), vec![MessageType::MsgAppend]);
        // Zero turns the redirect off.
        let msgs = catch_up_follower_2("off", 2_000, (1_500, 1, 1_500), 0);
        assert_eq!(kinds(&msgs), vec![MessageType::MsgAppend]);
    }

    /// `entries()` chooses the redirect over snapshot A (1500, ours, nothing
    /// owed), then `register` lands before raft's `snapshot()` call reads
    /// SNAP_KEY: the interleaving of `specs/SnapshotRedirect.tla`.
    fn redirect_then_register(
        name: &str,
        register: SnapshotSpec,
    ) -> (RocksLogStorage, LibRaftResult<Snapshot>) {
        let mut conf = JournalConf {
            snapshot_catchup_entries: 1_000,
            ..Default::default()
        };
        let store = catchup_store(
            name,
            &mut conf,
            &indexed_entries(1, 2_000),
            Some((1_500, 1, 1_500)),
        );
        let decided = store.entries(1, 2_001, None, GetEntriesContext::empty(true));
        assert_eq!(
            decided.unwrap_err(),
            raft::Error::Store(raft::StorageError::Compacted)
        );
        let (index, owner, ufs_applied) = register;
        store
            .create_snapshot(snapshot_data(index, owner, ufs_applied))
            .unwrap();
        let sent = store.snapshot(0, 2);
        (store, sent)
    }

    // The record raft would send replaced the validated one and fails the
    // predicate: owed UFS replay, another owner, or an older index. Shipping
    // it would leave the follower without entries UFS replay needs (or
    // downloading from a node that may be down), so the send is refused and
    // the next append decides again, here on the log path.
    #[test]
    fn a_snapshot_registered_after_the_redirect_decision_is_checked_before_sending() {
        let unavailable = raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable);
        for (name, register, next_is_log) in [
            ("race-ufs-owed", (1_600, 1, 1_599), true),
            ("race-owner-3", (1_600, 3, 1_600), true),
            ("race-older", (1_400, 1, 1_400), false),
        ] {
            let (store, sent) = redirect_then_register(name, register);
            assert_eq!(sent.unwrap_err(), unavailable, "{name}");
            let next = store.entries(1, 2_001, None, GetEntriesContext::empty(true));
            assert_eq!(next.is_ok(), next_is_log, "{name}: {next:?}");
        }
    }

    #[test]
    fn a_newer_eligible_snapshot_is_sent_in_place_of_the_validated_one() {
        let (_, sent) = redirect_then_register("race-newer", (1_600, 1, 1_600));
        assert_eq!(sent.unwrap().get_metadata().index, 1_600);
    }
}
