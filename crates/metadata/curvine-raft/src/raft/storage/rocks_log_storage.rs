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

use crate::conf::JournalConf;
use crate::proto::raft::SnapshotData;
use crate::raft::storage::{LogStorage, RocksStorageCore, SnapshotPins, VerifiedOwedRange};
use crate::raft::{LibRaftResult, RaftError, RaftResult};
use curvine_core_error::CommonResult;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::util::limit_size;
use raft::{GetEntriesContext, RaftState, Storage};
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

#[derive(Clone)]
pub struct RocksLogStorage {
    core: Arc<RwLock<RocksStorageCore>>,
    compact_retain_entries: u64,
    // Every clone of the store shares this lock, so the application layer that
    // collects snapshot evidence, the adoption jobs and the install paths all
    // serialize against the same critical section.
    snapshot_install_lock: Arc<Mutex<()>>,
    // Shared with the application layer as well: a checkpoint an install is
    // still restoring from must survive the checkpoint purges that layer runs.
    snapshot_pins: Arc<Mutex<SnapshotPins>>,
}

impl RocksLogStorage {
    pub fn new(core: RocksStorageCore) -> Self {
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: 0,
            snapshot_install_lock: Arc::new(Mutex::new(())),
            snapshot_pins: Arc::new(Mutex::new(SnapshotPins::default())),
        }
    }

    pub fn from_conf(conf: &JournalConf, format: bool) -> Self {
        let core = RocksStorageCore::new(conf.db_conf(), format);
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: (conf.retain_checkpoint_num as u64)
                .saturating_mul(conf.snapshot_entries),
            snapshot_install_lock: Arc::new(Mutex::new(())),
            snapshot_pins: Arc::new(Mutex::new(SnapshotPins::default())),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, RocksStorageCore> {
        self.core.read().unwrap()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, RocksStorageCore> {
        self.core.write().unwrap()
    }

    /// Pin a checkpoint directory while an application restore reads it. The
    /// application layer sees the same registry, so its checkpoint purges
    /// keep the directory.
    pub fn pin_checkpoint(&self, dir: &str, applied: u64, ufs_floor: u64) {
        self.snapshot_pins
            .lock()
            .unwrap()
            .pin(dir, applied, ufs_floor);
    }

    /// Whether `dir` still serves a pending application restore and must not
    /// be purged.
    pub fn checkpoint_is_pinned(&self, dir: &str) -> bool {
        self.snapshot_pins.lock().unwrap().is_pinned(dir)
    }

    pub fn lib_error(error: RaftError) -> raft::Error {
        match error {
            RaftError::Raft(e) => e.source,
            e => raft::Error::Io(io::Error::other(e)),
        }
    }

    /// The owed range of a snapshot still being created. Snapshot creation
    /// stages it here and registration promotes it atomically, so a creation
    /// that never publishes cannot corrupt the registered snapshot's record.
    pub fn stage_verified_owed_range(&self, range: VerifiedOwedRange) -> RaftResult<()> {
        self.write().stage_verified_owed_range(range)
    }

    pub fn pending_verified_owed_range(&self) -> RaftResult<Option<VerifiedOwedRange>> {
        self.read().pending_verified_owed_range()
    }

    pub fn clone_store(&self) -> Arc<RwLock<RocksStorageCore>> {
        self.core.clone()
    }

    pub fn hard_state(&self) -> HardState {
        self.core.read().unwrap().hard_state().clone()
    }

    /// Serialize snapshot evidence collection, staging, registration, adoption
    /// and installation. Every clone of this store waits on the same lock, so
    /// a creation's evidence scan cannot observe an adoption's or an install's
    /// rows halfway through being rewritten.
    pub fn lock_snapshot_install(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.snapshot_install_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// [`Self::lock_snapshot_install`] without waiting. The apply worker uses
    /// it so it never blocks on a lock whose holder may be waiting for that
    /// very worker to produce a snapshot.
    pub fn try_lock_snapshot_install(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        match self.snapshot_install_lock.try_lock() {
            Ok(guard) => Some(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    // RocksDB metrics of the journal DB. Takes only the read lock: a scrape runs
    // alongside other readers and holds off log writes only while it reads the
    // RocksDB properties.
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.read().get_rocksdb_metrics()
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

    fn put_covered_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.write();
        store.put_covered_entries(entries)
    }

    fn delete_covered_entries(&self, low: u64, high: u64) -> RaftResult<()> {
        let mut store = self.write();
        store.delete_covered_entries(low, high)
    }

    fn verified_owed_range(&self) -> RaftResult<Option<VerifiedOwedRange>> {
        let store = self.read();
        store.verified_owed_range()
    }

    fn set_verified_owed_range(&self, range: VerifiedOwedRange) -> RaftResult<()> {
        let mut store = self.write();
        store.set_verified_owed_range(range)
    }

    fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
        let mut store = self.write();
        store.set_hard_state(hard_state.clone())
    }

    fn hard_state(&self) -> RaftResult<HardState> {
        Ok(RocksLogStorage::hard_state(self))
    }

    fn snapshot_install_lock(&self) -> Option<Arc<Mutex<()>>> {
        Some(self.snapshot_install_lock.clone())
    }

    fn snapshot_pins(&self) -> Option<Arc<Mutex<SnapshotPins>>> {
        Some(self.snapshot_pins.clone())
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

    fn replace_snapshot_data(&self, data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
        self.replace_snapshot_data_with_verified(data, None)
    }

    fn replace_snapshot_data_with_verified(
        &self,
        data: SnapshotData,
        verified: Option<VerifiedOwedRange>,
    ) -> RaftResult<Option<SnapshotData>> {
        self.write()
            .replace_snapshot_data_with_verified(data, verified)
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
        if core.trigger_log_unavailable && context.can_async() {
            core.get_entries_context = Some(context);
            return Err(raft::Error::Store(
                raft::StorageError::LogTemporarilyUnavailable,
            ));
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
        if core.trigger_snap_unavailable {
            core.trigger_snap_unavailable = false;
            Err(raft::Error::Store(
                raft::StorageError::SnapshotTemporarilyUnavailable,
            ))
        } else {
            let snap = core.last_snapshot().map_err(Self::lib_error)?;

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
    use crate::conf::JournalConfExt;
    use crate::raft::{OwedEntriesWriter, RaftUtils, OWED_ENTRIES_PAGE};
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

    // Appending over a suffix of the log must retire the entries the new range
    // does not cover: raft never serves them again, but a snapshot probe reads
    // `scan_entries` and must not see a mixed history as one continuous log.
    #[test]
    fn appending_over_a_suffix_retires_the_obsolete_entries() {
        let store = test_store("overwrite-retires-suffix", 10, 1);
        store.append(&indexed_entries(1, 10)).unwrap();

        let mut conflicting = indexed_entries(5, 7);
        for entry in &mut conflicting {
            entry.term = 2;
        }
        store.append(&conflicting).unwrap();

        assert_eq!(store.last_index().unwrap(), 7);
        let kept = store.scan_entries(1, 11).unwrap();
        assert_eq!(
            kept.iter().map(|e| (e.index, e.term)).collect::<Vec<_>>(),
            vec![(1, 1), (2, 1), (3, 1), (4, 1), (5, 2), (6, 2), (7, 2)],
            "the obsolete suffix above the overwrite must be gone"
        );
    }

    // A journal written before append retired overwritten suffixes can hold
    // rows above the persisted tail: the persisted range stops at the new
    // last index, but the old history's rows survive on disk. Reopening must
    // durably drop them before a snapshot installation raises the tail over
    // them and the owed-range probe accepts the mixed history.
    #[test]
    fn reopening_retires_entries_above_the_persisted_tail() {
        let conf = JournalConf {
            journal_dir: Utils::test_sub_dir(format!(
                "rocks-reopen-stale-tail-{}",
                Utils::rand_id()
            )),
            ..Default::default()
        };
        FileUtils::delete_path(&conf.journal_dir, true).unwrap();
        {
            let store = RocksLogStorage::from_conf(&conf, true);
            store.append(&indexed_entries(1, 10)).unwrap();

            let mut conflicting = indexed_entries(5, 7);
            for entry in &mut conflicting {
                entry.term = 2;
            }
            store.append(&conflicting).unwrap();
            assert_eq!(store.last_index().unwrap(), 7);

            // Re-plant what the pre-fix append left behind: the persisted
            // tail stays 7 while rows 8..=10 of the term-1 history remain
            // physically present.
            store.put_covered_entries(&indexed_entries(8, 10)).unwrap();
            assert_eq!(store.scan_entries(8, 11).unwrap().len(), 3);
        }

        let reopened = RocksLogStorage::from_conf(&conf, false);
        assert_eq!(reopened.last_index().unwrap(), 7);
        assert_eq!(reopened.scan_entries(1, 8).unwrap().len(), 7);
        assert!(
            reopened.scan_entries(8, 11).unwrap().is_empty(),
            "reopen must durably retire entries above the persisted tail"
        );
    }

    // A cleanup interrupted after deleting its first page leaves a hole: the
    // next reopen must seek past it instead of stopping at the empty page,
    // or the surviving rows stay probeable by a later snapshot.
    #[test]
    fn reopening_retires_a_stale_suffix_behind_an_interrupted_cleanup_hole() {
        let conf = JournalConf {
            journal_dir: Utils::test_sub_dir(format!(
                "rocks-reopen-cleanup-hole-{}",
                Utils::rand_id()
            )),
            ..Default::default()
        };
        FileUtils::delete_path(&conf.journal_dir, true).unwrap();
        {
            let store = RocksLogStorage::from_conf(&conf, true);
            store.append(&indexed_entries(1, 7)).unwrap();
            assert_eq!(store.last_index().unwrap(), 7);

            // A previous reopen deleted [8, 1032) and crashed; the rows
            // beyond the hole are still on disk.
            store
                .put_covered_entries(&indexed_entries(1032, 1200))
                .unwrap();
        }

        let reopened = RocksLogStorage::from_conf(&conf, false);
        assert_eq!(reopened.last_index().unwrap(), 7);
        assert_eq!(reopened.scan_entries(1, 8).unwrap().len(), 7);
        assert!(
            reopened.scan_entries(8, 1201).unwrap().is_empty(),
            "the sweep must seek past the interrupted-cleanup hole"
        );
    }

    // A member that downloaded a snapshot never had the entries the snapshot
    // covers, so the payload restores them below `first_index`: UFS replay can
    // read them, raft must not.
    #[test]
    fn put_covered_entries_restores_the_ufs_backlog_of_a_remote_snapshot() {
        let store = test_store("covered-entries", 0, 0);
        store.apply_snapshot(snapshot_at(10, 2)).unwrap();
        assert_eq!(store.first_index().unwrap(), 11);

        store.put_covered_entries(&indexed_entries(4, 10)).unwrap();

        assert_eq!(
            store.scan_entries(4, 11).unwrap().len(),
            7,
            "the owed (ufs_applied, snapshot] range must be replayable"
        );
        assert_eq!(
            store.first_index().unwrap(),
            11,
            "covered entries must not move the raft floor"
        );
        assert_eq!(store.last_index().unwrap(), 10);
        assert!(
            store
                .entries(4, 11, None, GetEntriesContext::empty(false))
                .is_err(),
            "raft must not serve entries a snapshot covers"
        );
    }

    #[test]
    fn owed_entries_payload_round_trips_in_pages() {
        let dir = Utils::test_sub_dir(format!("owed-entries-{}", Utils::rand_id()));
        std::fs::create_dir_all(&dir).unwrap();

        let entries = indexed_entries(1, (OWED_ENTRIES_PAGE as u64) * 2 + 3);
        let mut writer = OwedEntriesWriter::create(&dir).unwrap();
        // Uneven appends must not leak into the page boundaries of the reader.
        writer.append(&entries[..7]).unwrap();
        writer.append(&entries[7..]).unwrap();
        assert!(writer.finish().unwrap() > 0);

        let mut seen = Vec::new();
        let total = RaftUtils::read_owed_entries(&dir, |page| {
            assert!(page.len() <= OWED_ENTRIES_PAGE);
            seen.extend(page.iter().map(|entry| entry.index));
            Ok(())
        })
        .unwrap();

        assert_eq!(total, entries.len() as u64);
        assert_eq!(seen, (1..=entries.len() as u64).collect::<Vec<_>>());

        // A corrupted length prefix must fail instead of allocating it.
        let bogus = Utils::test_sub_dir(format!("owed-bogus-{}", Utils::rand_id()));
        std::fs::create_dir_all(&bogus).unwrap();
        std::fs::write(
            RaftUtils::owed_entries_path(&bogus),
            (u32::MAX).to_le_bytes(),
        )
        .unwrap();
        assert!(RaftUtils::read_owed_entries(&bogus, |_| Ok(())).is_err());

        FileUtils::delete_path(&dir, true).unwrap();
        FileUtils::delete_path(&bogus, true).unwrap();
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

    /// Node 1 leading a 3-member group, built with the production raft config
    /// from `conf`, over a committed log of `entries`.
    fn leader_over(
        name: &str,
        mut conf: JournalConf,
        entries: Vec<Entry>,
    ) -> raft::RawNode<RocksLogStorage> {
        use raft::eraftpb::{Message, MessageType};

        conf.journal_dir =
            Utils::test_sub_dir(format!("rocks-catchup-{}-{}", name, Utils::rand_id()));
        FileUtils::delete_path(&conf.journal_dir, true).unwrap();
        let last = entries.last().map_or(0, |e| e.index);
        let store = RocksLogStorage::from_conf(&conf, true);
        store
            .set_conf_state(&ConfState {
                voters: vec![1, 2, 3],
                ..Default::default()
            })
            .unwrap();
        store.append(&entries).unwrap();
        store
            .set_hard_state(&HardState {
                term: 1,
                vote: 0,
                commit: last,
            })
            .unwrap();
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
            ..Default::default()
        };
        let mut node = leader_over("frame-cap", conf, sized_entries(1, 4_000, 1024));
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

    fn payload(snapshot_id: u64) -> SnapshotData {
        let applied = crate::proto::raft::AppliedIndex {
            index: 10,
            term: 1,
            ..Default::default()
        };
        SnapshotData {
            snapshot_id,
            fsm_state: crate::proto::raft::FsmState {
                applied: applied.clone(),
                ufs_applied: applied,
            },
            ..Default::default()
        }
    }

    #[test]
    fn the_one_argument_replacement_still_registers_the_payload() {
        let store = test_store("one-arg-replace", 0, 0);
        store.append(&indexed_entries(1, 10)).unwrap();
        store.set_hard_state_commit(10).unwrap();

        store.replace_snapshot_data(payload(7)).unwrap();

        let snapshot = store.snapshot(0, 0).unwrap();
        let registered = SnapshotData::decode(snapshot.data.as_ref()).unwrap();
        assert_eq!(registered.snapshot_id, 7);
    }

    #[test]
    fn the_core_one_argument_replacement_still_registers_the_payload() {
        let store = test_store("core-one-arg-replace", 0, 0);
        store.append(&indexed_entries(1, 10)).unwrap();
        store.set_hard_state_commit(10).unwrap();

        store.write().replace_snapshot_data(payload(8)).unwrap();

        let snapshot = store.snapshot(0, 0).unwrap();
        let registered = SnapshotData::decode(snapshot.data.as_ref()).unwrap();
        assert_eq!(registered.snapshot_id, 8);
    }
}
