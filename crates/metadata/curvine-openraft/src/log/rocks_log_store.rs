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

use std::collections::HashMap;
use std::io;
use std::ops::Bound;
use std::ops::RangeBounds;
use std::sync::Arc;

use crate::codec::LabCodec;
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId, StoredSnapshot, Vote};
use curvine_core_error::{err_ext, CommonResult};
use curvine_rocksdb::DBConf;
use curvine_rocksdb::DBEngine;
use curvine_rocksdb::RocksUtils;
use curvine_rocksdb::WriteBatch;
use curvine_runtime::sync::ArcRwLock;
use openraft_core::entry::RaftEntry;
use openraft_core::storage::IOFlushed;
use openraft_core::storage::RaftLogReader;
use openraft_core::storage::RaftLogStorage;
use openraft_core::LogState;
use openraft_core::OptionalSend;
use tokio::task::spawn_blocking;

/// In-memory mirror of the durable log metadata.
///
/// The lock protects only this mirror. DB access relies on [`DBEngine`]'s own
/// synchronization and RocksDB's snapshot iterators, so no lock is held across
/// DB IO.
struct State {
    committed: Option<LogId>,
    last_purged: Option<LogId>,
    last_log: Option<LogId>,
    vote: Option<Vote>,
}

/// Write methods rely on openraft serializing [`RaftLogStorage`] calls (`&mut
/// self`); the lock only makes mirror updates atomic against concurrent
/// [`RaftLogReader`] clones.
#[derive(Clone)]
pub struct RocksLogStore {
    db: Arc<DBEngine>,
    /// Purge retention window; fixed at construction.
    retain: u64,
    state: ArcRwLock<State>,
}

impl RocksLogStore {
    const META_CF: &str = "meta";
    const LOGS_CF: &str = "logs";

    const VOTE_KEY: &[u8] = &[0x01u8];
    const COMMITTED_KEY: &[u8] = &[0x02u8];
    const LAST_PURGED_KEY: &[u8] = &[0x03u8];
    const LAST_LOG_KEY: &[u8] = &[0x04u8];
    const SNAPSHOT_KEY: &[u8] = &[0x05u8];

    pub fn new(conf: DBConf, compact_retain_entries: u64, format: bool) -> LabResult<Self> {
        let conf = conf
            .add_cf(Self::META_CF)
            .add_cf(Self::LOGS_CF)
            .set_disable_wal(false);

        let db = Arc::new(DBEngine::new(conf, format)?);
        let vote = Self::load_meta(&db, Self::VOTE_KEY)?;
        let committed = Self::load_meta(&db, Self::COMMITTED_KEY)?;
        let last_purged = Self::load_meta(&db, Self::LAST_PURGED_KEY)?;
        let last_log = Self::load_meta(&db, Self::LAST_LOG_KEY)?;

        let state = State {
            committed,
            last_purged,
            last_log,
            vote,
        };
        Ok(Self {
            db,
            retain: compact_retain_entries,
            state: ArcRwLock::new(state),
        })
    }

    pub fn rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.db.get_rocksdb_metrics()
    }

    fn load_meta<T: LabCodec>(db: &DBEngine, key: &[u8]) -> LabResult<Option<T>> {
        match db.get_cf(Self::META_CF, key)? {
            None => Ok(None),
            Some(bytes) => Ok(Some(T::decode(&bytes)?)),
        }
    }

    pub fn read_snapshot(db: &DBEngine) -> LabResult<Option<StoredSnapshot>> {
        Self::load_meta::<StoredSnapshot>(db, Self::SNAPSHOT_KEY)
    }

    pub fn write_snapshot(db: &DBEngine, snapshot: StoredSnapshot) -> LabResult<()> {
        db.put_cf(Self::META_CF, Self::SNAPSHOT_KEY, snapshot.encode())?;
        db.flush_wal(true)?;
        Ok(())
    }

    fn log_key(index: u64) -> [u8; 8] {
        RocksUtils::u64_to_bytes(index)
    }

    fn range_to_key(range: impl RangeBounds<u64>) -> ([u8; 8], [u8; 8]) {
        let start = match range.start_bound() {
            Bound::Included(index) => Self::log_key(*index),
            Bound::Excluded(index) => Self::log_key(index.saturating_add(1)),
            Bound::Unbounded => Self::log_key(0),
        };
        let end = match range.end_bound() {
            Bound::Included(index) => Self::log_key(index.saturating_add(1)),
            Bound::Excluded(index) => Self::log_key(*index),
            Bound::Unbounded => Self::log_key(u64::MAX),
        };
        (start, end)
    }

    pub async fn save_snapshot(&self, snapshot: StoredSnapshot) -> LabResult<()> {
        snapshot.validate()?;
        let db = self.db.clone();
        spawn_blocking(move || -> LabResult<()> {
            if let Some(stored) = Self::read_snapshot(&db)? {
                Self::reject_snapshot_regression(&stored, &snapshot)?;
            }
            Self::write_snapshot(&db, snapshot)
        })
        .await
        .map_err(LabError::other)??;
        Ok(())
    }

    fn reject_snapshot_regression(stored: &StoredSnapshot, next: &StoredSnapshot) -> LabResult<()> {
        let position = |snapshot: &StoredSnapshot| {
            snapshot
                .meta
                .last_log_id
                .as_ref()
                .map(|log_id| (log_id.index, log_id.leader_id.term))
        };

        match (position(stored), position(next)) {
            (Some(stored_pos), Some(next_pos)) if next_pos.0 < stored_pos.0 => {
                err_ext!(LabError::invalid(format!(
                    "snapshot at index {} is older than the stored snapshot at index {}",
                    next_pos.0, stored_pos.0
                )))
            }
            (Some(stored_pos), Some(next_pos))
                if next_pos.0 == stored_pos.0 && next_pos.1 != stored_pos.1 =>
            {
                err_ext!(LabError::invalid(format!(
                    "snapshot term {} conflicts with the stored snapshot term {} at index {}",
                    next_pos.1, stored_pos.1, next_pos.0
                )))
            }
            (Some(stored_pos), None) => err_ext!(LabError::invalid(format!(
                "snapshot without a last log id is older than the stored snapshot at index {}",
                stored_pos.0
            ))),
            _ => Ok(()),
        }
    }

    fn read_entries(db: &DBEngine, start: &[u8; 8], end: &[u8; 8]) -> LabResult<Vec<Entry>> {
        let mut res = vec![];
        let iter = db.range_scan(Self::LOGS_CF, start, end)?;
        let mut prev_index: Option<u64> = None;

        for item in iter {
            let (key, value) = item?;
            let index = RocksUtils::u64_from_bytes(&key)?;
            let entry = Entry::decode(&value)?;

            if index != entry.log_id_parts().1 {
                return err_ext!(LabError::invalid(format!(
                    "log entry stored under key {} carries index {}",
                    index,
                    entry.log_id_parts().1
                )));
            }
            if let Some(prev) = prev_index.filter(|prev| index != prev.saturating_add(1)) {
                return err_ext!(LabError::invalid(format!(
                    "log gap: index {} does not follow {}",
                    index, prev
                )));
            }
            prev_index = Some(index);
            res.push(entry);
        }
        Ok(res)
    }

    fn read_entry(db: &DBEngine, index: u64) -> LabResult<Option<Entry>> {
        let bytes = db.get_cf(Self::LOGS_CF, Self::log_key(index))?;
        match bytes {
            None => Ok(None),
            Some(bytes) => Ok(Some(Entry::decode(&bytes)?)),
        }
    }

    /// Persist in one batch (memtable only, no fsync); the caller's WAL flush
    /// finishes durability.
    fn write_entries(
        db: &DBEngine,
        entries: Vec<Entry>,
        last_purged: Option<LogId>,
        last_log: Option<LogId>,
    ) -> LabResult<Option<LogId>> {
        let mut batch = WriteBatch::new(db);
        let mut first_index: Option<u64> = None;
        let mut prev_index: Option<u64> = None;
        let mut last_log_id: Option<LogId> = None;

        for entry in entries {
            let index = entry.log_id_parts().1;
            if let Some(prev) = prev_index.filter(|prev| index != prev.saturating_add(1)) {
                return err_ext!(LabError::invalid(format!(
                    "non-contiguous append: entry index {} does not follow {}",
                    index, prev
                )));
            }
            first_index.get_or_insert(index);
            prev_index = Some(index);
            batch.put_cf(Self::LOGS_CF, Self::log_key(index), entry.encode())?;
            last_log_id = Some(entry.log_id());
        }

        // `append` short-circuits empty batches; keep this as a defensive guard.
        let Some((first_index, last_log_id)) = first_index.zip(last_log_id) else {
            return Ok(None);
        };

        if let Some(purged) = last_purged
            .as_ref()
            .filter(|purged| first_index <= purged.index)
        {
            return err_ext!(LabError::invalid(format!(
                "append rewrites purged entries: index {} is not above the purge marker index {}",
                first_index, purged.index
            )));
        }

        // An append may rewrite the non-purged suffix (idempotent retry or
        // conflict resolution); only the purge marker is a hard floor.
        let stored_last = last_log.or(last_purged);
        if let Some(stored_last) = &stored_last {
            if last_log_id.index < stored_last.index {
                return err_ext!(LabError::invalid(format!(
                    "append ends below the stored tail: last index {} < {}, truncate first",
                    last_log_id.index, stored_last.index
                )));
            }
            let Some(next) = stored_last.index.checked_add(1) else {
                return err_ext!(LabError::invalid("append follows the maximum log index"));
            };
            if first_index > next {
                return err_ext!(LabError::invalid(format!(
                    "append leaves a hole: index {} is beyond the next index {}",
                    first_index, next
                )));
            }
        }

        batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, last_log_id.encode())?;
        batch.commit()?;
        Ok(Some(last_log_id))
    }

    /// Persist the truncate batch and fsync the WAL; the caller updates the
    /// mirror.
    fn write_truncate(
        db: &DBEngine,
        last_log_id: Option<LogId>,
        last_log: Option<LogId>,
        last_purged: Option<LogId>,
    ) -> LabResult<()> {
        if let Some(log_id) = &last_log_id {
            if let Some(stored_last) = last_log.as_ref().filter(|last| log_id.index > last.index) {
                return err_ext!(LabError::invalid(format!(
                    "truncate is beyond the stored tail: index {} > {}",
                    log_id.index, stored_last.index
                )));
            }
            if let Some(purged) = last_purged
                .as_ref()
                .filter(|purged| log_id.index < purged.index)
            {
                return err_ext!(LabError::invalid(format!(
                    "truncate is below the purge marker: index {} < {}",
                    log_id.index, purged.index
                )));
            }
            if let Some(purged) = last_purged.as_ref() {
                if log_id.index == purged.index && purged != log_id {
                    return err_ext!(LabError::invalid(format!(
                        "truncate at the purge marker index {} carries a different log id",
                        log_id.index
                    )));
                }
            }
        }

        let mut batch = WriteBatch::new(db);
        let start = match &last_log_id {
            Some(log_id) => Self::log_key(log_id.index.saturating_add(1)),
            None => Self::log_key(0),
        };
        let end = Self::log_key(u64::MAX);

        batch.delete_range_cf(Self::LOGS_CF, start, end)?;
        match &last_log_id {
            Some(log_id) => batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, log_id.encode())?,
            None => batch.delete_cf(Self::META_CF, Self::LAST_LOG_KEY)?,
        }

        batch.commit_and_flush_wal(true)?;
        Ok(())
    }

    /// Persist the purge batch and fsync the WAL. Returns the new floor and tail
    /// (if it moved), or `None` for a no-op.
    fn write_purge(
        db: &DBEngine,
        log_id: LogId,
        retain: u64,
        last_purged: Option<LogId>,
        last_log: Option<LogId>,
    ) -> LabResult<Option<(LogId, Option<LogId>)>> {
        // Purging past the stored tail would advance the floor onto a missing
        // entry; reject it rather than fabricate a boundary log id.
        if let Some(stored_last) = last_log.or(last_purged) {
            if log_id.index > stored_last.index {
                return err_ext!(LabError::invalid(format!(
                    "purge is beyond the stored tail: index {} > {}",
                    log_id.index, stored_last.index
                )));
            }
        }

        // Keep `retain` entries below the requested purge point for UFS replay,
        // mirroring the journal compaction window in curvine-raft.
        let target = log_id.index.saturating_sub(retain);

        if let Some(purged) = &last_purged {
            if target <= purged.index {
                return Ok(None);
            }
        }

        if let Some(snapshot) = Self::read_snapshot(db)? {
            let covered = snapshot
                .meta
                .last_log_id
                .map(|log_id| log_id.index)
                .unwrap_or(0);
            if target > covered {
                return err_ext!(LabError::invalid(format!(
                    "purge target {} is beyond the durable snapshot at index {}",
                    target, covered
                )));
            }
        }

        // The recorded floor must carry the real log id at `target`, not a
        // fabricated leader id.
        let target_log_id = if target == log_id.index {
            log_id
        } else {
            match Self::read_entry(db, target)? {
                Some(entry) => entry.log_id(),
                None => return Ok(None),
            }
        };

        let mut batch = WriteBatch::new(db);
        batch.put_cf(Self::META_CF, Self::LAST_PURGED_KEY, target_log_id.encode())?;
        let moves_last = last_log.is_none_or(|last| last.index < target);
        if moves_last {
            batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, target_log_id.encode())?;
        }

        let start = match &last_purged {
            Some(purged) => Self::log_key(purged.index),
            None => Self::log_key(0),
        };
        batch.delete_range_cf(
            Self::LOGS_CF,
            start,
            Self::log_key(target.saturating_add(1)),
        )?;

        batch.commit_and_flush_wal(true)?;
        let new_last = if moves_last {
            Some(target_log_id)
        } else {
            None
        };
        Ok(Some((target_log_id, new_last)))
    }
}

impl RaftLogReader<Config> for RocksLogStore {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> IoResult<Vec<Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        let (start, end) = Self::range_to_key(range);
        let db = self.db.clone();
        let res = spawn_blocking(move || Self::read_entries(&db, &start, &end))
            .await
            .map_err(io::Error::other)??;
        Ok(res)
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.state.read().vote)
    }
}

impl RaftLogStorage<Config> for RocksLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> IoResult<LogState<Config>> {
        let (last_purged_log_id, last_log_id) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id: last_log_id.or(last_purged_log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> IoResult<()> {
        let db = self.db.clone();
        let state = self.state.clone();
        let vote = *vote;

        spawn_blocking(move || -> LabResult<()> {
            db.put_cf(Self::META_CF, Self::VOTE_KEY, vote.encode())?;
            db.flush_wal(true)?;
            state.write().vote = Some(vote);
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> IoResult<()> {
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            match &committed {
                Some(committed) => {
                    db.put_cf(Self::META_CF, Self::COMMITTED_KEY, committed.encode())?
                }
                None => db.delete_cf(Self::META_CF, Self::COMMITTED_KEY)?,
            }
            db.flush_wal(true)?;
            state.write().committed = committed;
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.state.read().committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Config>) -> IoResult<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        if entries.is_empty() {
            callback.io_completed(Ok(()));
            return Ok(());
        }

        let (last_purged, last_log) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };
        let db = self.db.clone();
        let state = self.state.clone();
        let written = spawn_blocking(move || -> LabResult<()> {
            if let Some(new_last) = Self::write_entries(&db, entries, last_purged, last_log)? {
                state.write().last_log = Some(new_last);
            }
            Ok(())
        })
        .await
        .map_err(io::Error::other)?;

        match written {
            Ok(()) => {
                // Entries are already readable from the memtable, so fsync the
                // WAL on a detached task and report completion only afterwards;
                // a crash before the flush drops un-acked entries, which raft
                // recovers from peers.
                let db = self.db.clone();
                drop(spawn_blocking(move || match db.flush_wal(true) {
                    Ok(()) => callback.io_completed(Ok(())),
                    Err(error) => callback.io_completed(Err(io::Error::other(error))),
                }));
                Ok(())
            }
            Err(error) => {
                callback.io_completed(Err(io::Error::new(error.io_kind(), error.to_string())));
                Err(error.into())
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> IoResult<()> {
        let (last_log, last_purged) = {
            let state = self.state.read();
            (state.last_log, state.last_purged)
        };
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            Self::write_truncate(&db, last_log_id, last_log, last_purged)?;
            state.write().last_log = last_log_id;
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> IoResult<()> {
        let retain = self.retain;
        let (last_purged, last_log) = {
            let state = self.state.read();
            (state.last_purged, state.last_log)
        };
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            if let Some((new_purged, new_last)) =
                Self::write_purge(&db, log_id, retain, last_purged, last_log)?
            {
                let mut state = state.write();
                state.last_purged = Some(new_purged);
                if let Some(new_last) = new_last {
                    state.last_log = Some(new_last);
                }
            }
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::codec::SnapshotProto;
    use crate::proto_utils::ProtoUtils;
    use crate::types::AppliedIndex;
    use crate::types::ApplyState;
    use crate::types::LabNode;
    use crate::types::SnapshotData;
    use crate::types::SnapshotFileInfo;
    use crate::types::SnapshotFileList;
    use curvine_runtime::common::Utils;
    use openraft_core::entry::EntryPayload;
    use openraft_core::type_config::alias::LeaderIdOf;
    use openraft_core::type_config::alias::MembershipOf;
    use openraft_core::type_config::alias::SnapshotMetaOf;
    use openraft_core::type_config::alias::StoredMembershipOf;
    use openraft_core::type_config::TypeConfigExt;
    use openraft_core::vote::RaftLeaderId;

    fn open(name: &str, retain: u64, format: bool) -> RocksLogStore {
        let dir = Utils::test_sub_dir(format!("openraft-log-{}-{}", name, Utils::rand_id()));
        RocksLogStore::new(DBConf::new(dir.as_str()), retain, format).unwrap()
    }

    fn log_id(index: u64) -> LogId {
        log_id_term(index, 1)
    }

    fn blank_entry(index: u64) -> Entry {
        entry_at(index, 1)
    }

    fn blank_entries(range: std::ops::RangeInclusive<u64>) -> Vec<Entry> {
        range.map(blank_entry).collect()
    }

    fn indices(entries: &[Entry]) -> Vec<u64> {
        entries.iter().map(|e| e.log_id_parts().1).collect()
    }

    fn log_id_term(index: u64, term: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 1), index)
    }

    fn entry_at(index: u64, term: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id_term(index, term), EntryPayload::Blank)
    }

    fn stored_snapshot(index: u64, bytes: &[u8]) -> StoredSnapshot {
        stored_snapshot_with_data(index, bytes, None)
    }

    fn stored_snapshot_with_data(
        index: u64,
        bytes: &[u8],
        files_data: Option<SnapshotFileList>,
    ) -> StoredSnapshot {
        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap();
        StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(index)),
                last_membership: StoredMembershipOf::<Config>::new(Some(log_id(index)), membership),
            },
            data: SnapshotData {
                node_id: 1,
                create_time: 1_700_000_000_000,
                bytes_data: Some(bytes.to_vec()),
                files_data,
                apply_state: ApplyState {
                    applied: AppliedIndex {
                        term: 1,
                        index,
                        op_id: index * 10,
                        rpc_id: index as i64,
                    },
                    ufs_applied: AppliedIndex {
                        term: 1,
                        index,
                        op_id: index * 10,
                        rpc_id: index as i64,
                    },
                },
                bytes_checksum: Some(index * 100),
            },
        }
    }

    #[tokio::test]
    async fn append_then_read_round_trip() {
        let mut store = open("round-trip", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let entries = store.try_get_log_entries(1..=5).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(state.last_purged_log_id, None);
    }

    #[tokio::test]
    async fn truncate_keeps_the_boundary_entry() {
        let mut store = open("truncate", 0, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.truncate_after(Some(log_id(5))).await.unwrap();

        let entries = store.try_get_log_entries(1..=10).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
    }

    #[tokio::test]
    async fn purge_keeps_only_the_retention_window() {
        let mut store = open("purge", 3, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(7));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        let entries = store.try_get_log_entries(1..=10).await.unwrap();
        assert_eq!(indices(&entries), vec![8, 9, 10]);
    }

    #[tokio::test]
    async fn restart_reloads_state_from_db() {
        let dir = Utils::test_sub_dir(format!("openraft-log-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, true).unwrap();
            // Await the append's background flush (the signal fires once the WAL
            // is fsynced) so the entries and the DB handle settle before the drop.
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=5), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store.save_committed(Some(log_id(5))).await.unwrap();
            store.save_vote(&Vote::new(1, 1)).await.unwrap();
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(
            store.read_committed().await.unwrap().map(|l| l.index),
            Some(5)
        );
        assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(1, 1)));

        let entries = store.try_get_log_entries(1..=5).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn append_overwrites_the_suffix() {
        let mut store = open("overwrite", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let rewrite: Vec<Entry> = (3..=6).map(|i| entry_at(i, 2)).collect();
        store.append(rewrite, IOFlushed::noop()).await.unwrap();

        let entries = store.try_get_log_entries(1..=6).await.unwrap();
        assert_eq!(indices(&entries), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(entries[0].log_id(), log_id_term(1, 1));
        assert_eq!(entries[2].log_id(), log_id_term(3, 2));
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|l| l.index),
            Some(6)
        );
    }

    #[tokio::test]
    async fn append_above_purge_marker_succeeds() {
        let mut store = open("append-after-purge", 3, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store
            .append(blank_entries(11..=12), IOFlushed::noop())
            .await
            .unwrap();

        let entries = store.try_get_log_entries(8..=12).await.unwrap();
        assert_eq!(indices(&entries), vec![8, 9, 10, 11, 12]);
    }

    #[tokio::test]
    async fn append_below_purge_marker_errors() {
        let mut store = open("append-below-purge", 3, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        assert!(store
            .append(blank_entries(5..=6), IOFlushed::noop())
            .await
            .is_err());

        let entries = store.try_get_log_entries(8..=10).await.unwrap();
        assert_eq!(indices(&entries), vec![8, 9, 10]);
    }

    #[tokio::test]
    async fn empty_append_completes_callback_without_writing() {
        let mut store = open("empty-append", 0, true);
        let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
        store
            .append(Vec::<Entry>::new(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
    }

    #[tokio::test]
    async fn save_committed_none_clears_the_key() {
        let dir = Utils::test_sub_dir(format!("openraft-log-commit-none-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, true).unwrap();
            store.save_committed(Some(log_id(3))).await.unwrap();
        }
        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, false).unwrap();
            assert_eq!(
                store.read_committed().await.unwrap().map(|l| l.index),
                Some(3)
            );
            store.save_committed(None).await.unwrap();
            assert_eq!(store.read_committed().await.unwrap(), None);
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, false).unwrap();
        assert_eq!(store.read_committed().await.unwrap(), None);
    }

    #[tokio::test]
    async fn snapshot_round_trip() {
        let store = open("snapshot-round-trip", 0, true);
        assert!(RocksLogStore::read_snapshot(&store.db).unwrap().is_none());

        let snapshot = stored_snapshot(5, b"payload");
        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(
            RocksLogStore::read_snapshot(&store.db).unwrap(),
            Some(snapshot)
        );
    }

    #[tokio::test]
    async fn newer_snapshot_replaces_the_previous() {
        let store = open("snapshot-replace", 0, true);
        store
            .save_snapshot(stored_snapshot(3, b"old"))
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot(5, b"new"))
            .await
            .unwrap();

        let loaded = RocksLogStore::read_snapshot(&store.db).unwrap().unwrap();
        assert_eq!(loaded.meta.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(loaded.data.bytes_data.as_deref(), Some(&b"new"[..]));
        assert_eq!(loaded.data.apply_state.applied.index, 5);
    }

    #[tokio::test]
    async fn snapshot_survives_reopen() {
        let dir = Utils::test_sub_dir(format!("openraft-log-snapshot-{}", Utils::rand_id()));
        {
            let store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, true).unwrap();
            store.save_snapshot(stored_snapshot(7, b"x")).await.unwrap();
        }

        let store = RocksLogStore::new(DBConf::new(dir.as_str()), 0, false).unwrap();
        let loaded = RocksLogStore::read_snapshot(&store.db).unwrap().unwrap();
        assert_eq!(loaded.meta.last_log_id.map(|l| l.index), Some(7));
        assert_eq!(loaded.data.bytes_data.as_deref(), Some(&b"x"[..]));
    }

    #[tokio::test]
    async fn snapshot_file_list_round_trips() {
        let store = open("snapshot-files", 0, true);
        let files = SnapshotFileList {
            dir: "/data/snapshot-5".to_string(),
            files: vec![
                SnapshotFileInfo {
                    path: "meta".to_string(),
                    mtime: 10,
                    ctime: 11,
                    len: 12,
                    checksum: 13,
                },
                SnapshotFileInfo {
                    path: "blocks/0001".to_string(),
                    mtime: 20,
                    ctime: 21,
                    len: 22,
                    checksum: 23,
                },
            ],
        };
        let snapshot = stored_snapshot_with_data(5, b"", Some(files));

        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(
            RocksLogStore::read_snapshot(&store.db).unwrap(),
            Some(snapshot)
        );
    }

    #[tokio::test]
    async fn empty_snapshot_round_trips() {
        let store = open("snapshot-empty", 0, true);
        let snapshot = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: None,
                last_membership: StoredMembershipOf::<Config>::default(),
            },
            data: SnapshotData {
                node_id: 0,
                create_time: 0,
                bytes_data: None,
                files_data: None,
                apply_state: ApplyState::default(),
                bytes_checksum: None,
            },
        };

        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(
            RocksLogStore::read_snapshot(&store.db).unwrap(),
            Some(snapshot)
        );
    }

    #[tokio::test]
    async fn snapshot_meta_mismatching_applied_is_rejected() {
        use prost::Message;

        let store = open("snapshot-meta-mismatch", 0, true);
        let mut proto = ProtoUtils::snapshot_to_proto(&stored_snapshot(5, b"payload"));
        proto.last_log_id.as_mut().unwrap().index = 6;
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::SNAPSHOT_KEY,
                proto.encode_to_vec(),
            )
            .unwrap();

        let err = RocksLogStore::read_snapshot(&store.db).unwrap_err();
        assert!(
            err.to_string()
                .contains("last log id index 6 does not match applied index 5"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn snapshot_without_membership_is_rejected() {
        use prost::Message;

        let store = open("snapshot-invalid", 0, true);
        let proto = SnapshotProto {
            last_log_id: None,
            last_membership: None,
            data: None,
        };
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::SNAPSHOT_KEY,
                proto.encode_to_vec(),
            )
            .unwrap();

        let err = RocksLogStore::read_snapshot(&store.db).unwrap_err();
        assert!(
            err.to_string().contains("last membership"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn snapshot_term_mismatching_applied_is_rejected() {
        use prost::Message;

        let store = open("snapshot-term-mismatch", 0, true);
        let mut proto = ProtoUtils::snapshot_to_proto(&stored_snapshot(5, b"payload"));
        proto.last_log_id.as_mut().unwrap().term = 2;
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::SNAPSHOT_KEY,
                proto.encode_to_vec(),
            )
            .unwrap();

        let err = RocksLogStore::read_snapshot(&store.db).unwrap_err();
        assert!(
            err.to_string()
                .contains("last log id term 2 does not match applied term 1"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn corrupt_snapshot_bytes_are_rejected() {
        let store = open("snapshot-corrupt", 0, true);
        store
            .db
            .put_cf(
                RocksLogStore::META_CF,
                RocksLogStore::SNAPSHOT_KEY,
                b"\xff\xff\xff\xff",
            )
            .unwrap();

        assert!(RocksLogStore::read_snapshot(&store.db).is_err());
    }

    #[tokio::test]
    async fn save_snapshot_rejects_an_inconsistent_snapshot() {
        let store = open("snapshot-save-invalid", 0, true);
        let mut snapshot = stored_snapshot(5, b"payload");
        snapshot.meta.last_log_id = Some(log_id(6));

        let err = store.save_snapshot(snapshot).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("last log id index 6 does not match applied index 5"),
            "unexpected error: {err}"
        );
        assert!(RocksLogStore::read_snapshot(&store.db).unwrap().is_none());
    }

    #[tokio::test]
    async fn save_snapshot_rejects_a_payload_without_checksum() {
        let store = open("snapshot-save-no-checksum", 0, true);
        let mut snapshot = stored_snapshot(5, b"payload");
        snapshot.data.bytes_checksum = None;

        let err = store.save_snapshot(snapshot).await.unwrap_err();
        assert!(
            err.to_string().contains("must be present together"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn save_snapshot_rejects_an_older_snapshot() {
        let store = open("snapshot-save-older", 0, true);
        store
            .save_snapshot(stored_snapshot(5, b"new"))
            .await
            .unwrap();

        let err = store
            .save_snapshot(stored_snapshot(3, b"old"))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("is older than the stored snapshot"),
            "unexpected error: {err}"
        );

        let loaded = RocksLogStore::read_snapshot(&store.db).unwrap().unwrap();
        assert_eq!(loaded.data.bytes_data.as_deref(), Some(&b"new"[..]));
    }

    #[tokio::test]
    async fn save_snapshot_rejects_a_conflicting_term_at_the_same_index() {
        let store = open("snapshot-save-conflict", 0, true);
        store
            .save_snapshot(stored_snapshot(5, b"new"))
            .await
            .unwrap();

        let mut conflicting = stored_snapshot(5, b"other");
        conflicting.meta.last_log_id = Some(log_id_term(5, 2));
        conflicting.data.apply_state.applied.term = 2;

        let err = store.save_snapshot(conflicting).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("conflicts with the stored snapshot"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn save_snapshot_accepts_the_same_snapshot_again() {
        let store = open("snapshot-save-idempotent", 0, true);
        let snapshot = stored_snapshot(5, b"payload");
        store.save_snapshot(snapshot.clone()).await.unwrap();
        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(
            RocksLogStore::read_snapshot(&store.db).unwrap(),
            Some(snapshot)
        );
    }

    #[tokio::test]
    async fn purge_beyond_the_durable_snapshot_errors() {
        let mut store = open("purge-beyond-snapshot", 0, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot(4, b"payload"))
            .await
            .unwrap();

        let err = store.purge(log_id(8)).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("purge target 8 is beyond the durable snapshot at index 4"),
            "unexpected error: {err}"
        );

        store.purge(log_id(4)).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(4));
    }

    #[test]
    fn range_to_key_maps_every_bound() {
        use std::ops::Bound;

        let k = RocksLogStore::log_key;

        assert_eq!(RocksLogStore::range_to_key(..), (k(0), k(u64::MAX)));
        assert_eq!(RocksLogStore::range_to_key(3..5), (k(3), k(5)));
        assert_eq!(RocksLogStore::range_to_key(3..=5), (k(3), k(6)));
        assert_eq!(
            RocksLogStore::range_to_key((Bound::Excluded(3u64), Bound::Unbounded)),
            (k(4), k(u64::MAX))
        );
    }

    #[tokio::test]
    async fn non_contiguous_append_errors() {
        let mut store = open("non-contiguous", 0, true);
        let entries = vec![blank_entry(1), blank_entry(3)];

        assert!(store.append(entries, IOFlushed::noop()).await.is_err());
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, None);
    }

    #[tokio::test]
    async fn append_leaving_a_hole_errors() {
        let mut store = open("hole", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store
            .append(blank_entries(8..=9), IOFlushed::noop())
            .await
            .is_err());
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|l| l.index),
            Some(5)
        );
    }

    #[tokio::test]
    async fn truncate_none_clears_everything() {
        let mut store = open("truncate-all", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn truncate_beyond_tail_errors() {
        let mut store = open("truncate-beyond", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store.truncate_after(Some(log_id(6))).await.is_err());
    }

    #[tokio::test]
    async fn purge_is_idempotent_and_tracks_its_floor() {
        let mut store = open("purge-twice", 2, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(8)
        );

        store.purge(log_id(10)).await.unwrap();
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(8)
        );

        store
            .append(blank_entries(11..=12), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(12)).await.unwrap();

        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(10)
        );
        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(indices(&entries), vec![11, 12]);
    }

    #[tokio::test]
    async fn purge_beyond_tail_errors() {
        let mut store = open("purge-beyond", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        assert!(store.purge(log_id(6)).await.is_err());
        assert_eq!(
            store.get_log_state().await.unwrap().last_purged_log_id,
            None
        );
    }

    #[tokio::test]
    async fn restart_restores_the_purge_floor() {
        let dir = Utils::test_sub_dir(format!("openraft-log-purge-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 3, true).unwrap();
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=10), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store.purge(log_id(10)).await.unwrap();
        }

        let mut store = RocksLogStore::new(DBConf::new(dir.as_str()), 3, false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(7));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(indices(&entries), vec![8, 9, 10]);
    }

    #[tokio::test]
    async fn truncate_none_keeps_the_purge_floor() {
        let mut store = open("truncate-none-after-purge", 3, true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(7));
        // openraft convention: an empty log reports the floor as its tail.
        assert_eq!(state.last_log_id.map(|l| l.index), Some(7));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn open_ended_reads() {
        let mut store = open("open-ended", 0, true);
        store
            .append(blank_entries(1..=6), IOFlushed::noop())
            .await
            .unwrap();

        assert_eq!(
            indices(&store.try_get_log_entries(..=3).await.unwrap()),
            vec![1, 2, 3]
        );
        assert_eq!(
            indices(&store.try_get_log_entries(4..).await.unwrap()),
            vec![4, 5, 6]
        );
        assert_eq!(
            indices(&store.try_get_log_entries(..).await.unwrap()),
            vec![1, 2, 3, 4, 5, 6]
        );
        assert_eq!(
            indices(
                &store
                    .try_get_log_entries((Bound::Excluded(3), Bound::Excluded(6)))
                    .await
                    .unwrap()
            ),
            vec![4, 5]
        );
    }

    #[tokio::test]
    async fn read_reports_a_physical_gap() {
        let mut store = open("physical-gap", 0, true);
        for index in [2, 4] {
            store
                .db
                .put_cf(
                    RocksLogStore::LOGS_CF,
                    RocksLogStore::log_key(index),
                    blank_entry(index).encode(),
                )
                .unwrap();
        }

        let err = store.try_get_log_entries(2..=4).await.unwrap_err();
        assert!(
            err.to_string().contains("log gap"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_see_growing_prefixes() {
        let mut store = open("concurrent-append", 0, true);
        let mut reader = store.clone();

        let scan = tokio::spawn(async move {
            let mut previous = 0usize;
            for _ in 0..200 {
                let got = indices(&reader.try_get_log_entries(..).await.unwrap());
                let expected: Vec<u64> = (1..=got.len() as u64).collect();
                assert_eq!(got, expected, "scan is not a prefix: {got:?}");
                assert!(
                    got.len() >= previous,
                    "prefix shrank: {previous} -> {}",
                    got.len()
                );
                previous = got.len();
            }
        });

        for index in 1..=100u64 {
            store
                .append(vec![blank_entry(index)], IOFlushed::noop())
                .await
                .unwrap();
        }
        scan.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_survive_purge_and_truncate() {
        let mut store = open("concurrent-churn", 2, true);
        store
            .append(blank_entries(1..=20), IOFlushed::noop())
            .await
            .unwrap();

        let mut reader = store.clone();
        let scan = tokio::spawn(async move {
            for _ in 0..200 {
                let got = indices(&reader.try_get_log_entries(..).await.unwrap());
                for pair in got.windows(2) {
                    assert_eq!(pair[1], pair[0] + 1, "torn view: {got:?}");
                }
            }
        });

        for round in 0..5u64 {
            let tail = 20 + round;
            store
                .append(vec![blank_entry(tail + 1)], IOFlushed::noop())
                .await
                .unwrap();
            store.purge(log_id(tail + 1)).await.unwrap();
            store
                .append(vec![blank_entry(tail + 2)], IOFlushed::noop())
                .await
                .unwrap();
            store.truncate_after(Some(log_id(tail + 1))).await.unwrap();
        }
        scan.await.unwrap();
    }

    #[tokio::test]
    async fn validation_error_carries_its_location() {
        let mut store = open("err-ctx", 0, true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let err = store
            .append(blank_entries(8..=9), IOFlushed::noop())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("rocks_log_store.rs"),
            "unexpected error: {err}"
        );
    }
}
