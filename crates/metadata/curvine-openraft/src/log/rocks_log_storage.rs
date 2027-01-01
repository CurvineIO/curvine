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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::io;
use std::ops::Bound;
use std::ops::RangeBounds;
use std::sync::Arc;

use crate::codec::LabCodec;
use crate::log::LogStorage;
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId, StoredSnapshot, Vote};
use curvine_core_error::{err_ext, CommonResult};
use curvine_rocksdb::DBConf;
use curvine_rocksdb::DBEngine;
use curvine_rocksdb::RocksUtils;
use curvine_rocksdb::WriteBatch;
use curvine_runtime::common::TimeSpent;
use curvine_runtime::sync::ArcRwLock;
use log::info;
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
    physical_purged: u64,
}

/// Write methods rely on openraft serializing [`RaftLogStorage`] calls (`&mut
/// self`); the lock only makes mirror updates atomic against concurrent
/// [`RaftLogReader`] clones.
#[derive(Clone)]
pub struct RocksLogStorage {
    db: Arc<DBEngine>,
    state: ArcRwLock<State>,
    node_id: u64,
}

impl RocksLogStorage {
    const META_CF: &str = "meta";
    const LOGS_CF: &str = "logs";

    const VOTE_KEY: &str = "vote";
    const COMMITTED_KEY: &str = "committed";
    const LAST_PURGED_KEY: &str = "last_purged";
    const LAST_LOG_KEY: &str = "last_log";
    const SNAPSHOT_KEY: &str = "snapshot";
    const PHYSICAL_PURGED_KEY: &str = "physical_purged";

    pub fn new(conf: DBConf, format: bool) -> LabResult<Self> {
        let conf = conf
            .add_cf(Self::META_CF)
            .add_cf(Self::LOGS_CF)
            .set_disable_wal(false);

        let db = Arc::new(DBEngine::new(conf, format)?);
        let vote = Self::read_from(&db, Self::VOTE_KEY)?;
        let committed = Self::read_from(&db, Self::COMMITTED_KEY)?;
        let last_purged = Self::read_from(&db, Self::LAST_PURGED_KEY)?;
        let last_log = Self::read_from(&db, Self::LAST_LOG_KEY)?;
        let physical_purged = Self::read_physical_purged(&db)?.unwrap_or_else(|| {
            last_purged
                .as_ref()
                .map_or(0, |purged: &LogId| purged.index)
        });

        let state = State {
            committed,
            last_purged,
            last_log,
            vote,
            physical_purged,
        };
        Ok(Self {
            db,
            state: ArcRwLock::new(state),
            node_id: 0,
        })
    }

    pub fn with_node_id(mut self, node_id: u64) -> Self {
        self.node_id = node_id;
        self
    }

    fn read_physical_purged(db: &DBEngine) -> LabResult<Option<u64>> {
        match db.get_cf(Self::META_CF, Self::PHYSICAL_PURGED_KEY)? {
            None => Ok(None),
            Some(bytes) => Ok(Some(
                RocksUtils::u64_from_bytes(&bytes).map_err(LabError::other)?,
            )),
        }
    }

    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.db.get_rocksdb_metrics()
    }

    fn log_bounds(&self) -> (Option<LogId>, Option<LogId>) {
        let state = self.state.read();
        (state.last_log, state.last_purged)
    }

    fn stored_tail(last_log: Option<LogId>, last_purged: Option<LogId>) -> Option<LogId> {
        last_log.or(last_purged)
    }

    fn read_from<T, K>(db: &DBEngine, key: K) -> LabResult<Option<T>>
    where
        T: LabCodec,
        K: AsRef<[u8]>,
    {
        match db.get_cf(Self::META_CF, key)? {
            None => Ok(None),
            Some(bytes) => Ok(Some(T::decode(&bytes)?)),
        }
    }

    fn save_from<T, K>(db: &DBEngine, key: K, value: &T) -> LabResult<()>
    where
        T: LabCodec,
        K: AsRef<[u8]>,
    {
        db.put_cf(Self::META_CF, key, value.encode()?)?;
        db.flush_wal(true)?;
        Ok(())
    }

    fn read_snapshot_from(db: &DBEngine) -> LabResult<Option<StoredSnapshot>> {
        Self::read_from(db, Self::SNAPSHOT_KEY)
    }

    fn snapshot_watermarks(db: &DBEngine) -> LabResult<(Option<u64>, u64)> {
        let snapshot = Self::read_snapshot_from(db)?;
        let applied = snapshot.as_ref().map(StoredSnapshot::index);
        let ufs_applied = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.data.ufs_applied.as_ref())
            .map_or(0, |id| id.index);
        Ok((applied, ufs_applied))
    }

    fn save_snapshot_to(
        db: &DBEngine,
        state: &ArcRwLock<State>,
        snapshot: &StoredSnapshot,
    ) -> LabResult<Option<StoredSnapshot>> {
        let previous = Self::read_snapshot_from(db)?;
        {
            let state = state.read();
            if let Some(purged) = state.last_purged {
                if snapshot.index() < purged.index {
                    return err_ext!(LabError::invalid(format!(
                        "snapshot index {} is below the purge marker {}",
                        snapshot.index(),
                        purged.index
                    )));
                }
            }
            let ufs_applied = snapshot.data.ufs_applied.as_ref().map_or(0, |id| id.index);
            if ufs_applied < state.physical_purged {
                return err_ext!(LabError::invalid(format!(
                    "snapshot UFS watermark {} is below the physical purge floor {}",
                    ufs_applied, state.physical_purged
                )));
            }
        }
        Self::save_from(db, Self::SNAPSHOT_KEY, snapshot)?;
        Ok(previous)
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

    /// Persist in one batch (memtable only, no fsync); the caller's WAL flush
    /// finishes durability.
    fn save_entries(
        db: &DBEngine,
        entries: Vec<Entry>,
        last_purged: Option<LogId>,
        last_log: Option<LogId>,
    ) -> LabResult<LogId> {
        // append rejects empty batches before calling.
        let first_index = entries[0].log_id_parts().1;
        let last_log_id = entries[entries.len() - 1].log_id();

        let mut batch = WriteBatch::new(db);
        let mut prev_index: Option<u64> = None;

        for entry in entries {
            let index = entry.log_id_parts().1;
            if index == u64::MAX {
                return err_ext!(LabError::invalid(
                    "log index u64::MAX is reserved for the exclusive range end"
                ));
            }
            if let Some(prev) = prev_index.filter(|prev| index != prev.saturating_add(1)) {
                return err_ext!(LabError::invalid(format!(
                    "non-contiguous append: entry index {} does not follow {}",
                    index, prev
                )));
            }
            prev_index = Some(index);
            batch.put_cf(Self::LOGS_CF, Self::log_key(index), entry.encode()?)?;
        }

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
        let stored_last = Self::stored_tail(last_log, last_purged);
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

        batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, last_log_id.encode()?)?;
        batch.commit()?;
        Ok(last_log_id)
    }

    /// Persist the truncate batch and fsync the WAL; the caller updates the
    /// mirror only when the truncate took effect. Returns `false` when the
    /// target lies beyond the stored tail, which openraft treats as a no-op.
    fn save_truncate(
        db: &DBEngine,
        last_log_id: Option<LogId>,
        last_log: Option<LogId>,
        last_purged: Option<LogId>,
    ) -> LabResult<bool> {
        if let Some(log_id) = &last_log_id {
            let Some(stored_tail) = Self::stored_tail(last_log, last_purged) else {
                return Ok(false);
            };
            if log_id.index > stored_tail.index {
                return Ok(false);
            }
            if let Some(purged) = last_purged.as_ref() {
                match log_id.index.cmp(&purged.index) {
                    Ordering::Less => {
                        return err_ext!(LabError::invalid(format!(
                            "truncate is below the purge marker: index {} < {}",
                            log_id.index, purged.index
                        )));
                    }
                    Ordering::Equal if purged != log_id => {
                        return err_ext!(LabError::invalid(format!(
                            "truncate at the purge marker index {} carries a different log id",
                            log_id.index
                        )));
                    }
                    _ => {}
                }
            }
        }

        let mut batch = WriteBatch::new(db);
        let start = match &last_log_id {
            Some(log_id) => Self::log_key(log_id.index.saturating_add(1)),
            None => match last_purged {
                Some(purged) => Self::log_key(purged.index.saturating_add(1)),
                None => Self::log_key(0),
            },
        };
        let end = Self::log_key(u64::MAX);

        batch.delete_range_cf(Self::LOGS_CF, start, end)?;
        match &last_log_id {
            Some(log_id) => batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, log_id.encode()?)?,
            None => batch.delete_cf(Self::META_CF, Self::LAST_LOG_KEY)?,
        }

        batch.commit_and_flush_wal(true)?;
        Ok(true)
    }

    /// Persist the purge batch and fsync the WAL, then update the in-memory state.
    ///
    /// Openraft observes a purge to `log_id` immediately, but entries above
    /// `ufs_applied` stay on disk because the UFS replayer still owes them.
    fn save_purge(db: &DBEngine, state: &ArcRwLock<State>, log_id: LogId) -> LabResult<()> {
        let spend = TimeSpent::new();
        let (committed, last_log, last_purged, physical_purged) = {
            let state = state.read();
            (
                state.committed,
                state.last_log,
                state.last_purged,
                state.physical_purged,
            )
        };
        let committed = committed.map_or(0, |id| id.index);

        let (snapshot_applied, ufs_applied) = Self::snapshot_watermarks(db)?;

        let advance = last_purged.is_none_or(|purged| log_id.index > purged.index);
        let beyond_tail =
            Self::stored_tail(last_log, last_purged).is_none_or(|tail| log_id.index > tail.index);
        if let Some(applied) = snapshot_applied {
            if advance && !beyond_tail && log_id.index > applied {
                return err_ext!(LabError::invalid(format!(
                    "purge target {} is beyond the durable snapshot at index {}",
                    log_id.index, applied
                )));
            }
        }

        let floor = last_purged.map_or(log_id.index, |purged| purged.index.max(log_id.index));
        let new_physical = physical_purged.max(floor.min(ufs_applied));
        if !advance && new_physical <= physical_purged {
            return Ok(());
        }

        let mut batch = WriteBatch::new(db);
        if new_physical > physical_purged {
            let start = if physical_purged == 0 {
                0
            } else {
                physical_purged.saturating_add(1)
            };
            batch.delete_range_cf(
                Self::LOGS_CF,
                Self::log_key(start),
                Self::log_key(new_physical.saturating_add(1)),
            )?;
        }
        batch.put_cf(
            Self::META_CF,
            Self::PHYSICAL_PURGED_KEY,
            Self::log_key(new_physical),
        )?;
        let tail_moves = last_log.is_none_or(|last| last.index < log_id.index);
        if advance {
            batch.put_cf(Self::META_CF, Self::LAST_PURGED_KEY, log_id.encode()?)?;
            if tail_moves {
                batch.put_cf(Self::META_CF, Self::LAST_LOG_KEY, log_id.encode()?)?;
            }
        }
        batch.commit_and_flush_wal(true)?;

        {
            let mut state = state.write();
            if advance {
                state.last_purged = Some(log_id);
                if tail_moves {
                    state.last_log = Some(log_id);
                }
            }
            state.physical_purged = new_physical;
        }

        if advance {
            info!(
                "journal purged: committed {}, entries {}..={} hidden, physically removed through {}, cost {} ms",
                committed,
                last_purged.map_or(0, |purged| purged.index),
                log_id.index,
                new_physical,
                spend.used_ms()
            );
        } else {
            info!(
                "journal purge reclaimed retained entries: committed {}, through {}, cost {} ms",
                committed,
                new_physical,
                spend.used_ms()
            );
        }
        Ok(())
    }
}

impl RaftLogReader<Config> for RocksLogStorage {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> IoResult<Vec<Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        let (mut start, end) = Self::range_to_key(range);
        let floor = self
            .state
            .read()
            .last_purged
            .map_or(0, |purged| purged.index.saturating_add(1));
        let floor_key = Self::log_key(floor);
        if start < floor_key {
            start = floor_key;
        }
        if start >= end {
            return Ok(vec![]);
        }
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

impl RaftLogStorage<Config> for RocksLogStorage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> IoResult<LogState<Config>> {
        let (last_log_id, last_purged_log_id) = self.log_bounds();

        Ok(LogState {
            last_purged_log_id,
            last_log_id: Self::stored_tail(last_log_id, last_purged_log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> IoResult<()> {
        let node_id = self.node_id;
        let term = vote.leader_id.term;
        let committed = vote.committed;
        let _ = (node_id, term, committed);
        crate::fault_point! {
            async,
            name: "openraft.storage.before_vote",
            description: "Before the vote is persisted to the log store",
            context: {
                "node" => node_id as i64,
                "term" => term as i64,
                "committed" => committed,
            },
            return_error: |fault| async move { Err(io::Error::other(fault.message)) },
        }

        let db = self.db.clone();
        let state = self.state.clone();
        let vote = *vote;

        spawn_blocking(move || -> LabResult<()> {
            Self::save_from(&db, Self::VOTE_KEY, &vote)?;
            state.write().vote = Some(vote);
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;

        crate::fault_point! {
            async,
            name: "openraft.storage.after_vote",
            description: "After the vote was persisted to the log store",
            context: {
                "node" => node_id as i64,
                "term" => term as i64,
                "committed" => committed,
            },
        }
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> IoResult<()> {
        let Some(committed) = committed else {
            return Ok(());
        };
        let node_id = self.node_id;
        let _ = node_id;
        crate::fault_point! {
            async,
            name: "openraft.storage.before_commit",
            description: "Before an advanced commit index is persisted in the log store",
            context: {
                "node" => node_id as i64,
                "commit" => committed.index as i64,
            },
            return_error: |fault| async move { Err(io::Error::other(fault.message)) },
        }

        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            Self::save_from(&db, Self::COMMITTED_KEY, &committed)?;
            state.write().committed = Some(committed);
            Ok(())
        })
        .await
        .map_err(io::Error::other)??;

        crate::fault_point! {
            async,
            name: "openraft.storage.after_commit",
            description: "After an advanced commit index was persisted in the log store",
            context: {
                "node" => node_id as i64,
                "commit" => committed.index as i64,
            },
        }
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

        let node_id = self.node_id;
        let count = entries.len() as i64;
        let _ = (node_id, count);
        crate::fault_point! {
            async,
            name: "openraft.storage.before_append",
            description: "Before raft log entries are persisted to the log store",
            context: {"node" => node_id as i64, "entries" => count},
        }

        let (last_log, last_purged) = self.log_bounds();
        let db = self.db.clone();
        let state = self.state.clone();
        let written = spawn_blocking(move || -> LabResult<()> {
            let new_last = Self::save_entries(&db, entries, last_purged, last_log)?;
            state.write().last_log = Some(new_last);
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
                crate::fault_point! {
                    async,
                    name: "openraft.storage.after_append",
                    description: "After raft log entries were persisted to the log store",
                    context: {"node" => node_id as i64, "entries" => count},
                }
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
        let (last_log, last_purged) = self.log_bounds();
        let truncate_at = last_log_id.map(|log_id| log_id.index);
        let node_id = self.node_id;
        let index = truncate_at.unwrap_or(0) as i64;
        let _ = (node_id, index);
        crate::fault_point! {
            async,
            name: "openraft.storage.before_truncate",
            description: "Before raft log entries after an index are truncated",
            context: {"node" => node_id as i64, "index" => index},
            return_error: |fault| async move { Err(io::Error::other(fault.message)) },
        }

        let db = self.db.clone();
        let state = self.state.clone();
        let truncated = spawn_blocking(move || -> LabResult<bool> {
            let applied = Self::save_truncate(&db, last_log_id, last_log, last_purged)?;
            if applied {
                state.write().last_log = last_log_id;
            }
            Ok(applied)
        })
        .await
        .map_err(io::Error::other)??;
        if truncated {
            info!("journal truncated after index {:?}", truncate_at);
        }

        crate::fault_point! {
            async,
            name: "openraft.storage.after_truncate",
            description: "After raft log entries after an index were truncated",
            context: {"node" => node_id as i64, "index" => index},
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> IoResult<()> {
        let node_id = self.node_id;
        let _ = node_id;
        crate::fault_point! {
            async,
            name: "openraft.snapshot.create.before_compact",
            description: "Before the log is compacted behind a snapshot",
            context: {"node" => node_id as i64, "snapshot_id" => log_id.index as i64},
            return_error: |fault| async move { Err(io::Error::other(fault.message)) },
        }

        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || Self::save_purge(&db, &state, log_id))
            .await
            .map_err(io::Error::other)??;

        crate::fault_point! {
            async,
            name: "openraft.snapshot.create.after_compact",
            description: "After the log was compacted behind a snapshot",
            context: {"node" => node_id as i64, "snapshot_id" => log_id.index as i64},
        }
        Ok(())
    }
}

impl RocksLogStorage {
    /// Discard logs, snapshot and watermarks when the stored snapshot source
    /// is gone. The vote is kept so recovery does not forget an earlier vote;
    /// raft rebuilds the state machine from a current snapshot on the leader.
    pub async fn reset_for_snapshot_recovery(&mut self) -> LabResult<()> {
        let db = self.db.clone();
        let state = self.state.clone();
        spawn_blocking(move || -> LabResult<()> {
            let mut batch = WriteBatch::new(&db);
            batch.delete_range_cf(Self::LOGS_CF, Self::log_key(0), Self::log_key(u64::MAX))?;
            for key in [
                Self::COMMITTED_KEY,
                Self::LAST_PURGED_KEY,
                Self::LAST_LOG_KEY,
                Self::SNAPSHOT_KEY,
                Self::PHYSICAL_PURGED_KEY,
            ] {
                batch.delete_cf(Self::META_CF, key)?;
            }
            batch.commit_and_flush_wal(true)?;

            let mut state = state.write();
            state.committed = None;
            state.last_purged = None;
            state.last_log = None;
            state.physical_purged = 0;
            Ok(())
        })
        .await
        .map_err(LabError::other)?
    }

    /// Synchronous variant of [`Self::entry_at_retained`] for callers on
    /// non-async threads (the master's operator skip handler).
    pub fn entry_at_retained_sync(&self, index: u64) -> LabResult<Option<Entry>> {
        let start = Self::log_key(index);
        let end = Self::log_key(index.saturating_add(1));
        let mut entries = Self::read_entries(&self.db, &start, &end)?;
        Ok(entries
            .pop()
            .filter(|entry| entry.log_id_parts().1 == index))
    }

    /// Read one entry straight from disk, including entries openraft has
    /// logically purged but purge retained for UFS replay.
    pub async fn entry_at_retained(&self, index: u64) -> LabResult<Option<Entry>> {
        let db = self.db.clone();
        spawn_blocking(move || {
            let start = Self::log_key(index);
            let end = Self::log_key(index.saturating_add(1));
            let mut entries = Self::read_entries(&db, &start, &end)?;
            Ok(entries
                .pop()
                .filter(|entry| entry.log_id_parts().1 == index))
        })
        .await
        .map_err(LabError::other)?
    }
}

impl LogStorage for RocksLogStorage {
    async fn save_snapshot(
        &mut self,
        snapshot: StoredSnapshot,
    ) -> LabResult<Option<StoredSnapshot>> {
        let node_id = self.node_id;
        let snapshot_id = snapshot.index();
        let _ = (node_id, snapshot_id);
        crate::fault_point! {
            async,
            name: "openraft.storage.before_save_snapshot",
            description: "Before a snapshot is persisted to the log store",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }

        let db = self.db.clone();
        let state = self.state.clone();
        let previous = spawn_blocking(move || Self::save_snapshot_to(&db, &state, &snapshot))
            .await
            .map_err(LabError::other)??;

        crate::fault_point! {
            async,
            name: "openraft.storage.after_save_snapshot",
            description: "After a snapshot was persisted to the log store",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
        }
        Ok(previous)
    }

    async fn read_snapshot(&self) -> LabResult<Option<StoredSnapshot>> {
        let db = self.db.clone();
        spawn_blocking(move || Self::read_snapshot_from(&db))
            .await
            .map_err(LabError::other)?
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::codec::SnapshotProto;
    use crate::log::LogStorage;
    use crate::types::LabNode;
    use crate::types::SnapshotData;
    use crate::types::SnapshotFileList;
    use curvine_runtime::common::FileUtils;
    use curvine_runtime::common::Utils;
    use openraft_core::entry::EntryPayload;
    use openraft_core::type_config::alias::LeaderIdOf;
    use openraft_core::type_config::alias::MembershipOf;
    use openraft_core::type_config::alias::SnapshotMetaOf;
    use openraft_core::type_config::alias::StoredMembershipOf;
    use openraft_core::type_config::TypeConfigExt;
    use openraft_core::vote::RaftLeaderId;

    fn open(name: &str, format: bool) -> RocksLogStorage {
        let dir = Utils::test_sub_dir(format!("openraft-log-{}-{}", name, Utils::rand_id()));
        RocksLogStorage::new(DBConf::new(dir.as_str()), format).unwrap()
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

    fn stored_snapshot(index: u64) -> StoredSnapshot {
        stored_snapshot_term(index, 1)
    }

    fn stored_snapshot_ufs(index: u64, ufs_index: u64) -> StoredSnapshot {
        let mut snapshot = stored_snapshot(index);
        snapshot.data.ufs_applied = if ufs_index == 0 {
            None
        } else {
            Some(log_id_term(ufs_index, 1))
        };
        snapshot
    }

    fn stored_snapshot_term(index: u64, term: u64) -> StoredSnapshot {
        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap();
        StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id_term(index, term)),
                last_membership: StoredMembershipOf::<Config>::new(
                    Some(log_id_term(index, term)),
                    membership,
                ),
            },
            data: SnapshotData {
                node_id: 1,
                files_data: SnapshotFileList {
                    dir: format!("ck-{index}"),
                    files: vec![],
                },
                ufs_applied: Some(log_id_term(index, term)),
                op_id: 0,
            },
        }
    }

    #[tokio::test]
    async fn append_then_read_round_trip() {
        let mut store = open("round-trip", true);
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
        let mut store = open("truncate", true);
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
    async fn purge_removes_entries_up_to_the_boundary() {
        let mut store = open("purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        assert!(store.try_get_log_entries(1..=10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn reset_for_snapshot_recovery_keeps_vote_and_discards_local_state() {
        let dir = Utils::test_sub_dir(format!("openraft-log-reset-snapshot-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
            store
                .append(blank_entries(1..=5), IOFlushed::noop())
                .await
                .unwrap();
            store.save_committed(Some(log_id(5))).await.unwrap();
            store.save_vote(&Vote::new(2, 1)).await.unwrap();
            store.save_snapshot(stored_snapshot(5)).await.unwrap();

            store.reset_for_snapshot_recovery().await.unwrap();

            let state = store.get_log_state().await.unwrap();
            assert_eq!(state.last_log_id, None);
            assert_eq!(state.last_purged_log_id, None);
            assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
            assert!(store.read_snapshot().await.unwrap().is_none());
            assert!(store.read_committed().await.unwrap().is_none());
            assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(2, 1)));
        }

        let mut reopened = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
        assert!(reopened.read_snapshot().await.unwrap().is_none());
        assert_eq!(reopened.read_vote().await.unwrap(), Some(Vote::new(2, 1)));

        reopened
            .append(blank_entries(1..=1), IOFlushed::noop())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn restart_reloads_state_from_db() {
        let dir = Utils::test_sub_dir(format!("openraft-log-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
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

        let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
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
        let mut store = open("overwrite", true);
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
        let mut store = open("append-after-purge", true);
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
        assert_eq!(indices(&entries), vec![11, 12]);
    }

    #[tokio::test]
    async fn append_below_purge_marker_errors() {
        let mut store = open("append-below-purge", true);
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
        assert!(entries.is_empty());
    }

    #[tokio::test]
    async fn empty_append_completes_callback_without_writing() {
        let mut store = open("empty-append", true);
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
    async fn snapshot_round_trip() {
        let mut store = open("snapshot-round-trip", true);
        assert!(store.read_snapshot().await.unwrap().is_none());

        let snapshot = stored_snapshot(5);
        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(store.read_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn saving_a_new_snapshot_replaces_the_previous_one() {
        let mut store = open("snapshot-replace", true);
        store.save_snapshot(stored_snapshot(3)).await.unwrap();
        store.save_snapshot(stored_snapshot(5)).await.unwrap();

        assert_eq!(
            store.read_snapshot().await.unwrap(),
            Some(stored_snapshot(5))
        );
    }

    #[tokio::test]
    async fn the_last_saved_snapshot_wins_regardless_of_index() {
        let mut store = open("snapshot-overwrite", true);
        store
            .save_snapshot(stored_snapshot_term(9, 1))
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_term(5, 2))
            .await
            .unwrap();

        assert_eq!(
            store.read_snapshot().await.unwrap(),
            Some(stored_snapshot_term(5, 2))
        );

        store
            .save_snapshot(stored_snapshot_term(9, 2))
            .await
            .unwrap();
        assert_eq!(
            store.read_snapshot().await.unwrap(),
            Some(stored_snapshot_term(9, 2))
        );
    }

    #[tokio::test]
    async fn saving_a_snapshot_keeps_the_previous_checkpoint_directory() {
        let mut store = open("snapshot-keep", true);
        let old_dir = Utils::test_sub_dir(format!("openraft-snapshot-old-{}", Utils::rand_id()));
        FileUtils::create_dir(&old_dir, true).unwrap();
        let mut old = stored_snapshot(3);
        old.data.files_data.dir = old_dir.clone();
        let previous = store.save_snapshot(old.clone()).await.unwrap();
        assert!(previous.is_none());

        let new_dir = format!("{}-new", old_dir);
        FileUtils::create_dir(&new_dir, true).unwrap();
        let mut next = stored_snapshot(5);
        next.data.files_data.dir = new_dir.clone();
        let previous = store.save_snapshot(next).await.unwrap();
        assert_eq!(previous, Some(old));

        assert!(FileUtils::exists(&old_dir));
        assert!(FileUtils::exists(&new_dir));
        FileUtils::delete_path(&old_dir, true).unwrap();
        FileUtils::delete_path(&new_dir, true).unwrap();
    }

    #[tokio::test]
    async fn snapshot_survives_reopen() {
        let dir = Utils::test_sub_dir(format!("openraft-log-snapshot-{}", Utils::rand_id()));
        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
            store.save_snapshot(stored_snapshot(7)).await.unwrap();
        }

        let store = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
        let loaded = store.read_snapshot().await.unwrap().unwrap();
        assert_eq!(loaded.meta.last_log_id.map(|l| l.index), Some(7));
    }

    #[tokio::test]
    async fn empty_snapshot_round_trips() {
        let mut store = open("snapshot-empty", true);
        let snapshot = StoredSnapshot::default();

        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(store.read_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn snapshot_without_meta_is_rejected() {
        use prost::Message;

        let store = open("snapshot-invalid", true);
        let proto = SnapshotProto {
            meta: None,
            data: None,
        };
        store
            .db
            .put_cf(
                RocksLogStorage::META_CF,
                RocksLogStorage::SNAPSHOT_KEY,
                proto.encode_to_vec(),
            )
            .unwrap();

        let err = store.read_snapshot().await.unwrap_err();
        assert!(
            err.to_string().contains("no meta"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn corrupt_snapshot_bytes_are_rejected() {
        let store = open("snapshot-corrupt", true);
        store
            .db
            .put_cf(
                RocksLogStorage::META_CF,
                RocksLogStorage::SNAPSHOT_KEY,
                b"\xff\xff\xff\xff",
            )
            .unwrap();

        assert!(store.read_snapshot().await.is_err());
    }

    #[tokio::test]
    async fn save_snapshot_accepts_the_same_snapshot_again() {
        let mut store = open("snapshot-save-idempotent", true);
        let snapshot = stored_snapshot(5);
        store.save_snapshot(snapshot.clone()).await.unwrap();
        store.save_snapshot(snapshot.clone()).await.unwrap();

        assert_eq!(store.read_snapshot().await.unwrap(), Some(snapshot));
    }

    #[tokio::test]
    async fn purge_beyond_the_durable_snapshot_errors() {
        let mut store = open("purge-beyond-snapshot", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.save_snapshot(stored_snapshot(4)).await.unwrap();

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

    #[tokio::test]
    async fn recovery_purge_past_tail_and_snapshot_succeeds() {
        let mut store = open("purge-recovery-past-snapshot", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();
        store.save_snapshot(stored_snapshot(4)).await.unwrap();

        store.purge(log_id(8)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(8));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(8));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
        assert!(store.entry_at_retained(4).await.unwrap().is_none());
        assert_eq!(
            store
                .entry_at_retained(5)
                .await
                .unwrap()
                .map(|e| e.log_id_parts().1),
            Some(5)
        );
        store
            .append(blank_entries(9..=9), IOFlushed::noop())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn snapshot_below_purge_marker_is_rejected() {
        let mut store = open("snapshot-below-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 10))
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        let err = store
            .save_snapshot(stored_snapshot_ufs(5, 5))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("below the purge marker"),
            "unexpected error: {err}"
        );
        assert_eq!(
            store.read_snapshot().await.unwrap().map(|s| s.index()),
            Some(10)
        );
    }

    #[tokio::test]
    async fn snapshot_below_physical_purge_floor_is_rejected() {
        let mut store = open("snapshot-below-physical-floor", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 10))
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        let err = store
            .save_snapshot(stored_snapshot_ufs(10, 6))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("UFS watermark 6 is below the physical purge floor 10"),
            "unexpected error: {err}"
        );
        assert_eq!(
            store.read_snapshot().await.unwrap().map(|s| s.index()),
            Some(10)
        );
    }

    #[tokio::test]
    async fn purge_retains_entries_above_the_ufs_watermark() {
        let mut store = open("purge-retain", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 6))
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());

        assert!(store.entry_at_retained(6).await.unwrap().is_none());
        for index in 7..=10 {
            let entry = store.entry_at_retained(index).await.unwrap();
            assert_eq!(entry.map(|e| e.log_id_parts().1), Some(index));
        }
        assert!(store.entry_at_retained(11).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn purge_from_zero_removes_the_initial_membership_entry() {
        let mut store = open("purge-zero-based", true);
        store
            .append(blank_entries(0..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 6))
            .await
            .unwrap();

        store.purge(log_id(10)).await.unwrap();

        assert!(store.entry_at_retained(0).await.unwrap().is_none());
        assert!(store.entry_at_retained(6).await.unwrap().is_none());
        for index in 7..=10 {
            assert_eq!(
                store
                    .entry_at_retained(index)
                    .await
                    .unwrap()
                    .map(|e| e.log_id_parts().1),
                Some(index)
            );
        }
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn later_purge_reclaims_replayed_retained_entries() {
        let mut store = open("purge-reclaim", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 6))
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store
            .append(blank_entries(11..=15), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(15, 12))
            .await
            .unwrap();
        store.purge(log_id(15)).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(15));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
        assert!(store.entry_at_retained(12).await.unwrap().is_none());
        for index in 13..=15 {
            let entry = store.entry_at_retained(index).await.unwrap();
            assert_eq!(entry.map(|e| e.log_id_parts().1), Some(index));
        }
    }

    #[tokio::test]
    async fn truncate_none_preserves_retained_entries() {
        let mut store = open("truncate-retained", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(10, 6))
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
        assert_eq!(
            store
                .entry_at_retained(9)
                .await
                .unwrap()
                .map(|e| e.log_id_parts().1),
            Some(9)
        );
    }

    #[tokio::test]
    async fn restart_preserves_retained_entries_and_physical_floor() {
        let dir = Utils::test_sub_dir(format!("openraft-log-retain-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=10), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store
                .save_snapshot(stored_snapshot_ufs(10, 6))
                .await
                .unwrap();
            store.purge(log_id(10)).await.unwrap();
        }

        let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
        assert!(store.entry_at_retained(6).await.unwrap().is_none());
        assert_eq!(
            store
                .entry_at_retained(9)
                .await
                .unwrap()
                .map(|e| e.log_id_parts().1),
            Some(9)
        );

        store
            .append(blank_entries(11..=15), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(15, 12))
            .await
            .unwrap();
        store.purge(log_id(15)).await.unwrap();

        assert!(store.entry_at_retained(7).await.unwrap().is_none());
        assert!(store.entry_at_retained(12).await.unwrap().is_none());
        assert_eq!(
            store
                .entry_at_retained(13)
                .await
                .unwrap()
                .map(|e| e.log_id_parts().1),
            Some(13)
        );
    }

    #[tokio::test]
    async fn purge_without_ufs_progress_persists_physical_floor() {
        let dir = Utils::test_sub_dir(format!("openraft-log-floor-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=10), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store
                .save_snapshot(stored_snapshot_ufs(10, 0))
                .await
                .unwrap();
            store.purge(log_id(10)).await.unwrap();
            assert!(store.entry_at_retained(5).await.unwrap().is_some());
        }

        let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
        store
            .append(blank_entries(11..=15), IOFlushed::noop())
            .await
            .unwrap();
        store
            .save_snapshot(stored_snapshot_ufs(15, 12))
            .await
            .unwrap();
        store.purge(log_id(15)).await.unwrap();

        assert!(store.entry_at_retained(5).await.unwrap().is_none());
        assert!(store.entry_at_retained(12).await.unwrap().is_none());
        assert_eq!(
            store
                .entry_at_retained(13)
                .await
                .unwrap()
                .map(|e| e.log_id_parts().1),
            Some(13)
        );
    }

    #[test]
    fn range_to_key_maps_every_bound() {
        use std::ops::Bound;

        let k = RocksLogStorage::log_key;

        assert_eq!(RocksLogStorage::range_to_key(..), (k(0), k(u64::MAX)));
        assert_eq!(RocksLogStorage::range_to_key(3..5), (k(3), k(5)));
        assert_eq!(RocksLogStorage::range_to_key(3..=5), (k(3), k(6)));
        assert_eq!(
            RocksLogStorage::range_to_key((Bound::Excluded(3u64), Bound::Unbounded)),
            (k(4), k(u64::MAX))
        );
    }

    #[tokio::test]
    async fn append_rejects_reserved_max_index() {
        let mut store = open("append-reserved-max", true);
        let max = u64::MAX;

        let err = store
            .append(vec![blank_entry(max)], IOFlushed::noop())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("reserved"));

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());

        store
            .append(vec![blank_entry(max - 1)], IOFlushed::noop())
            .await
            .unwrap();
        assert_eq!(
            indices(&store.try_get_log_entries(max - 1..).await.unwrap()),
            vec![max - 1]
        );
        let err = store
            .append(vec![blank_entry(max)], IOFlushed::noop())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            indices(&store.try_get_log_entries(..).await.unwrap()),
            vec![max - 1]
        );
    }

    #[tokio::test]
    async fn non_contiguous_append_errors() {
        let mut store = open("non-contiguous", true);
        let entries = vec![blank_entry(1), blank_entry(3)];

        assert!(store.append(entries, IOFlushed::noop()).await.is_err());
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, None);
    }

    #[tokio::test]
    async fn append_leaving_a_hole_errors() {
        let mut store = open("hole", true);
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
        let mut store = open("truncate-all", true);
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
    async fn truncate_beyond_tail_is_a_noop() {
        let mut store = open("truncate-beyond", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        store.truncate_after(Some(log_id(6))).await.unwrap();

        assert_eq!(
            indices(&store.try_get_log_entries(..).await.unwrap()),
            vec![1, 2, 3, 4, 5]
        );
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
    async fn truncate_empty_log_leaves_tail_unset() {
        let mut store = open("truncate-empty", true);

        store.truncate_after(Some(log_id(5))).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, None);
        assert_eq!(state.last_purged_log_id, None);
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn truncate_beyond_purged_floor_is_a_noop() {
        let mut store = open("truncate-after-purge-beyond", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();
        store.truncate_after(None).await.unwrap();

        store.truncate_after(Some(log_id(15))).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert!(store
            .append(blank_entries(15..=16), IOFlushed::noop())
            .await
            .is_err());
        store
            .append(blank_entries(11..=11), IOFlushed::noop())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn truncate_below_purge_marker_errors_without_mutation() {
        let mut store = open("truncate-below-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        let err = store
            .truncate_after(Some(log_id_term(5, 1)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("below the purge marker"));

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        for index in [5, 10] {
            assert_eq!(
                store
                    .entry_at_retained(index)
                    .await
                    .unwrap()
                    .map(|e| e.log_id_parts().1),
                Some(index)
            );
        }
    }

    #[tokio::test]
    async fn truncate_at_purge_marker_with_different_log_id_errors_without_mutation() {
        let mut store = open("truncate-purge-marker-mismatch", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        let err = store
            .truncate_after(Some(log_id_term(10, 2)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("different log id"));

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        let retained = store.entry_at_retained(10).await.unwrap().unwrap();
        assert_eq!(retained.log_id(), log_id_term(10, 1));
    }

    #[tokio::test]
    async fn append_suffix_ending_below_stored_tail_errors_without_mutation() {
        let mut store = open("append-short-suffix", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        let err = store
            .append(vec![entry_at(3, 2), entry_at(4, 2)], IOFlushed::noop())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("below the stored tail"));

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(5));
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(
            indices(&store.try_get_log_entries(..).await.unwrap()),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(
            store.try_get_log_entries(3..=3).await.unwrap()[0].log_id(),
            log_id_term(3, 1)
        );
    }

    #[tokio::test]
    async fn purge_is_idempotent_and_tracks_its_floor() {
        let mut store = open("purge-twice", true);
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
            Some(10)
        );

        store.purge(log_id(10)).await.unwrap();
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_purged_log_id
                .map(|l| l.index),
            Some(10)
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
            Some(12)
        );
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn purge_beyond_tail_advances_floor_and_tail() {
        let mut store = open("purge-beyond", true);
        store
            .append(blank_entries(1..=5), IOFlushed::noop())
            .await
            .unwrap();

        store.purge(log_id(8)).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(8));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(8));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn purge_after_installing_a_snapshot_beyond_the_local_tail() {
        let mut store = open("purge-installed-snapshot-beyond-tail", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.save_snapshot(stored_snapshot(20)).await.unwrap();

        store.purge(log_id(20)).await.unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(20));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(20));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn restart_restores_the_purge_floor() {
        let dir = Utils::test_sub_dir(format!("openraft-log-purge-restart-{}", Utils::rand_id()));

        {
            let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), true).unwrap();
            let (tx, rx) = Config::oneshot::<Result<(), io::Error>>();
            store
                .append(blank_entries(1..=10), IOFlushed::signal(tx))
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
            store.purge(log_id(10)).await.unwrap();
        }

        let mut store = RocksLogStorage::new(DBConf::new(dir.as_str()), false).unwrap();
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));

        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn truncate_none_keeps_the_purge_floor() {
        let mut store = open("truncate-none-after-purge", true);
        store
            .append(blank_entries(1..=10), IOFlushed::noop())
            .await
            .unwrap();
        store.purge(log_id(10)).await.unwrap();

        store.truncate_after(None).await.unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(10));
        // openraft convention: an empty log reports the floor as its tail.
        assert_eq!(state.last_log_id.map(|l| l.index), Some(10));
        assert!(store.try_get_log_entries(..).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn open_ended_reads() {
        let mut store = open("open-ended", true);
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
        let mut store = open("physical-gap", true);
        for index in [2, 4] {
            store
                .db
                .put_cf(
                    RocksLogStorage::LOGS_CF,
                    RocksLogStorage::log_key(index),
                    blank_entry(index).encode().unwrap(),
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
        let mut store = open("concurrent-append", true);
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
        let mut store = open("concurrent-churn", true);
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
        let mut store = open("err-ctx", true);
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
            err.to_string().contains("rocks_log_storage.rs"),
            "unexpected error: {err}"
        );
    }
}
