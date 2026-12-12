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

use crate::proto::raft::SnapshotData;
use crate::raft::storage::log_storage::VerifiedOwedRange;
use crate::raft::{RaftError, RaftResult, LOG_START_INDEX};
use crate::rocksdb::{DBConf, DBEngine, RocksUtils, WriteBatch};
use curvine_core_error::{err_box, err_ext, CommonResult, ErrorExt};
use log::{info, warn};
use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot, SnapshotMetadata};
use raft::{GetEntriesContext, RaftState};
use std::collections::HashMap;
use std::{cmp, mem};

pub struct RocksStorageCore {
    pub(crate) raft_state: RaftState,
    pub(crate) snapshot_metadata: SnapshotMetadata,
    db: DBEngine,
    first_index: Option<u64>,
    last_index: Option<u64>,
    recovery_state: Option<u64>,
    init_error: Option<String>,

    pub(crate) trigger_snap_unavailable: bool,
    pub(crate) trigger_log_unavailable: bool,
    pub(crate) get_entries_context: Option<GetEntriesContext>,
}

impl RocksStorageCore {
    pub const CF_ENTRIES: &'static str = "default";
    pub const CF_META: &'static str = "meta";
    // Save the current snapshot
    pub const SNAP_KEY: &'static [u8] = &[0x01u8];
    // Save index range。
    pub const INDEX_KEY: &'static [u8] = &[0x02u8];
    pub const STATE_KEY: &'static [u8] = &[0x03u8];
    pub const CONF_STATE_KEY: &'static [u8] = &[0x04u8];
    pub const RECOVERY_KEY: &'static [u8] = &[0x05u8];
    pub const OWED_KEY: &'static [u8] = &[0x06u8];
    // The verified owed range of a snapshot still being created; promoted to
    // OWED_KEY in the batch that registers the snapshot.
    pub const OWED_PENDING_KEY: &'static [u8] = &[0x07u8];

    pub fn new(conf: DBConf, format: bool) -> Self {
        let conf = conf
            .add_cf(Self::CF_ENTRIES)
            .add_cf(Self::CF_META)
            .set_disable_wal(false);

        let db = DBEngine::new(conf, format).unwrap();
        let mut core = Self {
            raft_state: Default::default(),
            snapshot_metadata: Default::default(),
            db,
            first_index: None,
            last_index: None,
            recovery_state: None,
            init_error: None,
            trigger_snap_unavailable: false,
            trigger_log_unavailable: false,
            get_entries_context: None,
        };

        if let Err(error) = core.load_persisted_state() {
            core.init_error = Some(error.to_string());
        }

        core
    }

    pub fn init_state(&mut self) -> RaftResult<RaftState> {
        if let Some(error) = &self.init_error {
            return err_box!(
                "invalid local raft storage: {}. Restore a consistent master meta+journal pair from a healthy voter; do not restart this voter from an empty, partial, or corrupted local directory.",
                error
            );
        }
        self.validate_hard_state_commit(self.raft_state.hard_state.commit)?;
        Ok(self.raft_state.clone())
    }

    fn load_persisted_state(&mut self) -> RaftResult<()> {
        if let Some((first, last)) = self
            .get_index_range()
            .map_err(|error| error.ctx("failed to decode raft index range"))?
        {
            self.first_index = Some(first);
            self.last_index = Some(last);
            // A journal written before `append` retired overwritten suffixes
            // can keep physical entries above the persisted tail: after a
            // term-2 overwrite of 5..=7 in a term-1 log 1..=10, rows 8..=10
            // survive behind a persisted range of 1-7. Snapshot installation
            // raises the tail to the snapshot index, and the fallback
            // owed-range probe would then accept the mixed history as one
            // continuous log. The stale suffix is attributable only until
            // this reopen, so drop it before anything can raise the
            // boundary.
            self.retire_entries_above(last).map_err(|error| {
                error.ctx("failed to retire journal entries above the persisted tail")
            })?;
        }

        if let Some(data) = self
            .db
            .get_cf(Self::CF_META, Self::STATE_KEY)
            .map_err(|error| RaftError::from(error).ctx("failed to read raft hard state"))?
        {
            self.raft_state.hard_state = HardState::decode(data.as_ref())
                .map_err(|error| RaftError::from(error).ctx("failed to decode raft hard state"))?;
        }

        if let Some(data) = self
            .db
            .get_cf(Self::CF_META, Self::SNAP_KEY)
            .map_err(|error| RaftError::from(error).ctx("failed to read raft snapshot"))?
        {
            let snapshot = Snapshot::decode(data.as_ref())
                .map_err(|error| RaftError::from(error).ctx("failed to decode raft snapshot"))?;
            self.snapshot_metadata = snapshot.get_metadata().clone();
            self.raft_state.conf_state = snapshot.get_metadata().get_conf_state().clone();
        }

        if let Some(data) = self
            .db
            .get_cf(Self::CF_META, Self::CONF_STATE_KEY)
            .map_err(|error| RaftError::from(error).ctx("failed to read raft conf state"))?
        {
            self.raft_state.conf_state = ConfState::decode(data.as_ref())
                .map_err(|error| RaftError::from(error).ctx("failed to decode raft conf state"))?;
        }

        if let Some(data) = self
            .db
            .get_cf(Self::CF_META, Self::RECOVERY_KEY)
            .map_err(|error| RaftError::from(error).ctx("failed to read raft recovery state"))?
        {
            if data.len() == 8 {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&data[..8]);
                self.recovery_state = Some(u64::from_be_bytes(bytes));
            } else {
                return err_box!(
                    "corrupt recovery state in storage: expected 8 bytes, got {}",
                    data.len()
                );
            }
        }

        Ok(())
    }

    /// Durably remove physical entries above the persisted tail. Only
    /// journals written before `append` retired overwritten suffixes can
    /// hold such rows; the requested log never does, so they are stale by
    /// construction and must not become probeable again when snapshot
    /// installation raises `last_index`. Removal is one range tombstone
    /// behind a single seek: the stale bytes are never read into recovery,
    /// and an interrupted cleanup cannot leave a probeable hole because the
    /// tombstone is one atomic write.
    fn retire_entries_above(&mut self, last: u64) -> RaftResult<()> {
        let low = last.saturating_add(1);
        // Skip the tombstone when the reopen has nothing to retire.
        let leftover = {
            let mut iter = self.db.range_scan(
                Self::CF_ENTRIES,
                RocksUtils::u64_to_bytes(low),
                RocksUtils::u64_to_bytes(u64::MAX),
            )?;
            iter.next().transpose()?
        };
        if leftover.is_none() {
            return Ok(());
        }
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.delete_entries_above(low)?;
        batch.commit()?;
        Ok(())
    }

    // Get the entry of the specified index
    pub fn get(&self, index: u64) -> RaftResult<Option<Entry>> {
        let value = self
            .db
            .get_cf(Self::CF_ENTRIES, RocksUtils::u64_to_bytes(index))?;

        match value {
            None => Ok(None),
            Some(v) => {
                let entry = Entry::decode(&v[..])?;
                Ok(Some(entry))
            }
        }
    }

    pub fn get_check(&self, index: u64) -> RaftResult<Entry> {
        match self.get(index)? {
            None => err_box!("entry {} not exists", index),
            Some(v) => Ok(v),
        }
    }

    pub fn has_entry_at(&self, index: u64) -> bool {
        index >= self.first_index() && index <= self.last_index()
    }

    pub fn set_hard_state(&mut self, hs: HardState) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.set_state(&hs)?;
        batch.commit()?;

        self.raft_state.hard_state = hs;
        Ok(())
    }

    pub fn set_hard_state_commit(&mut self, commit: u64) -> RaftResult<HardState> {
        let mut hard_state = self.raft_state.hard_state.clone();
        hard_state.set_commit(commit);

        let mut batch = StoreWriteBatch::new(&self.db);
        batch.set_state(&hard_state)?;
        batch.commit()?;

        self.raft_state.hard_state = hard_state.clone();
        Ok(hard_state)
    }

    fn validate_hard_state_commit(&self, commit: u64) -> RaftResult<()> {
        let snapshot_index = self.snapshot_metadata.index;
        let first_index = self.first_index();
        let lower_bound = first_index.saturating_sub(1);
        let last_index = self.last_index();
        if commit < lower_bound || commit > last_index {
            return err_box!(
                "invalid local raft storage: hard_state.commit={} is outside durable range [{}, {}], first_index={}, snapshot_index={}. Restore a consistent master meta+journal pair from a healthy voter; do not restart this voter from an empty or partial local directory.",
                commit,
                lower_bound,
                last_index,
                first_index,
                snapshot_index
            );
        }
        Ok(())
    }

    pub fn hard_state(&self) -> &HardState {
        &self.raft_state.hard_state
    }

    pub fn mut_hard_state(&mut self) -> &mut HardState {
        &mut self.raft_state.hard_state
    }

    pub fn set_conf_state(&mut self, cs: ConfState) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.set_conf_state(&cs)?;
        batch.commit()?;

        self.raft_state.conf_state = cs;
        Ok(())
    }

    pub fn recovery_state(&self) -> Option<u64> {
        self.recovery_state
    }

    pub fn set_recovery_state(&mut self, state: Option<u64>) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.set_recovery_state(state)?;
        batch.commit()?;

        self.recovery_state = state;
        Ok(())
    }

    pub fn first_index(&self) -> u64 {
        match self.first_index {
            Some(index) => index,
            None => self.snapshot_metadata.index + 1,
        }
    }

    pub fn last_index(&self) -> u64 {
        match self.last_index {
            Some(index) => index,
            None => self.snapshot_metadata.index,
        }
    }

    pub fn apply_snapshot(&mut self, snapshot: Snapshot) -> RaftResult<()> {
        let meta = snapshot.get_metadata();
        let index = meta.index;

        // A snapshot at first_index - 1 is contiguous with the retained log and
        // is the normal state after compacting through the snapshot index. Only
        // reject snapshots that leave a gap before the first retained entry.
        let first_index = self.first_index();
        if index > LOG_START_INDEX && first_index > index.saturating_add(1) {
            warn!(
                "snapshot out of date: snapshot_index={}, first_index={}, skip apply",
                index, first_index
            );
            return err_ext!(RaftError::raft(raft::Error::Store(
                raft::StorageError::SnapshotOutOfDate
            )));
        }

        let mut hard_state = self.raft_state.hard_state.clone();
        // A snapshot from a newer term invalidates any vote cast in the old
        // term. Keeping the stale vote could let this node appear to have voted
        // twice in the higher term after a crash-restart, breaking election
        // safety.
        if meta.term > hard_state.term {
            hard_state.vote = 0;
        }
        hard_state.term = cmp::max(hard_state.term, meta.term);
        hard_state.commit = cmp::max(hard_state.commit, index);

        let mut batch = StoreWriteBatch::new(&self.db);
        let mut new_range = None;

        // Non-initialized snapshots need to be saved.
        if index > LOG_START_INDEX {
            let next_index = index.saturating_add(1);
            let old_last = self.last_index();
            let new_last = cmp::max(old_last, index);
            // The entries this snapshot covers stay on disk: UFS replay can
            // still owe the range above `ufs_applied`, and this is the only copy
            // of it.
            batch.append_index_range(next_index, new_last)?;
            batch.append_snapshot(&snapshot)?;
            batch.set_state(&hard_state)?;
            new_range = Some((next_index, new_last));
        }
        batch.set_conf_state(meta.get_conf_state())?;
        batch.commit()?;

        if let Some((first_index, last_index)) = new_range {
            self.first_index = Some(first_index);
            self.last_index = Some(last_index);
        }
        self.snapshot_metadata = meta.clone();
        self.raft_state.hard_state = hard_state;
        self.raft_state.conf_state = meta.get_conf_state().clone();

        Ok(())
    }

    pub fn create_snapshot(&self, data: SnapshotData) -> RaftResult<Snapshot> {
        self.create_snapshot_inner(data, None, true)
    }

    /// [`Self::create_snapshot`] with an already validated owed-range record.
    /// The record goes into the registration batch itself: an adoption
    /// registering the first snapshot must not stage its record in the shared
    /// pending slot, where it would replace - and then consume - a concurrent
    /// creation's stage, leaving that creation's snapshot registered without
    /// its evidence.
    ///
    /// `promote_pending` is true only for creations. A creation stages its
    /// record before registering and promotes it here; an adoption publishes
    /// the record it validated through `verified` and must leave the shared
    /// staging slot to whichever creation owns it.
    fn create_snapshot_inner(
        &self,
        data: SnapshotData,
        verified: Option<VerifiedOwedRange>,
        promote_pending: bool,
    ) -> RaftResult<Snapshot> {
        let request_index = data.fsm_state.applied.index;

        let mut snapshot = Snapshot::default();
        snapshot.set_data(data.encode_to_vec());
        let meta = snapshot.mut_metadata();

        if request_index > self.raft_state.hard_state.commit {
            return err_box!(
                "snapshot temporarily unavailable: request_index {}, hard_state {:?}",
                request_index,
                self.raft_state.hard_state
            );
        }

        meta.index = request_index;
        meta.term = match meta.index.cmp(&self.snapshot_metadata.index) {
            cmp::Ordering::Equal => self.snapshot_metadata.term,
            cmp::Ordering::Greater => {
                let entry = self.get_check(meta.index)?;
                entry.term
            }
            cmp::Ordering::Less => {
                return err_box!(
                    "commit {} < snapshot_metadata.index {}",
                    meta.index,
                    self.snapshot_metadata.index
                );
            }
        };

        meta.set_conf_state(self.raft_state.conf_state.clone());

        // The snapshot this batch registers carries the staged record only
        // now: promoting it earlier would let a creation that never reaches
        // registration replace the record of the snapshot still on disk, and
        // a restart from that snapshot would reject its own owed range. The
        // staged record is promoted only when it belongs to this very snapshot
        // - same applied index and term - so a leftover from a creation that
        // crashed before registering cannot misdescribe another snapshot.
        let pending = if promote_pending {
            self.pending_verified_owed_range()?
                .filter(|r| r.snapshot_index == meta.index && r.snapshot_term == meta.term)
        } else {
            None
        };

        let mut batch = StoreWriteBatch::new(&self.db);
        batch.append_index_range(self.first_index(), self.last_index())?;
        batch.append_snapshot(&snapshot)?;
        if let Some(record) = pending {
            // A creation whose payload write failed stages what its own rows
            // verified; when the published record already covers more of the
            // same snapshot identity, publishing the staged prefix would
            // shrink the evidence a later payload loss depends on. Consume the
            // stage without replacing the wider record instead.
            match self.merged_owed_record(record)? {
                Some(record) => batch.promote_staged_owed_range(record)?,
                None => batch.discard_staged_owed_range()?,
            }
        }
        // The caller's record names the payload this batch registers; the
        // covered end may be a strict prefix (a partial payload), so only the
        // identity is checked.
        if let Some(record) = verified {
            if record.snapshot_index == request_index
                && record.snapshot_term == data.fsm_state.applied.term
            {
                if let Some(record) = self.merged_owed_record(record)? {
                    batch.append_verified_owed_range(record)?;
                }
            }
        }
        batch.commit()?;

        Ok(snapshot)
    }

    /// Install `data` as the registered snapshot. A newer payload re-anchors
    /// the raft metadata exactly like [`Self::create_snapshot`] does, because
    /// compaction advances with each registration: keeping the first
    /// registration's index would eventually leave the snapshot behind
    /// `first_index` and make it uninstallable. When nothing is registered yet,
    /// the snapshot is created exactly like a reported one.
    ///
    /// `verified` is the range the caller validated for `data` (an adopted
    /// payload verifies its own coverage); it is recorded in the same batch
    /// that registers the snapshot, and only when it names the registered
    /// snapshot's applied identity. The covered end may lie below that
    /// identity: a partial payload verifies a strict prefix, and the record
    /// must still publish so a later install of the same snapshot can keep
    /// the rows this adoption just persisted. A registration of the same
    /// snapshot identity never shrinks a published coverage: overlapping
    /// adoptions of one checkpoint can carry different payload prefixes, and
    /// the wider evidence must win regardless of which copy registers last.
    pub fn replace_snapshot_data_with_verified(
        &mut self,
        data: SnapshotData,
        verified: Option<VerifiedOwedRange>,
    ) -> RaftResult<Option<SnapshotData>> {
        let kv = self.db.get_cf(Self::CF_META, Self::SNAP_KEY)?;
        let Some(v) = kv else {
            // Nothing is registered yet: register `data` with its record in
            // the same batch. The adoption never touches the shared pending
            // slot - a concurrent creation stages its own record there, and
            // consuming it would leave that creation's snapshot registered
            // without the evidence a later payload loss depends on.
            self.create_snapshot_inner(data, verified, false)?;
            return Ok(Some(SnapshotData::default()));
        };

        let mut snapshot = Snapshot::decode(&v[..])?;
        let registered_index = snapshot.get_metadata().index;
        let new_index = data.fsm_state.applied.index;
        if new_index < registered_index {
            return Ok(None);
        }
        // Equal indexes do not identify a checkpoint: two histories can reach
        // the same index at different terms. Only the registered term may be
        // replaced, otherwise the registration would keep the old raft
        // metadata while publishing another history's checkpoint data.
        if new_index == registered_index
            && data.fsm_state.applied.term != snapshot.get_metadata().term
        {
            return Ok(None);
        }

        let previous = SnapshotData::decode(snapshot.data.as_ref()).ok();
        if new_index > registered_index {
            if new_index > self.raft_state.hard_state.commit {
                return err_box!(
                    "snapshot temporarily unavailable: request_index {}, hard_state {:?}",
                    new_index,
                    self.raft_state.hard_state
                );
            }

            let term = self.get_check(new_index)?.term;
            let meta = snapshot.mut_metadata();
            meta.index = new_index;
            meta.term = term;
            meta.set_conf_state(self.raft_state.conf_state.clone());
        }

        let applied_index = data.fsm_state.applied.index;
        let applied_term = data.fsm_state.applied.term;
        snapshot.data = data.encode_to_vec();
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.append_index_range(self.first_index(), self.last_index())?;
        batch.append_snapshot(&snapshot)?;
        // The range is recorded only when it names the snapshot this batch
        // registers: a record whose identity described any other index or term
        // would let a later restore attribute rows this snapshot's history
        // never verified. The covered end itself may be a strict prefix (a
        // partial payload), so it is not part of this check. Overlapping
        // adoptions of the same checkpoint can publish different prefixes;
        // the narrower payload must not overwrite the wider evidence.
        if let Some(record) = verified {
            if record.snapshot_index == applied_index && record.snapshot_term == applied_term {
                if let Some(record) = self.merged_owed_record(record)? {
                    batch.append_verified_owed_range(record)?;
                }
            }
        }
        batch.commit()?;
        Ok(Some(previous.unwrap_or_default()))
    }

    /// [`Self::replace_snapshot_data_with_verified`] without a verified range:
    /// the original one-argument registration API for callers that carry no
    /// record.
    pub fn replace_snapshot_data(
        &mut self,
        data: SnapshotData,
    ) -> RaftResult<Option<SnapshotData>> {
        self.replace_snapshot_data_with_verified(data, None)
    }

    /// The record to publish in place of `record`, or `None` when the
    /// published coverage already contains what it verified. A record for
    /// another snapshot identity replaces the published one as before. The
    /// same checkpoint can be registered at different UFS watermarks - a
    /// leader recreating an unchanged applied state advances only
    /// `ufs_applied` - and its rows are one history: a copy whose coverage is
    /// contiguous with the published range publishes the coverage of both,
    /// because a registration that names a watermark must not discard rows an
    /// earlier copy verified. Ranges are `(from, covered_to]`, so an index
    /// between the two ends stays unverified and forbids the merge; a copy
    /// whose disjoint range cannot join the published one replaces it
    /// instead, because the record must describe the copy installations now
    /// serve. An empty range - a no-debt registration verifies no rows -
    /// publishes nothing and replaces nothing, whatever its bounds.
    fn merged_owed_record(
        &self,
        record: VerifiedOwedRange,
    ) -> RaftResult<Option<VerifiedOwedRange>> {
        let Some(current) = self.verified_owed_range()? else {
            return Ok(Some(record));
        };
        if current.snapshot_index != record.snapshot_index
            || current.snapshot_term != record.snapshot_term
        {
            return Ok(Some(record));
        }
        // An empty incoming range verified no rows: it must not displace a
        // copy's verified coverage just because the two ranges cannot join.
        if record.covered_to <= record.from {
            return Ok(None);
        }
        // An empty published range holds no rows: it must not displace a
        // copy's verified coverage just because the two ranges cannot join.
        if current.covered_to <= current.from {
            return Ok(Some(record));
        }
        // Both lower bounds are exclusive: the ranges touch only when neither
        // one leaves a gap at the other's covered end.
        let touches = record.from <= current.covered_to && current.from <= record.covered_to;
        if !touches {
            // A disjoint range cannot join the published one, and the
            // registration replaces the copy the record described: the
            // incoming range is the one applicable at the watermark now
            // registered, so it replaces the published record. Keeping the
            // published range instead would strand the rows this copy
            // verified below it - losing the payload would then delete them
            // and stall replay below its own start.
            return Ok(Some(record));
        }
        let merged = VerifiedOwedRange {
            from: current.from.min(record.from),
            covered_to: current.covered_to.max(record.covered_to),
            ..record
        };
        let widens = merged.from < current.from || merged.covered_to > current.covered_to;
        Ok(widens.then_some(merged))
    }

    // Get the latest snapshot.
    pub fn last_snapshot(&self) -> RaftResult<Snapshot> {
        let kv = self.db.get_cf(Self::CF_META, Self::SNAP_KEY)?;
        match kv {
            None => {
                let err = raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable);
                Err(RaftError::raft(err))
            }

            Some(v) => {
                let mut snapshot = Snapshot::decode(&v[..])?;

                // Solve the problem that the newly added node is not in conf_state, resulting in the snapshot not being referenced correctly.
                if let Some(old_meta) = &snapshot.metadata {
                    let meta = SnapshotMetadata {
                        conf_state: Some(self.raft_state.conf_state.clone()),
                        index: old_meta.index,
                        term: old_meta.term,
                    };
                    snapshot.metadata = Some(meta);
                }

                Ok(snapshot)
            }
        }
    }

    pub fn compact(&mut self, compact_index: u64) -> RaftResult<()> {
        let first_index = self.first_index();
        let start = self.first_stored_entry()?.unwrap_or(first_index);

        if compact_index <= start {
            // Don't need to treat this case as an error.
            return Ok(());
        }

        let last_index = self.last_index();
        if compact_index > last_index {
            return err_box!(
                "compact index {} exceeds last index {}, cannot compact past last log entry",
                compact_index,
                last_index
            );
        }

        let new_floor = first_index.max(compact_index);

        // The verified record must never outlive the rows it claims: retire
        // the coverage of every row this compaction deletes in the same
        // batch, so a later probe cannot trust an evicted row.
        let shrunk = self.verified_owed_range()?.and_then(|record| {
            (record.from + 1 < compact_index).then(|| VerifiedOwedRange {
                from: (compact_index - 1).min(record.covered_to),
                ..record
            })
        });

        let mut batch = StoreWriteBatch::new(&self.db);
        // delete_entry(start, end) deletes [start, end); remove all index < compact_index
        batch.delete_entry(start, compact_index)?;
        if let Some(record) = shrunk {
            batch.append_verified_owed_range(record)?;
        }
        if new_floor > first_index {
            batch.append_index_range(new_floor, last_index)?;
        }
        batch.commit()?;

        if new_floor > first_index {
            let _ = self.first_index.replace(new_floor);
        }

        info!(
            "journal compacted: entries {} -> {}, first_index {} -> {}, last_index {}",
            start, compact_index, first_index, new_floor, last_index
        );

        Ok(())
    }

    pub fn set_entries(&mut self, entries: &[Entry]) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        // Delete historical data.
        batch.delete_entry(self.first_index(), self.last_index())?;
        // Append new data.
        batch.append_entry(entries)?;
        batch.commit()?;

        let _ = mem::replace(&mut self.first_index, entries.first().map(|x| x.index));
        let _ = mem::replace(&mut self.last_index, entries.last().map(|x| x.index));

        Ok(())
    }

    pub fn append(&mut self, entries: &[Entry]) -> RaftResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if self.first_index() > entries[0].index {
            panic!(
                "overwrite compacted raft logs, compacted: {}, append: {}",
                self.first_index() - 1,
                entries[0].index,
            );
        }
        if self.last_index() + 1 < entries[0].index {
            panic!(
                "raft logs should be continuous, last index: {}, new appended: {}",
                self.last_index(),
                entries[0].index,
            );
        }

        let mut batch = StoreWriteBatch::new(&self.db);
        // Appending over a suffix of the retained log retires the entries the
        // new range does not cover. Raft never serves them again, but
        // `scan_entries` would, and a snapshot probe must never accept such a
        // mixed history as one continuous committed log.
        if let Some(last) = entries.last() {
            batch.delete_entry(last.index + 1, self.last_index() + 1)?;
        }
        batch.append_entry(entries)?;

        if self.first_index.is_none() {
            let _ = mem::replace(&mut self.first_index, entries.first().map(|x| x.index));
        }
        let _ = mem::replace(&mut self.last_index, entries.last().map(|x| x.index));

        batch.append_index_range(self.first_index(), self.last_index())?;
        batch.commit()?;

        Ok(())
    }

    pub fn trigger_snap_unavailable(&mut self) {
        self.trigger_snap_unavailable = true;
    }

    pub fn trigger_log_unavailable(&mut self, v: bool) {
        self.trigger_log_unavailable = v;
    }

    pub fn take_get_entries_context(&mut self) -> Option<GetEntriesContext> {
        self.get_entries_context.take()
    }

    /// Entries in `[low, high)`, stopping once their encoded size passes
    /// `max_size` (at least one entry is returned). Raft asks for everything up
    /// to the log tail and trims afterwards; reading only what fits keeps an
    /// append to a far-behind follower from loading the whole retained log.
    pub fn get_entries(
        &self,
        low: u64,
        high: u64,
        max_size: Option<u64>,
    ) -> RaftResult<Vec<Entry>> {
        if low < self.first_index() {
            return err_ext!(RaftError::raft(raft::Error::Store(
                raft::StorageError::Compacted
            )));
        }

        if high > self.last_index() + 1 {
            panic!(
                "index out of bound (last: {}, high: {})",
                self.last_index() + 1,
                high
            );
        }

        let iter = self.db.range_scan(
            Self::CF_ENTRIES,
            RocksUtils::u64_to_bytes(low),
            RocksUtils::u64_to_bytes(high),
        )?;
        let mut vec = Vec::new();
        let mut size = 0u64;
        for item in iter {
            let kv = item?;
            // The stored value is the encoded entry, so its length is the size
            // `raft::util::limit_size` counts.
            let len = kv.1.len() as u64;
            if let Some(max) = max_size {
                if !vec.is_empty() && size.saturating_add(len) > max {
                    break;
                }
            }
            size = size.saturating_add(len);
            vec.push(Entry::decode(&kv.1[..])?);
        }
        Ok(vec)
    }

    /// Write entries that a snapshot covers but that are below `first_index`.
    /// The index range (`first_index`/`last_index`) is intentionally not
    /// touched: raft must not serve these entries, only `scan_entries` may see
    /// them so the UFS replayer can finish the range a remote snapshot owed.
    pub fn put_covered_entries(&mut self, entries: &[Entry]) -> RaftResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.append_entry(entries)?;
        batch.commit()?;
        Ok(())
    }

    /// Drop covered entries that must not stay probeable: a range the
    /// installing snapshot could not verify, or entries its UFS watermark has
    /// exhausted. `[low, high)` must lie entirely below `first_index`: the API
    /// only exists to retract what `put_covered_entries` wrote or what a
    /// previous history left behind, never the requested log.
    pub fn delete_covered_entries(&mut self, low: u64, high: u64) -> RaftResult<()> {
        if low >= high {
            return Ok(());
        }
        let first_index = self.first_index();
        if high > first_index {
            return err_box!(
                "covered entry range [{}, {}) reaches the retained log starting at {}",
                low,
                high,
                first_index
            );
        }
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.delete_entry(low, high)?;
        batch.commit()?;
        Ok(())
    }

    /// The covered range the current snapshot's evidence verified, as recorded
    /// by snapshot creation or an install/adoption with a payload.
    pub fn verified_owed_range(&self) -> RaftResult<Option<VerifiedOwedRange>> {
        self.read_owed_range(Self::OWED_KEY, "verified owed range")
    }

    /// The covered range a snapshot still being created verified. It is
    /// promoted to [`Self::verified_owed_range`] only when the snapshot is
    /// registered, so a creation that never publishes cannot leave its record
    /// behind for the registered snapshot's restore to judge by.
    pub fn pending_verified_owed_range(&self) -> RaftResult<Option<VerifiedOwedRange>> {
        self.read_owed_range(Self::OWED_PENDING_KEY, "pending verified owed range")
    }

    pub fn set_verified_owed_range(&mut self, range: VerifiedOwedRange) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.append_verified_owed_range(range)?;
        batch.commit()?;
        Ok(())
    }

    pub fn stage_verified_owed_range(&mut self, range: VerifiedOwedRange) -> RaftResult<()> {
        let mut batch = StoreWriteBatch::new(&self.db);
        batch.append_staged_owed_range(range)?;
        batch.commit()?;
        Ok(())
    }

    fn read_owed_range(
        &self,
        key: &'static [u8],
        what: &str,
    ) -> RaftResult<Option<VerifiedOwedRange>> {
        let Some(data) = self
            .db
            .get_cf(Self::CF_META, key)
            .map_err(|error| RaftError::from(error).ctx("failed to read verified owed range"))?
        else {
            return Ok(None);
        };
        if data.len() != 32 {
            return err_box!(
                "corrupt {} in storage: expected 32 bytes, got {}",
                what,
                data.len()
            );
        }
        Ok(Some(VerifiedOwedRange {
            from: RocksUtils::u64_from_bytes(&data[0..8])?,
            covered_to: RocksUtils::u64_from_bytes(&data[8..16])?,
            snapshot_index: RocksUtils::u64_from_bytes(&data[16..24])?,
            snapshot_term: RocksUtils::u64_from_bytes(&data[24..32])?,
        }))
    }

    pub fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>> {
        let iter = self.db.range_scan(
            Self::CF_ENTRIES,
            RocksUtils::u64_to_bytes(low),
            RocksUtils::u64_to_bytes(high),
        )?;

        let mut vec = Vec::with_capacity((high - low) as usize);
        for item in iter {
            let kv = item?;
            let entry: Entry = Entry::decode(&kv.1[..])?;
            vec.push(entry);
        }

        Ok(vec)
    }

    // RocksDB metrics of the journal DB, keyed as in `DBEngine::get_rocksdb_metrics`.
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.db.get_rocksdb_metrics()
    }

    /// Lowest journal index still physically stored in the entries column family.
    fn first_stored_entry(&self) -> RaftResult<Option<u64>> {
        let mut iter = self.db.range_scan(
            Self::CF_ENTRIES,
            RocksUtils::u64_to_bytes(0),
            RocksUtils::u64_to_bytes(u64::MAX),
        )?;
        match iter.next().transpose()? {
            Some((key, _)) => Ok(Some(RocksUtils::u64_from_bytes(key.as_ref())?)),
            None => Ok(None),
        }
    }

    fn get_index_range(&self) -> RaftResult<Option<(u64, u64)>> {
        if let Some(value) = self.db.get_cf(Self::CF_META, Self::INDEX_KEY)? {
            let range = RocksUtils::u64_u64_from_bytes(&value)?;
            Ok(Some(range))
        } else {
            Ok(None)
        }
    }
}

struct StoreWriteBatch<'a>(WriteBatch<'a>);

impl<'a> StoreWriteBatch<'a> {
    fn new(db: &'a DBEngine) -> Self {
        Self(WriteBatch::new(db))
    }

    fn delete_entry(&mut self, start: u64, end: u64) -> CommonResult<()> {
        if start >= end {
            return Ok(());
        }
        self.0.delete_range_cf(
            RocksStorageCore::CF_ENTRIES,
            RocksUtils::u64_to_bytes(start),
            RocksUtils::u64_to_bytes(end),
        )
    }

    fn delete_entries_above(&mut self, start: u64) -> CommonResult<()> {
        // Entry keys are 8-byte big-endian, so a 9-byte all-ones bound sorts
        // after every stored key.
        self.0.delete_range_cf(
            RocksStorageCore::CF_ENTRIES,
            RocksUtils::u64_to_bytes(start).to_vec(),
            vec![0xFF; 9],
        )
    }

    fn append_entry(&mut self, entries: &[Entry]) -> CommonResult<()> {
        for entry in entries {
            let key = RocksUtils::u64_to_bytes(entry.index);
            let value = entry.encode_to_vec();

            self.0.put_cf(RocksStorageCore::CF_ENTRIES, key, value)?;
        }
        Ok(())
    }

    fn append_index_range(&mut self, start: u64, end: u64) -> CommonResult<()> {
        let bytes = RocksUtils::u64_u64_to_bytes(start, end);
        self.0.put_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::INDEX_KEY,
            bytes,
        )?;
        Ok(())
    }

    fn append_verified_owed_range(&mut self, range: VerifiedOwedRange) -> CommonResult<()> {
        self.put_owed_range(RocksStorageCore::OWED_KEY, range)
    }

    fn append_staged_owed_range(&mut self, range: VerifiedOwedRange) -> CommonResult<()> {
        self.put_owed_range(RocksStorageCore::OWED_PENDING_KEY, range)
    }

    fn promote_staged_owed_range(&mut self, range: VerifiedOwedRange) -> CommonResult<()> {
        self.put_owed_range(RocksStorageCore::OWED_KEY, range)?;
        self.0.delete_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::OWED_PENDING_KEY,
        )
    }

    /// Consume the staged record without publishing it. Used when promotion
    /// would narrow evidence the published record already covers.
    fn discard_staged_owed_range(&mut self) -> CommonResult<()> {
        self.0.delete_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::OWED_PENDING_KEY,
        )
    }

    fn put_owed_range(&mut self, key: &'static [u8], range: VerifiedOwedRange) -> CommonResult<()> {
        let mut bytes = [0u8; 32];
        bytes[0..8].copy_from_slice(&RocksUtils::u64_to_bytes(range.from));
        bytes[8..16].copy_from_slice(&RocksUtils::u64_to_bytes(range.covered_to));
        bytes[16..24].copy_from_slice(&RocksUtils::u64_to_bytes(range.snapshot_index));
        bytes[24..32].copy_from_slice(&RocksUtils::u64_to_bytes(range.snapshot_term));
        self.0.put_cf(RocksStorageCore::CF_META, key, bytes)
    }

    fn append_snapshot(&mut self, snapshot: &Snapshot) -> CommonResult<()> {
        self.0.put_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::SNAP_KEY,
            snapshot.encode_to_vec(),
        )?;
        Ok(())
    }

    fn set_conf_state(&mut self, state: &ConfState) -> CommonResult<()> {
        self.0.put_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::CONF_STATE_KEY,
            state.encode_to_vec(),
        )?;
        Ok(())
    }

    fn set_state(&mut self, state: &HardState) -> CommonResult<()> {
        self.0.put_cf(
            RocksStorageCore::CF_META,
            RocksStorageCore::STATE_KEY,
            state.encode_to_vec(),
        )?;
        Ok(())
    }

    fn set_recovery_state(&mut self, state: Option<u64>) -> CommonResult<()> {
        match state {
            Some(id) => {
                self.0.put_cf(
                    RocksStorageCore::CF_META,
                    RocksStorageCore::RECOVERY_KEY,
                    id.to_be_bytes(),
                )?;
            }
            None => {
                self.0
                    .delete_cf(RocksStorageCore::CF_META, RocksStorageCore::RECOVERY_KEY)?;
            }
        }
        Ok(())
    }

    fn commit(self) -> CommonResult<()> {
        self.0.commit_and_flush_wal(true)
    }
}
