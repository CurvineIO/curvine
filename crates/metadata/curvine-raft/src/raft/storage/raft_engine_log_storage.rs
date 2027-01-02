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

//! Raft log storage backed by tikv/raft-engine (#2860).
//!
//! The engine keeps each contiguous run of log indexes in its own raft group
//! ("segment"), because raft-engine requires consecutive indexes within a
//! group and panics on a hole. Curvine can retain older entries for UFS replay
//! after a snapshot installed beyond the log tail, so the logical log may be
//! the union of several segments with gaps between them; the segment map is
//! persisted in the meta group in the same durable batch as the entries it
//! describes.
//!
//! Crash consistency matches the RocksDB backend: every mutation writes one
//! `LogBatch` with `sync = true`, so a crash either sees the whole batch or
//! none of it (raft-engine recovery truncates a torn tail).
//!
//! The storage semantics deliberately mirror `RocksStorageCore`: startup
//! validation of `hard_state.commit` against the durable range, `term()`
//! Compacted/Unavailable rules, snapshot-covered entries staying replayable
//! until `compact`, and the `retain_checkpoint_num * snapshot_entries`
//! retention window applied by the wrapper.

use crate::conf::JournalConf;
use crate::proto::raft::SnapshotData;
use crate::raft::storage::LogStorage;
use crate::raft::{LibRaftResult, RaftError, RaftResult, LOG_START_INDEX};
use curvine_core_error::{err_box, err_ext, CommonResult};
use curvine_runtime::common::FileUtils;
use log::{info, warn};
use prost::Message as _;
use protobuf::well_known_types::BytesValue;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot, SnapshotMetadata};
use raft::util::limit_size;
use raft::{GetEntriesContext, RaftState, Storage};
use raft_engine::{Command, Config, Engine, LogBatch, MessageExt};
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

// raft-rs uses prost; the released raft-engine indexes rust-protobuf messages.
// The envelope stores the prost-encoded entry verbatim, so the wire format is
// unchanged and both codecs read the same bytes.
pub struct EntryEnvelope;

impl MessageExt for EntryEnvelope {
    type Entry = BytesValue;

    fn index(entry: &Self::Entry) -> u64 {
        Entry::decode(entry.get_value())
            .map(|e| e.index)
            .unwrap_or(0)
    }
}

fn envelope(entry: &Entry) -> BytesValue {
    let mut value = BytesValue::new();
    value.set_value(entry.encode_to_vec());
    value
}

fn decode_entry(value: &BytesValue) -> RaftResult<Entry> {
    Entry::decode(value.get_value())
        .map_err(|e| RaftError::from(format!("failed to decode raft log entry: {e}")))
}

fn engine_error(error: raft_engine::Error) -> RaftError {
    RaftError::from(format!("raft-engine error: {error}"))
}

#[derive(Clone)]
pub struct RaftEngineLogStorage {
    core: Arc<RwLock<RaftEngineCore>>,
    compact_retain_entries: u64,
}

impl RaftEngineLogStorage {
    pub fn new(core: RaftEngineCore) -> Self {
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: 0,
        }
    }

    pub fn from_conf(conf: &JournalConf, format: bool) -> Self {
        let core = RaftEngineCore::new(conf, format);
        Self {
            core: Arc::new(RwLock::new(core)),
            compact_retain_entries: (conf.retain_checkpoint_num as u64)
                .saturating_mul(conf.snapshot_entries),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, RaftEngineCore> {
        self.core.read().unwrap()
    }

    pub fn write(&self) -> RwLockWriteGuard<'_, RaftEngineCore> {
        self.core.write().unwrap()
    }

    pub fn lib_error(error: RaftError) -> raft::Error {
        match error {
            RaftError::Raft(e) => e.source,
            e => raft::Error::Io(io::Error::other(e)),
        }
    }

    pub fn clone_store(&self) -> Arc<RwLock<RaftEngineCore>> {
        self.core.clone()
    }

    pub fn hard_state(&self) -> HardState {
        self.core.read().unwrap().hard_state().clone()
    }

    // Engine-level metrics where the RocksDB backend reports RocksDB
    // properties. The keys are engine-specific so dashboards can tell the
    // two backends apart.
    pub fn get_store_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        let core = self.read();
        let mut metrics = HashMap::new();
        metrics.insert(
            "raft_engine_used_size_bytes".to_string(),
            core.engine.get_used_size() as u64,
        );
        metrics.insert(
            "raft_engine_raft_group_count".to_string(),
            core.engine.raft_groups().len() as u64,
        );
        Ok(metrics)
    }
}

impl LogStorage for RaftEngineLogStorage {
    fn append(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.write();
        store.append(entries)
    }

    fn set_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.write();
        store.set_entries(entries)
    }

    fn put_covered_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        self.write().put_covered_entries(entries)
    }

    fn replace_snapshot_data(&self, data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
        self.write().replace_snapshot_data(data)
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

impl Storage for RaftEngineLogStorage {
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

            // Same rule as the RocksDB backend: a snapshot must describe the
            // state machine at the index it advertises, so a request past the
            // persisted snapshot index is reported as temporarily unavailable.
            if snap.get_metadata().index < request_index {
                return Err(raft::Error::Store(
                    raft::StorageError::SnapshotTemporarilyUnavailable,
                ));
            }

            Ok(snap)
        }
    }
}

pub struct RaftEngineCore {
    engine: Engine,
    pub(crate) raft_state: RaftState,
    pub(crate) snapshot_metadata: SnapshotMetadata,
    first_index: Option<u64>,
    last_index: Option<u64>,
    recovery_state: Option<u64>,
    // Engine group ids of the log segments, in logical order; the last one is
    // the active segment that new appends go to.
    segments: Vec<u64>,
    next_group: u64,
    init_error: Option<String>,

    pub(crate) trigger_snap_unavailable: bool,
    pub(crate) trigger_log_unavailable: bool,
    pub(crate) get_entries_context: Option<GetEntriesContext>,
}

impl RaftEngineCore {
    // Engine group that holds the metadata key-values. Group ids for log
    // segments start at 1.
    pub const META_GROUP: u64 = 0;
    pub const SNAP_KEY: &'static [u8] = &[0x01u8];
    pub const INDEX_KEY: &'static [u8] = &[0x02u8];
    pub const STATE_KEY: &'static [u8] = &[0x03u8];
    pub const CONF_STATE_KEY: &'static [u8] = &[0x04u8];
    pub const RECOVERY_KEY: &'static [u8] = &[0x05u8];
    pub const SEGMENTS_KEY: &'static [u8] = &[0x06u8];
    pub const NEXT_GROUP_KEY: &'static [u8] = &[0x07u8];

    // OPEN_HINT is shared by the construction failures below. Engine::open also
    // fails on a corrupt log body: in the default TolerateTailCorruption mode
    // raft-engine returns an error for a broken file header or log batch in any
    // file but the last, so its panic also carries the reseed hint that
    // init_state prints for a corrupt decoded state.
    const OPEN_HINT: &'static str = "Check that journal.journal_dir exists or can be created, \
        is writable by the master, and is not locked by another master process.";
    const RESEED_HINT: &'static str = "If the log is corrupted, restore a consistent master \
        meta+journal pair from a healthy voter; do not restart this voter from an empty, \
        partial, or corrupted local directory.";

    pub fn new(conf: &JournalConf, format: bool) -> Self {
        let dir = conf.journal_dir.clone();

        // Same contract as RocksStorageCore::new over DBEngine::new: format
        // deletes the directory, the full path is then created, and failing to
        // prepare or open the journal directory is fatal at construction.
        // Decoding the persisted state lands in init_error instead and fails
        // closed in init_state with the reseed hint.
        if format && FileUtils::exists(&dir) {
            FileUtils::delete_path(&dir, true).unwrap_or_else(|e| {
                panic!(
                    "failed to format raft-engine journal dir {dir}: {e}. {}",
                    Self::OPEN_HINT
                )
            });
            info!("Delete(format) exists raft-engine journal dir {dir}");
        }

        FileUtils::create_dir(&dir, true).unwrap_or_else(|e| {
            panic!(
                "failed to create raft-engine journal dir {dir}: {e}. {}",
                Self::OPEN_HINT
            )
        });

        let config = Config {
            dir: dir.clone(),
            ..Default::default()
        };

        let engine = Engine::open(config).unwrap_or_else(|e| {
            panic!(
                "failed to open raft-engine journal dir {dir}: {e}. {} {}",
                Self::OPEN_HINT,
                Self::RESEED_HINT
            )
        });

        let mut core = Self {
            engine,
            raft_state: Default::default(),
            snapshot_metadata: Default::default(),
            first_index: None,
            last_index: None,
            recovery_state: None,
            segments: Vec::new(),
            next_group: 1,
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

    fn load_persisted_state(&mut self) -> RaftResult<()> {
        if let Some(value) = self.engine.get(Self::META_GROUP, Self::INDEX_KEY) {
            let (first, last) = decode_u64_pair(&value)
                .map_err(|e| RaftError::from(format!("failed to decode raft index range: {e}")))?;
            self.first_index = Some(first);
            self.last_index = Some(last);
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::STATE_KEY) {
            self.raft_state.hard_state = HardState::decode(&value[..])
                .map_err(|e| RaftError::from(format!("failed to decode raft hard state: {e}")))?;
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::SNAP_KEY) {
            let snapshot = Snapshot::decode(&value[..])
                .map_err(|e| RaftError::from(format!("failed to decode raft snapshot: {e}")))?;
            self.snapshot_metadata = snapshot.get_metadata().clone();
            self.raft_state.conf_state = snapshot.get_metadata().get_conf_state().clone();
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::CONF_STATE_KEY) {
            self.raft_state.conf_state = ConfState::decode(&value[..])
                .map_err(|e| RaftError::from(format!("failed to decode raft conf state: {e}")))?;
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::RECOVERY_KEY) {
            if value.len() == 8 {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&value[..8]);
                self.recovery_state = Some(u64::from_be_bytes(bytes));
            } else {
                return err_box!(
                    "corrupt recovery state in storage: expected 8 bytes, got {}",
                    value.len()
                );
            }
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::SEGMENTS_KEY) {
            self.segments = decode_segments(&value)
                .map_err(|e| RaftError::from(format!("failed to decode raft segment map: {e}")))?;
        }

        if let Some(value) = self.engine.get(Self::META_GROUP, Self::NEXT_GROUP_KEY) {
            if value.len() == 8 {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&value[..8]);
                self.next_group = u64::from_be_bytes(bytes);
            } else {
                return err_box!(
                    "corrupt segment counter in storage: expected 8 bytes, got {}",
                    value.len()
                );
            }
        }

        // Every mapped segment must still have entries; a segment that vanished
        // means the map and the log disagree, which is a corruption.
        for &group in &self.segments {
            if self.engine.last_index(group).is_none() {
                return err_box!(
                    "corrupt raft log storage: segment group {} is mapped but holds no entries",
                    group
                );
            }
        }
        if self.segments.last().map_or(0, |&g| g) >= self.next_group {
            return err_box!(
                "corrupt raft log storage: segment map references group >= next group counter"
            );
        }

        Ok(())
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

    pub fn recovery_state(&self) -> Option<u64> {
        self.recovery_state
    }

    fn write_batch(&self, batch: &mut LogBatch) -> RaftResult<()> {
        self.engine.write(batch, true).map_err(engine_error)?;
        Ok(())
    }

    fn put_meta(batch: &mut LogBatch, key: &'static [u8], value: Vec<u8>) -> RaftResult<()> {
        batch
            .put(Self::META_GROUP, key.to_vec(), value)
            .map_err(engine_error)
    }

    fn put_index_range(batch: &mut LogBatch, first: u64, last: u64) -> RaftResult<()> {
        Self::put_meta(batch, Self::INDEX_KEY, encode_u64_pair(first, last))
    }

    fn put_segments(batch: &mut LogBatch, segments: &[u64]) -> RaftResult<()> {
        Self::put_meta(batch, Self::SEGMENTS_KEY, encode_segments(segments))
    }

    pub fn set_hard_state(&mut self, hs: HardState) -> RaftResult<()> {
        let mut batch = LogBatch::default();
        Self::put_meta(&mut batch, Self::STATE_KEY, hs.encode_to_vec())?;
        self.write_batch(&mut batch)?;

        self.raft_state.hard_state = hs;
        Ok(())
    }

    pub fn set_hard_state_commit(&mut self, commit: u64) -> RaftResult<HardState> {
        let mut hard_state = self.raft_state.hard_state.clone();
        hard_state.set_commit(commit);

        let mut batch = LogBatch::default();
        Self::put_meta(&mut batch, Self::STATE_KEY, hard_state.encode_to_vec())?;
        self.write_batch(&mut batch)?;

        self.raft_state.hard_state = hard_state.clone();
        Ok(hard_state)
    }

    pub fn set_conf_state(&mut self, cs: ConfState) -> RaftResult<()> {
        let mut batch = LogBatch::default();
        Self::put_meta(&mut batch, Self::CONF_STATE_KEY, cs.encode_to_vec())?;
        self.write_batch(&mut batch)?;

        self.raft_state.conf_state = cs;
        Ok(())
    }

    pub fn set_recovery_state(&mut self, state: Option<u64>) -> RaftResult<()> {
        let mut batch = LogBatch::default();
        match state {
            Some(id) => Self::put_meta(&mut batch, Self::RECOVERY_KEY, id.to_be_bytes().to_vec())?,
            None => batch.delete(Self::META_GROUP, Self::RECOVERY_KEY.to_vec()),
        }
        self.write_batch(&mut batch)?;

        self.recovery_state = state;
        Ok(())
    }

    fn segment_span(&self, group: u64) -> Option<(u64, u64)> {
        match (
            self.engine.first_index(group),
            self.engine.last_index(group),
        ) {
            (Some(first), Some(last)) => Some((first, last)),
            _ => None,
        }
    }

    // Allocate a segment group id inside `batch`. The caller adds the entries
    // and writes the segment map itself, so a caller that may trim other
    // segments writes the map once with the final list.
    fn allocate_group(&self, batch: &mut LogBatch) -> RaftResult<u64> {
        let group = self.next_group;
        Self::put_meta(
            batch,
            Self::NEXT_GROUP_KEY,
            (group + 1).to_be_bytes().to_vec(),
        )?;
        Ok(group)
    }

    fn entry_in_group(&self, group: u64, index: u64) -> RaftResult<Entry> {
        match self.engine.get_entry::<EntryEnvelope>(group, index) {
            Ok(Some(value)) => decode_entry(&value),
            Ok(None) => err_box!("entry {} not exists in segment {}", index, group),
            Err(e) => Err(engine_error(e)),
        }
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

        let envelopes: Vec<BytesValue> = entries.iter().map(envelope).collect();

        let mut batch = LogBatch::default();
        // raft-engine panics on a hole inside a group, so an append that does
        // not continue the active segment (a snapshot installed beyond the
        // physical tail, leaving retained UFS-replay entries behind) goes to a
        // new segment. The map update rides in the same durable batch.
        let mut created_segment = None;
        let group = match self.segments.last() {
            Some(&active) => {
                let active_last = self.engine.last_index(active).unwrap_or(0);
                if entries[0].index <= active_last + 1 {
                    active
                } else {
                    let group = self.allocate_group(&mut batch)?;
                    created_segment = Some(group);
                    group
                }
            }
            None => {
                let group = self.allocate_group(&mut batch)?;
                created_segment = Some(group);
                group
            }
        };

        batch
            .add_entries::<EntryEnvelope>(group, &envelopes)
            .map_err(engine_error)?;

        if self.first_index.is_none() {
            self.first_index = Some(entries[0].index);
        }
        let new_last = entries[entries.len() - 1].index;
        Self::put_index_range(&mut batch, self.first_index(), new_last)?;
        if let Some(group) = created_segment {
            let mut segments = self.segments.clone();
            segments.push(group);
            Self::put_segments(&mut batch, &segments)?;
        }
        self.write_batch(&mut batch)?;

        if let Some(group) = created_segment {
            self.segments.push(group);
            self.next_group = group + 1;
        }
        self.last_index = Some(new_last);

        Ok(())
    }

    /// Persist entries a snapshot covers but that lie below `first_index`,
    /// mirroring `RocksStorageCore::put_covered_entries`: raft must not see
    /// them (the stored index range is untouched), but `scan_entries` must,
    /// because they are the only copy of the `(ufs_applied, snapshot]` range a
    /// member received over the wire.
    ///
    /// raft-engine cannot write a hole into a group, so a page that does not
    /// continue a segment opens a new one, inserted into the map by index. A
    /// page that overlaps an existing segment is written there, and the
    /// overlapped range is compacted out of every other segment, so each index
    /// is stored exactly once.
    pub fn put_covered_entries(&mut self, entries: &[Entry]) -> RaftResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        for pair in entries.windows(2) {
            if pair[1].index != pair[0].index + 1 {
                return err_box!(
                    "covered journal entries must be consecutive: {} then {}",
                    pair[0].index,
                    pair[1].index
                );
            }
        }

        let lo = entries[0].index;
        let hi = entries[entries.len() - 1].index;

        let mut batch = LogBatch::default();
        let mut segments = self.segments.clone();

        // A page that starts inside a segment or continues its tail is written
        // there: raft-engine truncates the suffix from the first appended
        // index, so the entries above the page are re-appended below.
        let existing = segments.iter().copied().find(|&group| {
            self.segment_span(group)
                .is_some_and(|(first, last)| first <= lo && lo <= last + 1)
        });

        let mut created = false;
        let target = match existing {
            Some(group) => group,
            None => {
                let group = self.allocate_group(&mut batch)?;
                let pos = segments
                    .iter()
                    .position(|&g| self.engine.first_index(g).is_some_and(|first| first > lo))
                    .unwrap_or(segments.len());
                segments.insert(pos, group);
                created = true;
                group
            }
        };

        let mut to_write: Vec<Entry> = entries.to_vec();
        if let Some((_, last)) = self.segment_span(target) {
            if last > hi {
                for index in hi + 1..=last {
                    to_write.push(self.entry_in_group(target, index)?);
                }
            }
        }
        let envelopes: Vec<BytesValue> = to_write.iter().map(envelope).collect();
        batch
            .add_entries::<EntryEnvelope>(target, &envelopes)
            .map_err(engine_error)?;

        // Drop the page's range from every other segment, so `scan_entries`
        // returns each index once. A segment that starts after the page keeps
        // its suffix; one fully covered is dropped.
        let mut kept = Vec::with_capacity(segments.len());
        for &group in &segments {
            if group == target {
                kept.push(group);
                continue;
            }
            match self.segment_span(group) {
                Some((first, last)) if first <= hi && last >= lo => {
                    if hi >= last {
                        batch.add_command(group, Command::Clean);
                    } else {
                        batch.add_command(group, Command::Compact { index: hi + 1 });
                        kept.push(group);
                    }
                }
                Some(_) => kept.push(group),
                None => {
                    batch.add_command(group, Command::Clean);
                }
            }
        }
        // A new segment exists only in `segments`, never in the persisted map,
        // so the map must be written even when no existing segment is trimmed.
        if created || kept != self.segments {
            Self::put_segments(&mut batch, &kept)?;
        }
        self.write_batch(&mut batch)?;

        self.segments = kept;
        if created {
            self.next_group = target + 1;
        }
        Ok(())
    }

    /// Swap the registered snapshot payload while keeping its raft metadata,
    /// mirroring `RocksStorageCore::replace_snapshot_data`. Returns the
    /// previous payload, or `None` when `data` is older than the registration.
    pub fn replace_snapshot_data(
        &mut self,
        data: SnapshotData,
    ) -> RaftResult<Option<SnapshotData>> {
        let Some(value) = self.engine.get(Self::META_GROUP, Self::SNAP_KEY) else {
            self.create_snapshot(data)?;
            return Ok(Some(SnapshotData::default()));
        };

        let mut snapshot = Snapshot::decode(&value[..])
            .map_err(|e| RaftError::from(format!("failed to decode raft snapshot: {e}")))?;
        let registered_index = snapshot.get_metadata().index;
        let new_index = data.fsm_state.applied.index;
        if new_index < registered_index {
            return Ok(None);
        }

        let previous = SnapshotData::decode(snapshot.get_data()).ok();
        if new_index > registered_index {
            // Never register a payload the log has not committed, same as the
            // RocksDB backend.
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

        snapshot.data = data.encode_to_vec();
        let mut batch = LogBatch::default();
        Self::put_index_range(&mut batch, self.first_index(), self.last_index())?;
        Self::put_meta(&mut batch, Self::SNAP_KEY, snapshot.encode_to_vec())?;
        self.write_batch(&mut batch)?;
        Ok(Some(previous.unwrap_or_default()))
    }

    // Test-only: replace the whole log, mirroring RocksStorageCore::set_entries.
    pub fn set_entries(&mut self, entries: &[Entry]) -> RaftResult<()> {
        let mut batch = LogBatch::default();
        // Remove every existing segment, mapped or not.
        for group in self.engine.raft_groups() {
            if group != Self::META_GROUP {
                batch.add_command(group, Command::Clean);
            }
        }

        let envelopes: Vec<BytesValue> = entries.iter().map(envelope).collect();
        let group = self.next_group;
        batch
            .add_entries::<EntryEnvelope>(group, &envelopes)
            .map_err(engine_error)?;
        Self::put_segments(&mut batch, &[group])?;
        Self::put_meta(
            &mut batch,
            Self::NEXT_GROUP_KEY,
            (group + 1).to_be_bytes().to_vec(),
        )?;
        let first = entries.first().map(|e| e.index);
        let last = entries.last().map(|e| e.index);
        Self::put_index_range(&mut batch, first.unwrap_or(0), last.unwrap_or(0))?;
        self.write_batch(&mut batch)?;

        self.segments = vec![group];
        self.next_group = group + 1;
        self.first_index = first;
        self.last_index = last;

        Ok(())
    }

    pub fn apply_snapshot(&mut self, snapshot: Snapshot) -> RaftResult<()> {
        let meta = snapshot.get_metadata();
        let index = meta.index;

        // Same guard as the RocksDB backend: only reject snapshots that leave a
        // gap before the first retained entry.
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
        // term, same as the RocksDB backend.
        if meta.term > hard_state.term {
            hard_state.vote = 0;
        }
        hard_state.term = std::cmp::max(hard_state.term, meta.term);
        hard_state.commit = std::cmp::max(hard_state.commit, index);

        let mut batch = LogBatch::default();
        let mut new_range = None;

        // Non-initialized snapshots need to be saved.
        if index > LOG_START_INDEX {
            let next_index = index.saturating_add(1);
            let old_last = self.last_index();
            let new_last = std::cmp::max(old_last, index);
            // The entries this snapshot covers stay in their segments: UFS
            // replay can still owe the range above `ufs_applied`, and this is
            // the only copy of it. The next append past the snapshot tail opens
            // a new segment, because the active segment ends below the hole.
            Self::put_index_range(&mut batch, next_index, new_last)?;
            Self::put_meta(&mut batch, Self::SNAP_KEY, snapshot.encode_to_vec())?;
            Self::put_meta(&mut batch, Self::STATE_KEY, hard_state.encode_to_vec())?;
            new_range = Some((next_index, new_last));
        }
        Self::put_meta(
            &mut batch,
            Self::CONF_STATE_KEY,
            meta.get_conf_state().encode_to_vec(),
        )?;
        self.write_batch(&mut batch)?;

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
            std::cmp::Ordering::Equal => self.snapshot_metadata.term,
            std::cmp::Ordering::Greater => {
                let entry = self.get_check(meta.index)?;
                entry.term
            }
            std::cmp::Ordering::Less => {
                return err_box!(
                    "commit {} < snapshot_metadata.index {}",
                    meta.index,
                    self.snapshot_metadata.index
                );
            }
        };

        meta.set_conf_state(self.raft_state.conf_state.clone());

        let mut batch = LogBatch::default();
        Self::put_index_range(&mut batch, self.first_index(), self.last_index())?;
        Self::put_meta(&mut batch, Self::SNAP_KEY, snapshot.encode_to_vec())?;
        self.write_batch(&mut batch)?;

        Ok(snapshot)
    }

    pub fn last_snapshot(&self) -> RaftResult<Snapshot> {
        match self.engine.get(Self::META_GROUP, Self::SNAP_KEY) {
            None => {
                let err = raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable);
                Err(RaftError::raft(err))
            }

            Some(value) => {
                let mut snapshot = Snapshot::decode(&value[..])
                    .map_err(|e| RaftError::from(format!("failed to decode raft snapshot: {e}")))?;

                // Same conf_state fix-up as the RocksDB backend: a newly added
                // node is not in the persisted conf_state, so report the
                // current one.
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
        let start = self.first_stored_entry().unwrap_or(first_index);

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
        let old_segment_count = self.segments.len();

        let mut batch = LogBatch::default();
        let mut kept = Vec::with_capacity(old_segment_count);
        for &group in &self.segments {
            match (
                self.engine.first_index(group),
                self.engine.last_index(group),
            ) {
                (Some(seg_first), Some(seg_last)) => {
                    if compact_index > seg_last {
                        // The whole segment is covered: drop the group.
                        batch.add_command(group, Command::Clean);
                    } else {
                        if compact_index > seg_first {
                            batch.add_command(
                                group,
                                Command::Compact {
                                    index: compact_index,
                                },
                            );
                        }
                        kept.push(group);
                    }
                }
                _ => {
                    batch.add_command(group, Command::Clean);
                }
            }
        }
        Self::put_segments(&mut batch, &kept)?;
        if new_floor > first_index {
            Self::put_index_range(&mut batch, new_floor, last_index)?;
        }
        self.write_batch(&mut batch)?;

        if new_floor > first_index {
            self.first_index = Some(new_floor);
        }
        let kept_count = kept.len();
        self.segments = kept;

        info!(
            "raft-engine journal compacted to {}, segments {} -> {}, first_index {} -> {}, last_index {}",
            compact_index,
            old_segment_count,
            kept_count,
            first_index,
            new_floor,
            last_index
        );

        Ok(())
    }

    // Get the entry of the specified index.
    pub fn get(&self, index: u64) -> RaftResult<Option<Entry>> {
        for &group in &self.segments {
            let contains = match (
                self.engine.first_index(group),
                self.engine.last_index(group),
            ) {
                (Some(first), Some(last)) => index >= first && index <= last,
                _ => false,
            };
            if contains {
                return match self.engine.get_entry::<EntryEnvelope>(group, index) {
                    Ok(Some(value)) => Ok(Some(decode_entry(&value)?)),
                    Ok(None) => Ok(None),
                    Err(e) => Err(engine_error(e)),
                };
            }
        }
        Ok(None)
    }

    pub fn get_check(&self, index: u64) -> RaftResult<Entry> {
        match self.get(index)? {
            None => err_box!("entry {} not exists", index),
            Some(v) => Ok(v),
        }
    }

    /// Entries in `[low, high)`, stopping once their encoded size passes
    /// `max_size` (at least one entry is returned), mirroring the RocksDB
    /// bounded read across all segments.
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

        let mut vec = Vec::new();
        let mut size = 0u64;
        for &group in &self.segments {
            let (Some(seg_first), Some(seg_last)) = (
                self.engine.first_index(group),
                self.engine.last_index(group),
            ) else {
                continue;
            };
            let lo = low.max(seg_first);
            let hi = high.min(seg_last + 1);
            if lo >= hi {
                continue;
            }

            if max_size.is_none() {
                let mut buf = Vec::new();
                self.engine
                    .fetch_entries_to::<EntryEnvelope>(group, lo, hi, None, &mut buf)
                    .map_err(engine_error)?;
                for value in buf {
                    vec.push(decode_entry(&value)?);
                }
                continue;
            }

            // Bounded read: walk index by index so the size accounting uses the
            // prost entry length exactly like the RocksDB backend (the envelope
            // adds a few bytes per entry, which would stop one entry early).
            let max = max_size.unwrap();
            for index in lo..hi {
                let entry = match self.engine.get_entry::<EntryEnvelope>(group, index) {
                    Ok(Some(value)) => decode_entry(&value)?,
                    Ok(None) => break,
                    Err(e) => return Err(engine_error(e)),
                };
                let len = entry.encoded_len() as u64;
                if !vec.is_empty() && size.saturating_add(len) > max {
                    return Ok(vec);
                }
                size = size.saturating_add(len);
                vec.push(entry);
            }
        }
        Ok(vec)
    }

    // Raw scan of stored entries in [low, high) across all segments, including
    // entries below first_index that a snapshot installed over but that are
    // still retained for UFS replay.
    pub fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>> {
        let mut vec = Vec::with_capacity((high - low) as usize);
        for &group in &self.segments {
            let (Some(seg_first), Some(seg_last)) = (
                self.engine.first_index(group),
                self.engine.last_index(group),
            ) else {
                continue;
            };
            let lo = low.max(seg_first);
            let hi = high.min(seg_last + 1);
            if lo >= hi {
                continue;
            }

            let mut buf = Vec::new();
            self.engine
                .fetch_entries_to::<EntryEnvelope>(group, lo, hi, None, &mut buf)
                .map_err(engine_error)?;
            for value in buf {
                vec.push(decode_entry(&value)?);
            }
        }

        Ok(vec)
    }

    /// Lowest log index still physically stored in any segment.
    fn first_stored_entry(&self) -> Option<u64> {
        self.segments
            .iter()
            .filter_map(|&g| self.engine.first_index(g))
            .min()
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
}

fn encode_u64_pair(first: u64, last: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    buf.extend_from_slice(&first.to_be_bytes());
    buf.extend_from_slice(&last.to_be_bytes());
    buf
}

fn decode_u64_pair(value: &[u8]) -> Result<(u64, u64), String> {
    if value.len() != 16 {
        return Err(format!("expected 16 bytes, got {}", value.len()));
    }
    let mut first = [0u8; 8];
    let mut last = [0u8; 8];
    first.copy_from_slice(&value[..8]);
    last.copy_from_slice(&value[8..]);
    Ok((u64::from_be_bytes(first), u64::from_be_bytes(last)))
}

fn encode_segments(segments: &[u64]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + segments.len() * 8);
    buf.extend_from_slice(&(segments.len() as u32).to_be_bytes());
    for group in segments {
        buf.extend_from_slice(&group.to_be_bytes());
    }
    buf
}

fn decode_segments(value: &[u8]) -> Result<Vec<u64>, String> {
    if value.len() < 4 || !(value.len() - 4).is_multiple_of(8) {
        return Err(format!("malformed segment map of {} bytes", value.len()));
    }
    let count = u32::from_be_bytes([value[0], value[1], value[2], value[3]]) as usize;
    if value.len() != 4 + count * 8 {
        return Err(format!(
            "segment map count {count} does not match {} bytes",
            value.len()
        ));
    }
    let mut segments = Vec::with_capacity(count);
    for i in 0..count {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&value[4 + i * 8..4 + (i + 1) * 8]);
        let group = u64::from_be_bytes(bytes);
        if group == RaftEngineCore::META_GROUP {
            return Err("segment map references the meta group".to_string());
        }
        segments.push(group);
    }
    Ok(segments)
}
