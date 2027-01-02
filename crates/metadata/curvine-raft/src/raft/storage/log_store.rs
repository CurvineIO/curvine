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

//! Backend selection for the Raft log store.
//!
//! `rocksdb` (the default) keeps existing deployments unchanged.
//! `raft-engine` stores the Raft log in a tikv/raft-engine append-only log
//! (#2860); the metadata state machine stays in RocksDB either way. Both
//! variants implement the same `LogStorage` contract with the same recovery
//! semantics, so the rest of the raft stack is backend-agnostic.

use crate::conf::JournalConf;
use crate::proto::raft::SnapshotData;
use crate::raft::storage::{LogStorage, RaftEngineLogStorage, RocksLogStorage};
use crate::raft::{LibRaftResult, RaftResult};
use curvine_config::LogBackend;
use curvine_core_error::CommonResult;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage};
use std::collections::HashMap;

#[derive(Clone)]
pub enum LogStore {
    Rocks(RocksLogStorage),
    Engine(RaftEngineLogStorage),
}

impl LogStore {
    pub fn from_conf(conf: &JournalConf, format: bool) -> Self {
        match conf.log_backend {
            LogBackend::Rocksdb => Self::Rocks(RocksLogStorage::from_conf(conf, format)),
            LogBackend::RaftEngine => Self::Engine(RaftEngineLogStorage::from_conf(conf, format)),
        }
    }

    pub fn backend(&self) -> LogBackend {
        match self {
            Self::Rocks(_) => LogBackend::Rocksdb,
            Self::Engine(_) => LogBackend::RaftEngine,
        }
    }

    pub fn hard_state(&self) -> HardState {
        match self {
            Self::Rocks(store) => store.hard_state(),
            Self::Engine(store) => store.hard_state(),
        }
    }

    // Storage-engine metrics of the journal. RocksDB property names for the
    // default backend; raft-engine sizes for the engine backend.
    pub fn get_store_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        match self {
            Self::Rocks(store) => store.get_rocksdb_metrics(),
            Self::Engine(store) => store.get_store_metrics(),
        }
    }
}

impl LogStorage for LogStore {
    fn append(&self, entries: &[Entry]) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.append(entries),
            Self::Engine(store) => store.append(entries),
        }
    }

    fn set_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.set_entries(entries),
            Self::Engine(store) => store.set_entries(entries),
        }
    }

    fn put_covered_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.put_covered_entries(entries),
            Self::Engine(store) => store.put_covered_entries(entries),
        }
    }

    fn replace_snapshot_data(&self, data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
        match self {
            Self::Rocks(store) => store.replace_snapshot_data(data),
            Self::Engine(store) => store.replace_snapshot_data(data),
        }
    }

    fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>> {
        match self {
            Self::Rocks(store) => store.scan_entries(low, high),
            Self::Engine(store) => store.scan_entries(low, high),
        }
    }

    fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.set_hard_state(hard_state),
            Self::Engine(store) => store.set_hard_state(hard_state),
        }
    }

    fn set_hard_state_commit(&self, commit: u64) -> RaftResult<HardState> {
        match self {
            Self::Rocks(store) => store.set_hard_state_commit(commit),
            Self::Engine(store) => store.set_hard_state_commit(commit),
        }
    }

    fn set_conf_state(&self, conf_state: &ConfState) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.set_conf_state(conf_state),
            Self::Engine(store) => store.set_conf_state(conf_state),
        }
    }

    fn create_snapshot(&self, data: SnapshotData) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.create_snapshot(data),
            Self::Engine(store) => store.create_snapshot(data),
        }
    }

    fn apply_snapshot(&self, snapshot: Snapshot) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.apply_snapshot(snapshot),
            Self::Engine(store) => store.apply_snapshot(snapshot),
        }
    }

    fn compact(&self, index: u64) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.compact(index),
            Self::Engine(store) => store.compact(index),
        }
    }

    fn recovery_state(&self) -> RaftResult<Option<u64>> {
        match self {
            Self::Rocks(store) => store.recovery_state(),
            Self::Engine(store) => store.recovery_state(),
        }
    }

    fn set_recovery_state(&self, state: Option<u64>) -> RaftResult<()> {
        match self {
            Self::Rocks(store) => store.set_recovery_state(state),
            Self::Engine(store) => store.set_recovery_state(state),
        }
    }

    fn trigger_snap_unavailable(&mut self) {
        match self {
            Self::Rocks(store) => store.trigger_snap_unavailable(),
            Self::Engine(store) => store.trigger_snap_unavailable(),
        }
    }
}

impl Storage for LogStore {
    fn initial_state(&self) -> LibRaftResult<RaftState> {
        match self {
            Self::Rocks(store) => store.initial_state(),
            Self::Engine(store) => store.initial_state(),
        }
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> LibRaftResult<Vec<Entry>> {
        match self {
            Self::Rocks(store) => store.entries(low, high, max_size, context),
            Self::Engine(store) => store.entries(low, high, max_size, context),
        }
    }

    fn term(&self, idx: u64) -> LibRaftResult<u64> {
        match self {
            Self::Rocks(store) => store.term(idx),
            Self::Engine(store) => store.term(idx),
        }
    }

    fn first_index(&self) -> LibRaftResult<u64> {
        match self {
            Self::Rocks(store) => store.first_index(),
            Self::Engine(store) => store.first_index(),
        }
    }

    fn last_index(&self) -> LibRaftResult<u64> {
        match self {
            Self::Rocks(store) => store.last_index(),
            Self::Engine(store) => store.last_index(),
        }
    }

    fn snapshot(&self, request_index: u64, to: u64) -> LibRaftResult<Snapshot> {
        match self {
            Self::Rocks(store) => store.snapshot(request_index, to),
            Self::Engine(store) => store.snapshot(request_index, to),
        }
    }
}
