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
use crate::raft::storage::{LogStorage, VerifiedOwedRange};
use crate::raft::{LibRaftResult, RaftResult};
use curvine_core_error::err_box;
use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::storage::MemStorage;
use raft::{GetEntriesContext, RaftState, Storage};
use std::sync::{Arc, Mutex};

/// Save raft logs using memory.
#[derive(Clone)]
pub struct MemLogStorage {
    core: MemStorage,
    snapshot: Arc<Mutex<Snapshot>>,
    recovery_state: Arc<Mutex<Option<u64>>>,
}

impl Default for MemLogStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl MemLogStorage {
    pub fn new() -> Self {
        Self {
            core: MemStorage::default(),
            snapshot: Arc::new(Mutex::new(Snapshot::default())),
            recovery_state: Arc::new(Mutex::new(None)),
        }
    }
}

impl LogStorage for MemLogStorage {
    fn append(&self, entries: &[Entry]) -> RaftResult<()> {
        let mut store = self.core.wl();
        store.append(entries)?;
        Ok(())
    }

    fn scan_entries(&self, _low: u64, _high: u64) -> RaftResult<Vec<Entry>> {
        panic!()
    }

    fn put_covered_entries(&self, _entries: &[Entry]) -> RaftResult<()> {
        // Test-only in-memory storage keeps no file snapshot envelope; installs
        // that carry owed entries are exercised against `RocksLogStorage`.
        err_box!("in-memory log storage cannot persist snapshot-covered entries")
    }

    fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
        let mut store = self.core.wl();
        store.set_hardstate(hard_state.clone());
        Ok(())
    }

    fn set_hard_state_commit(&self, commit: u64) -> RaftResult<HardState> {
        let mut store = self.core.wl();
        store.mut_hard_state().set_commit(commit);
        Ok(store.hard_state().clone())
    }

    fn set_conf_state(&self, conf_state: &ConfState) -> RaftResult<()> {
        let mut store = self.core.wl();
        store.set_conf_state(conf_state.clone());
        Ok(())
    }

    fn create_snapshot(&self, data: SnapshotData) -> RaftResult<()> {
        let mut snapshot = self.core.snapshot(data.fsm_state.applied.index, 0)?;
        snapshot.set_data(data.encode_to_vec());

        let mut sn = self.snapshot.lock().unwrap();
        *sn = snapshot;

        Ok(())
    }

    fn replace_snapshot_data(&self, data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
        self.replace_snapshot_data_with_verified(data, None)
    }

    fn replace_snapshot_data_with_verified(
        &self,
        data: SnapshotData,
        _verified: Option<VerifiedOwedRange>,
    ) -> RaftResult<Option<SnapshotData>> {
        let mut snapshot = self.snapshot.lock().unwrap();
        let registered_index = snapshot.get_metadata().index;
        if data.fsm_state.applied.index < registered_index {
            return Ok(None);
        }

        if data.fsm_state.applied.index > registered_index {
            // Match the Rocks backend: never register a payload the log has
            // not committed.
            let new_index = data.fsm_state.applied.index;
            let commit = {
                let store = self.core.wl();
                store.hard_state().commit
            };
            if new_index > commit {
                return err_box!(
                    "snapshot temporarily unavailable: request_index {}, commit {}",
                    new_index,
                    commit
                );
            }

            // Re-anchor the metadata: compaction follows the registered index,
            // so keeping the first registration's index would strand it.
            let previous = SnapshotData::decode(snapshot.data.as_ref()).ok();
            let mut created = self.core.snapshot(data.fsm_state.applied.index, 0)?;
            created.set_data(data.encode_to_vec());
            *snapshot = created;
            return Ok(Some(previous.unwrap_or_default()));
        }

        let previous = SnapshotData::decode(snapshot.data.as_ref()).ok();
        snapshot.data = data.encode_to_vec();
        Ok(Some(previous.unwrap_or_default()))
    }

    fn apply_snapshot(&self, snapshot: Snapshot) -> RaftResult<()> {
        let mut store = self.core.wl();
        store.apply_snapshot(snapshot)?;
        Ok(())
    }

    fn compact(&self, index: u64) -> RaftResult<()> {
        let mut store = self.core.wl();
        store.compact(index)?;
        Ok(())
    }

    fn recovery_state(&self) -> RaftResult<Option<u64>> {
        Ok(*self.recovery_state.lock().unwrap())
    }

    fn set_recovery_state(&self, state: Option<u64>) -> RaftResult<()> {
        *self.recovery_state.lock().unwrap() = state;
        Ok(())
    }

    fn trigger_snap_unavailable(&mut self) {
        let mut store = self.core.wl();
        store.trigger_snap_unavailable();
    }
}

impl Storage for MemLogStorage {
    fn initial_state(&self) -> LibRaftResult<RaftState> {
        let raft_state = self.core.initial_state()?;
        Ok(raft_state)
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> LibRaftResult<Vec<Entry>> {
        let entries = self.core.entries(low, high, max_size, context)?;
        Ok(entries)
    }

    fn term(&self, idx: u64) -> LibRaftResult<u64> {
        self.core.term(idx)
    }

    fn first_index(&self) -> LibRaftResult<u64> {
        self.core.first_index()
    }

    fn last_index(&self) -> LibRaftResult<u64> {
        self.core.last_index()
    }

    fn snapshot(&self, _request_index: u64, _to: u64) -> LibRaftResult<Snapshot> {
        Ok(self.snapshot.lock().unwrap().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::raft::{AppliedIndex, FsmState};

    fn snapshot_data(snapshot_id: u64, index: u64) -> SnapshotData {
        let applied = AppliedIndex {
            index,
            term: 1,
            ..Default::default()
        };
        SnapshotData {
            snapshot_id,
            fsm_state: FsmState {
                applied: applied.clone(),
                ufs_applied: applied,
            },
            ..Default::default()
        }
    }

    #[test]
    fn the_one_argument_replacement_still_updates_the_memory_store() {
        let store = MemLogStorage::new();
        let entries: Vec<Entry> = (1..=8)
            .map(|index| Entry {
                index,
                term: 1,
                ..Default::default()
            })
            .collect();
        store.append(&entries).unwrap();
        store.set_hard_state_commit(8).unwrap();

        store.replace_snapshot_data(snapshot_data(3, 5)).unwrap();
        let previous = store.replace_snapshot_data(snapshot_data(4, 8)).unwrap();
        assert_eq!(previous.unwrap().snapshot_id, 3);

        let snapshot = store.snapshot(0, 0).unwrap();
        assert_eq!(
            SnapshotData::decode(snapshot.data.as_ref())
                .unwrap()
                .snapshot_id,
            4
        );
    }
}
