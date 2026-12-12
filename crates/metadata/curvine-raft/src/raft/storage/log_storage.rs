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
use crate::raft::{RaftError, RaftResult};
use curvine_core_error::err_box;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{Error, Storage};
use std::sync::{Arc, Mutex};

/// The range `(from, covered_to]` a snapshot's own evidence verified, plus the
/// identity of the snapshot that verified it. The identity is what the record
/// describes, not the covered end: an adoption with a partial payload verifies
/// a strict prefix of its owed range, and a later install of the same snapshot
/// must still recognize the record as its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedOwedRange {
    /// UFS watermark the range starts after (exclusive lower bound).
    pub from: u64,
    /// Last index the evidence verified; at most the snapshot's applied index.
    pub covered_to: u64,
    /// Applied index of the snapshot whose evidence verified the range.
    pub snapshot_index: u64,
    /// Applied term of that snapshot.
    pub snapshot_term: u64,
}

/// A checkpoint install registers its copy, then `app_store.apply_snapshot`
/// reads the checkpoint's files from that directory - outside the install
/// lock. An adoption registering a newer copy in that window reclaims the
/// superseded one; deleting a pinned copy would fail the running restore on
/// missing files with the registration already moved on. Pinned copies are
/// kept and reclaimed when their pin is released. Each pin also carries the
/// checkpoint's applied index and its UFS watermark: once the restore
/// finishes, the member replays the committed entries above the applied
/// index, and the UFS replayer still owes `(watermark, applied]` from the
/// log, so compaction must not get past the oldest pending replay floor
/// while a pin is held. The registry lives beside the install lock in the
/// log store so the application layer that creates and purges checkpoints
/// honors the very pins installs take.
#[derive(Clone, Default)]
pub struct SnapshotPins {
    pub(crate) active: Vec<(String, u64, u64)>,
    pub(crate) deferred: Vec<String>,
}

impl SnapshotPins {
    /// Pin `dir` until the application restore it serves finishes.
    pub fn pin(&mut self, dir: &str, applied: u64, ufs_floor: u64) {
        if dir.is_empty() {
            return;
        }
        self.active.push((dir.to_string(), applied, ufs_floor));
    }

    /// Cap a compaction at the oldest pending application restore's replay
    /// floor: the restore still owes `(min(watermark, applied), applied]`, so
    /// rows from `min(watermark, applied) + 1` on must survive until its pin
    /// is released. A pin can be released before the application finished
    /// restoring; callers that know the running application's own floor
    /// clamp by that too.
    pub fn compact_bound(&self, compact_index: u64) -> u64 {
        match self
            .active
            .iter()
            .map(|(_, applied, ufs_floor)| {
                applied.saturating_add(1).min(ufs_floor.saturating_add(1))
            })
            .min()
        {
            Some(replay_from) => compact_index.min(replay_from),
            None => compact_index,
        }
    }

    /// Whether `dir` still serves a pending application restore.
    pub fn is_pinned(&self, dir: &str) -> bool {
        let dir = std::path::Path::new(dir);
        self.active
            .iter()
            .any(|(active, _, _)| std::path::Path::new(active) == dir)
    }
}

// raft log storage interface
// The Storage interface of raft-rs has certain limitations and is not universal enough.
pub trait LogStorage: Storage + Clone + Send + Sync + 'static {
    ///Write raft log
    fn append(&self, entries: &[Entry]) -> RaftResult<()>;

    // Directly set the current raft log for testing.
    // This method requires clearing historical data.
    fn set_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        self.append(entries)
    }

    fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>>;

    /// Persist journal entries a snapshot covers but that lie below
    /// `first_index`. They are the only copy of the `(ufs_applied, snapshot]`
    /// range a member received over the wire, so the UFS replayer can still
    /// reach them through `scan_entries`; raft itself must not see them, and
    /// the store's index range is left untouched.
    fn put_covered_entries(&self, _entries: &[Entry]) -> RaftResult<()> {
        err_box!(
            "log storage cannot persist the journal entries covered by a snapshot; \
             UFS replay would stall after installing it"
        )
    }

    /// Durably remove the covered entries in `[low, high)` that must not stay
    /// probeable: a range the installing snapshot could not verify, or entries
    /// its UFS watermark has exhausted. They lie below `first_index`, so raft
    /// never reads them; leaving them would let a later snapshot's fallback
    /// probe accept a stale tail from another term and the UFS replayer
    /// execute foreign side effects instead of reporting the gap.
    fn delete_covered_entries(&self, _low: u64, _high: u64) -> RaftResult<()> {
        err_box!(
            "log storage cannot drop the journal entries covered by a snapshot; \
             UFS replay could execute a stale tail"
        )
    }

    /// The covered range `(from, covered_to]` the current snapshot's history
    /// verified, with the identity of the snapshot that verified it. Snapshot
    /// creation records it after scanning the range out of this member's own
    /// log, and installs and adoptions record it after the payload verified
    /// the range. The fallback owed-range probe only serves a range this
    /// record names exactly: rows written without it belong to a history the
    /// installed state may have replaced, and terms alone cannot tell the two
    /// apart - a legacy install can leave a foreign prefix behind an appended
    /// continuation.
    fn verified_owed_range(&self) -> RaftResult<Option<VerifiedOwedRange>> {
        Ok(None)
    }

    /// Record the range the current snapshot's evidence verified.
    fn set_verified_owed_range(&self, _range: VerifiedOwedRange) -> RaftResult<()> {
        err_box!(
            "log storage cannot record the verified owed range; a restart would \
             discard the covered entries and UFS replay would report the gap"
        )
    }

    /// Set the hard state of raft node, which contains the following information:
    /// 1. current_term, raft record the last recorded term
    /// 2. voted_for, which node is voting for the current term.
    fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()>;

    /// The hard state this storage last persisted. Rows at or below its commit
    /// index are committed entries of the one true history; a snapshot payload
    /// whose term disagrees with them there describes a foreign history and
    /// must never replace them.
    fn hard_state(&self) -> RaftResult<HardState> {
        // Derive the commit from the log the storage actually serves: a
        // default that reported an empty log would let a foreign snapshot
        // replace rows the log already committed.
        Ok(self.initial_state().map_err(RaftError::raft)?.hard_state)
    }

    /// The lock serializing every path that rewrites snapshot-covered rows:
    /// evidence collection, snapshot registration, adoption and installation.
    /// Returns the shared handle when the storage has one, so `PeerStorage`
    /// and the application layer serialize against the same critical section.
    fn snapshot_install_lock(&self) -> Option<Arc<Mutex<()>>> {
        None
    }

    /// The shared checkpoint-pin registry when the storage has one. The pins
    /// outlive a single `PeerStorage`: the application layer that purges
    /// checkpoints holds the same store and must keep the directories an
    /// install is still restoring from.
    fn snapshot_pins(&self) -> Option<Arc<Mutex<SnapshotPins>>> {
        None
    }

    /// Set the submission index of HardState
    /// When a node receives a committed log index from another node, it updates its own Commit field to ensure that the state of the node is consistent with that of the other nodes
    /// Usually, this is called when processing committed log entries to ensure that the node does not skip uncommitted parts when applying the log
    fn set_hard_state_commit(&self, commit: u64) -> RaftResult<HardState>;

    /// Set the configuration status of the node
    /// When nodes in the cluster change (such as adding or deleting nodes), the configuration status needs to be updated.
    fn set_conf_state(&self, conf_state: &ConfState) -> RaftResult<()>;

    /// Create a new snapshot.
    fn create_snapshot(&self, data: SnapshotData) -> RaftResult<()>;

    /// Register a snapshot reported by another node, such as a follower.
    /// Only a snapshot newer than the currently registered one is accepted;
    /// stale reports are rejected.
    fn register_snapshot(&self, data: SnapshotData) -> RaftResult<bool> {
        match self.latest_snapshot()? {
            None => {
                self.create_snapshot(data)?;
                Ok(true)
            }

            Some(latest) => {
                // A stale report must not overwrite the currently registered snapshot.
                if data.fsm_state.applied.index <= latest.get_metadata().index {
                    return Ok(false);
                }

                self.create_snapshot(data)?;
                Ok(true)
            }
        }
    }

    /// Install `data` as the registered snapshot. Used when a member takes
    /// ownership of a checkpoint another member created: the registered
    /// snapshot must point at a local copy, never at a peer's directory.
    /// Returns the previously registered payload so the caller can reclaim its
    /// files (when it owned them), or `None` when `data` is older than the
    /// snapshot already registered and nothing changed.
    fn replace_snapshot_data(&self, _data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
        err_box!("log storage cannot replace the registered snapshot payload")
    }

    /// Install `data` as the registered snapshot while publishing the range
    /// its evidence verified, atomically with the registration. `verified`
    /// includes which snapshot verified the range; storages that keep a
    /// record of it must write both in one step. The default delegates to
    /// [`Self::replace_snapshot_data`], so a storage that keeps no record
    /// ignores the range without changing its registration semantics.
    fn replace_snapshot_data_with_verified(
        &self,
        data: SnapshotData,
        _verified: Option<VerifiedOwedRange>,
    ) -> RaftResult<Option<SnapshotData>> {
        self.replace_snapshot_data(data)
    }

    /// The state machine used to apply snapshots to nodes.
    /// When the node needs to restore state from the snapshot, it calls this method.
    fn apply_snapshot(&self, snapshot: Snapshot) -> RaftResult<()>;

    /// Clean up the submitted log entries to reduce storage usage and accelerate state machine replay
    /// When a snapshot is applied by the node, it can use the compact operation to delete old log items that are already included in the snapshot
    fn compact(&self, index: u64) -> RaftResult<()>;

    /// Durable member recovery indicator in storage
    fn recovery_state(&self) -> RaftResult<Option<u64>> {
        Ok(None)
    }

    fn set_recovery_state(&self, _state: Option<u64>) -> RaftResult<()> {
        Ok(())
    }

    fn trigger_snap_unavailable(&mut self) {
        //empty
    }

    fn latest_snapshot(&self) -> RaftResult<Option<Snapshot>> {
        match self.snapshot(0, 0) {
            Ok(v) => Ok(Some(v)),
            Err(e) => match e {
                Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable) => Ok(None),
                _ => Err(e.into()),
            },
        }
    }

    // Determine whether there is a snapshot in the current system.
    fn has_snapshot(&self) -> bool {
        match self.snapshot(0, 0) {
            Ok(v) => v != Snapshot::default(),
            Err(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::eraftpb::{ConfState, Entry};
    use raft::{GetEntriesContext, RaftState};

    /// A log double that keeps only a hard state and the payload the
    /// one-argument replacement installed: enough to exercise the trait's
    /// defaults without a file store.
    #[derive(Clone, Default)]
    struct BareLogStorage {
        hard_state: Arc<Mutex<HardState>>,
        replaced: Arc<Mutex<Option<SnapshotData>>>,
    }

    impl LogStorage for BareLogStorage {
        fn append(&self, _entries: &[Entry]) -> RaftResult<()> {
            Ok(())
        }

        fn scan_entries(&self, _low: u64, _high: u64) -> RaftResult<Vec<Entry>> {
            Ok(Vec::new())
        }

        fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
            *self.hard_state.lock().unwrap() = hard_state.clone();
            Ok(())
        }

        fn set_hard_state_commit(&self, commit: u64) -> RaftResult<HardState> {
            let mut state = self.hard_state.lock().unwrap();
            state.commit = commit;
            Ok(state.clone())
        }

        fn set_conf_state(&self, _conf_state: &ConfState) -> RaftResult<()> {
            Ok(())
        }

        fn create_snapshot(&self, _data: SnapshotData) -> RaftResult<()> {
            Ok(())
        }

        fn replace_snapshot_data(&self, data: SnapshotData) -> RaftResult<Option<SnapshotData>> {
            *self.replaced.lock().unwrap() = Some(data);
            Ok(None)
        }

        fn apply_snapshot(&self, _snapshot: Snapshot) -> RaftResult<()> {
            Ok(())
        }

        fn compact(&self, _index: u64) -> RaftResult<()> {
            Ok(())
        }
    }

    impl Storage for BareLogStorage {
        fn initial_state(&self) -> raft::Result<RaftState> {
            Ok(RaftState {
                hard_state: self.hard_state.lock().unwrap().clone(),
                conf_state: ConfState::default(),
            })
        }

        fn entries(
            &self,
            _low: u64,
            _high: u64,
            _max_size: impl Into<Option<u64>>,
            _context: GetEntriesContext,
        ) -> raft::Result<Vec<Entry>> {
            Ok(Vec::new())
        }

        fn term(&self, _idx: u64) -> raft::Result<u64> {
            Ok(0)
        }

        fn first_index(&self) -> raft::Result<u64> {
            Ok(1)
        }

        fn last_index(&self) -> raft::Result<u64> {
            Ok(0)
        }

        fn snapshot(&self, _request_index: u64, _to: u64) -> raft::Result<Snapshot> {
            Ok(Snapshot::default())
        }
    }

    #[test]
    fn the_default_hard_state_reports_the_stored_logs_commit() {
        let store = BareLogStorage::default();
        store.set_hard_state_commit(7).unwrap();

        // The default must describe the log `initial_state` returns, not an
        // empty one: the adoption probe rejects foreign payloads by it.
        assert_eq!(store.hard_state().unwrap().commit, 7);
    }

    #[test]
    fn the_verified_replacement_default_delegates_to_the_plain_one() {
        let store = BareLogStorage::default();
        let data = SnapshotData {
            snapshot_id: 9,
            ..Default::default()
        };

        let replaced = store
            .replace_snapshot_data_with_verified(
                data.clone(),
                Some(VerifiedOwedRange {
                    from: 4,
                    covered_to: 10,
                    snapshot_index: 10,
                    snapshot_term: 2,
                }),
            )
            .unwrap();

        assert!(replaced.is_none());
        assert_eq!(
            store
                .replaced
                .lock()
                .unwrap()
                .as_ref()
                .map(|d| d.snapshot_id),
            Some(9),
            "a storage implementing only the plain replacement must still serve the verified call"
        );
    }
}
