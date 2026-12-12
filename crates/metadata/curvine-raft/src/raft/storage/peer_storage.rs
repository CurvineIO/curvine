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
use crate::proto::raft::{FsmState, SnapshotData};
use crate::raft::snapshot::{SnapshotFetcher, SnapshotState};
use crate::raft::storage::{AppStorage, ApplyMsg, LogStorage, SnapshotPins, VerifiedOwedRange};
use crate::raft::{
    LibRaftResult, RaftClient, RaftError, RaftResult, RaftUtils, OWED_ENTRIES_FILE,
    OWED_ENTRIES_PAGE,
};
use curvine_core_error::{err_box, err_ext};
use curvine_runtime::common::{FileUtils, TimeSpent};
use curvine_runtime::runtime::{GroupExecutor, JobCtl, JobState, RpcRuntime, Runtime};
use log::{error, info, warn};
use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, StateRole, Storage};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

// raft log packaging class
// Unify the access interfaces of app_store and log_store. Convenient to code use.
#[derive(Clone)]
pub struct PeerStorage<A, B> {
    pub(crate) rt: Arc<Runtime>,
    pub id: u64,
    pub(crate) log_store: A,
    pub(crate) app_store: B,
    pub(crate) conf: JournalConf,
    pub(crate) executor: Arc<GroupExecutor>,
    snap_state: Arc<Mutex<SnapshotState>>,
    adoption_in_flight: AdoptionSlots,
    snapshot_install_lock: Arc<Mutex<()>>,
    /// Checkpoint copies an install has registered but not yet applied by the
    /// application store, and the copies adoptions superseded meanwhile.
    /// Managed under the install lock.
    snapshot_pins: Arc<Mutex<SnapshotPins>>,
    /// Parks the next adoption inside its critical section so a regression
    /// can prove a runtime install waits for it.
    #[cfg(test)]
    adoption_gate: Arc<Mutex<Option<AdoptionGate>>>,
    /// Parks the startup catch-up scan so a regression can interleave a
    /// registration while the recovery still holds its replay pin.
    #[cfg(test)]
    recovery_scan_gate: Arc<Mutex<Option<AdoptionGate>>>,
    pub(crate) client: RaftClient,
}

/// Test-only handoff for an adoption's critical section: the adoption signals
/// `entered` once it holds the install lock and then blocks until `release`.
#[cfg(test)]
pub(crate) struct AdoptionGate {
    pub entered: std::sync::mpsc::Sender<()>,
    pub release: std::sync::mpsc::Receiver<()>,
}

/// Admission of peer snapshot adoptions, keyed by (index, owner). A key is
/// admitted at most once while its job runs, and each guard removes exactly
/// its own key on drop, so an older admission can never clear a newer one.
/// Adoptions of different keys (a newer checkpoint, another owner) download
/// side by side, but their registration is serialized: an older copy that
/// finishes second must be discarded before it writes a single payload row.
#[derive(Clone, Default)]
struct AdoptionSlots {
    keys: Arc<Mutex<HashSet<(u64, u64)>>>,
}

impl AdoptionSlots {
    /// Admit an adoption for `key`; `None` means the same key is already in
    /// flight and the report should be treated as accepted.
    fn begin(&self, key: (u64, u64)) -> Option<AdoptionSlot> {
        if !self.lock().insert(key) {
            return None;
        }
        Some(AdoptionSlot {
            slots: self.clone(),
            key,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashSet<(u64, u64)>> {
        match self.keys.lock() {
            Ok(keys) => keys,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

struct AdoptionSlot {
    slots: AdoptionSlots,
    key: (u64, u64),
}

impl Drop for AdoptionSlot {
    fn drop(&mut self) {
        self.slots.lock().remove(&self.key);
    }
}

/// Whether a payload is restored as part of an actual snapshot installation or
/// of an adoption of another member's checkpoint.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwedRestoreMode {
    /// The snapshot replaces this member's state: the payload may replace
    /// whatever rows the log holds below the owed range.
    Install,
    /// The adoption leaves the running application state untouched, so the
    /// payload must not replace rows this member has already committed or
    /// verified - UFS replay would execute another history's operations.
    Adopt,
}

/// Why a snapshot's owed payload could not supply its whole range.
pub(crate) enum OwedPayloadProblem {
    /// The payload contradicts the history its snapshot claims. Nothing was
    /// written, and the payload must not be re-read in install mode either: an
    /// install cannot see the committed evidence the adoption refused it for.
    Rejected(String),
    /// The payload is missing, damaged or truncated after `restored`; the
    /// pages read before the cut are kept.
    Unusable(String),
    /// The validation pass could not read the payload past `restored`: the
    /// bytes beyond it were never checked but may still sit in the file. A
    /// restart re-reads whatever stays beside the registered checkpoint in
    /// install mode, where the evidence that would judge those bytes is
    /// already gone, so the file must be dropped before that evidence is
    /// cleared (or before the copy is registered).
    Unverified(String),
}

impl OwedPayloadProblem {
    fn message(&self) -> &str {
        match self {
            OwedPayloadProblem::Rejected(reason)
            | OwedPayloadProblem::Unusable(reason)
            | OwedPayloadProblem::Unverified(reason) => reason,
        }
    }
}

/// The file read boundary of [`PeerStorage::restore_owed_payload_with`]:
/// yields the payload page by page, once per validation and write pass.
pub(crate) type OwedPayloadReader<'a> =
    dyn FnMut(&mut dyn FnMut(&[Entry]) -> RaftResult<()>) -> RaftResult<u64> + 'a;

impl<A, B> PeerStorage<A, B>
where
    A: LogStorage,
    B: AppStorage,
{
    pub fn new(
        rt: Arc<Runtime>,
        id: u64,
        log_store: A,
        app_store: B,
        client: RaftClient,
        conf: &JournalConf,
    ) -> Self {
        let executor = GroupExecutor::new("raft-job-executor", conf.worker_threads, 10);
        // Share the store's lock when it has one: the application layer that
        // collects a creation's evidence and registers it holds the same
        // critical section as adoptions and installs.
        let snapshot_install_lock = log_store
            .snapshot_install_lock()
            .unwrap_or_else(|| Arc::new(Mutex::new(())));
        // Likewise the pin registry: the application layer that creates and
        // purges checkpoints must see the pins installs take.
        let snapshot_pins = log_store
            .snapshot_pins()
            .unwrap_or_else(|| Arc::new(Mutex::new(SnapshotPins::default())));

        Self {
            rt,
            id,
            log_store,
            app_store,
            conf: conf.clone(),
            executor: Arc::new(executor),
            snap_state: Arc::new(Mutex::new(SnapshotState::Relax)),
            adoption_in_flight: AdoptionSlots::default(),
            snapshot_install_lock,
            snapshot_pins,
            #[cfg(test)]
            adoption_gate: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            recovery_scan_gate: Arc::new(Mutex::new(None)),
            client,
        }
    }

    pub fn append(&self, entries: &[Entry]) -> RaftResult<()> {
        crate::fault_point! {
            sync,
            name: "raft.storage.before_append",
            description: "Before raft log entries are persisted",
            context: {"node" => self.id as i64, "entries" => entries.len() as i64},
        }
        let result = self.log_store.append(entries);
        crate::fault_point! {
            sync,
            name: "raft.storage.after_append",
            description: "After raft log entries are persisted",
            context: {"node" => self.id as i64, "entries" => entries.len() as i64},
        }
        result
    }

    pub fn set_entries(&self, entries: &[Entry]) -> RaftResult<()> {
        self.log_store.set_entries(entries)
    }

    pub fn get_fsm_state(&self) -> FsmState {
        self.app_store.get_fsm_state()
    }

    pub fn get_applied(&self) -> u64 {
        self.get_fsm_state().applied.index
    }

    pub fn set_hard_state(&self, hard_state: &HardState) -> RaftResult<()> {
        crate::fault_point! {
            sync,
            name: "raft.storage.before_hard_state",
            description: "Before term/vote/commit are persisted",
            context: {
                "node" => self.id as i64,
                "term" => hard_state.term as i64,
                "commit" => hard_state.commit as i64,
            },
        }
        self.log_store.set_hard_state(hard_state)?;
        crate::fault_point! {
            sync,
            name: "raft.storage.after_hard_state",
            description: "After term/vote/commit are persisted",
            context: {
                "node" => self.id as i64,
                "term" => hard_state.term as i64,
                "commit" => hard_state.commit as i64,
            },
        }
        self.app_store.hard_state_changed(hard_state);
        Ok(())
    }

    pub fn set_hard_state_commit(&self, commit: u64) -> RaftResult<()> {
        crate::fault_point! {
            sync,
            name: "raft.storage.before_commit",
            description: "Before an advanced commit index is persisted",
            context: {"node" => self.id as i64, "commit" => commit as i64},
        }
        let hard_state = self.log_store.set_hard_state_commit(commit)?;
        crate::fault_point! {
            sync,
            name: "raft.storage.after_commit",
            description: "After an advanced commit index is persisted",
            context: {"node" => self.id as i64, "commit" => commit as i64},
        }
        self.app_store.hard_state_changed(&hard_state);
        Ok(())
    }

    pub fn set_conf_state(&self, conf_state: &ConfState) -> RaftResult<()> {
        self.log_store.set_conf_state(conf_state)
    }

    pub fn recovery_state(&self) -> RaftResult<Option<u64>> {
        self.log_store.recovery_state()
    }

    pub fn set_recovery_state(&self, state: Option<u64>) -> RaftResult<()> {
        self.log_store.set_recovery_state(state)
    }

    pub async fn apply_propose(&self, wait: bool, apply_msg: ApplyMsg) -> RaftResult<()> {
        crate::fault_point! {
            async,
            name: "raft.storage.before_apply_dispatch",
            description: "Before a committed entry is handed to the apply worker",
            context: {"node" => self.id as i64, "wait" => wait},
        }
        let result = self.app_store.apply(wait, apply_msg).await;
        crate::fault_point! {
            async,
            name: "raft.storage.after_apply_dispatch",
            description: "After a committed entry was handed to the apply worker",
            context: {"node" => self.id as i64, "wait" => wait},
        }
        result
    }

    /// Scan log entries in [low, high). Used to get committed-but-not-applied entries for replay.
    pub fn scan_entries(&self, low: u64, high: u64) -> RaftResult<Vec<Entry>> {
        self.log_store.scan_entries(low, high)
    }

    fn check_snapshot_state(&self) -> SnapshotState {
        let (snap_state, failed) = {
            let mut state = self.snap_state.lock().unwrap();
            let mut failed = None;

            match &*state {
                SnapshotState::Relax => {
                    // pass
                }

                SnapshotState::Generating(st) => match st.state() {
                    JobState::Cancelled | JobState::Finished => {
                        *state = SnapshotState::Relax;
                    }

                    // The generation job reports nothing back to the driver, so a
                    // failure is terminal. It is raised after the lock is released
                    // to keep the snapshot state usable while the node unwinds.
                    JobState::Failed => failed = Some("snap generating"),
                    _ => {}
                },

                SnapshotState::Applying(st) => {
                    let finish = matches!(
                        st.state(),
                        JobState::Cancelled | JobState::Finished | JobState::Failed
                    );

                    if finish {
                        *state = SnapshotState::Relax;
                    }
                }
            }

            (state.clone(), failed)
        };

        if let Some(reason) = failed {
            panic!("{}", reason);
        }

        snap_state
    }

    // Is it possible to create a snapshot currently?
    // The previous snapshot is being created and the storage is applying the snapshot, so the snapshot cannot be created at present.
    pub fn can_generate_snapshot(&self) -> bool {
        // Snapshot cannot be created during application.
        match self.check_snapshot_state() {
            SnapshotState::Relax => true,
            SnapshotState::Generating(_) => false,
            SnapshotState::Applying(_) => false,
        }
    }

    pub fn is_snapshot_applying(&self) -> bool {
        match self.check_snapshot_state() {
            SnapshotState::Relax => false,
            SnapshotState::Generating(_) => false,
            SnapshotState::Applying(_) => true,
        }
    }

    pub async fn role_change(&self, role: StateRole) -> RaftResult<()> {
        self.app_store.role_change(role).await
    }

    pub fn gen_apply_snapshot_job(
        &self,
        mut snapshot: Snapshot,
    ) -> RaftResult<oneshot::Receiver<RaftResult<()>>> {
        if self.is_snapshot_applying() {
            return err_box!("Currently applying snapshot");
        }

        let job_ctl = JobCtl::new();
        let mut snap_state = self.snap_state.lock().unwrap();
        *snap_state = SnapshotState::Applying(job_ctl.clone());

        let ps = self.clone();
        let job = move || {
            let data = SnapshotData::decode(snapshot.get_data())?;
            let snapshot_id = data.snapshot_id;
            let _ = snapshot_id; // read only by fault-injection contexts
            let mut spend = TimeSpent::new();

            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.before_fetch",
                description: "Before a follower downloads a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }
            let selected_dir = data.data_dir();
            let fetcher = ps.create_fetcher(data)?;

            let mut data = ps.rt.block_on(fetcher.fetch())?;
            data.node_id = ps.id;
            let download_ms = spend.used_ms();
            spend.reset();
            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.after_fetch",
                description: "After a follower downloaded a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }

            snapshot.data = data.encode_to_vec();
            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.before_log_apply",
                description: "Before the raft log store installs a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }
            // The snapshot's checkpoint is at `applied`, but the UFS replayer
            // still owes `(ufs_applied, applied]`. A remote receiver never had
            // those entries, so the snapshot carries them; restore them below
            // `first_index` before the application state is installed. The
            // install runs under the adoption lock: the payload rows and the
            // verified record it rewrites must not interleave with an
            // adoption's. The snapshot is registered by then and a failed job
            // stops the node, so a range that cannot be restored is reported,
            // not returned.
            match ps.install_snapshot_payload(snapshot, &data, &selected_dir) {
                Ok(()) => {}
                Err(e) if e.is_snapshot_out_of_date() => {
                    warn!("{}, skip apply; local state is already newer", e);
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.after_log_apply",
                description: "After the raft log store installed a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }

            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.before_app_apply",
                description: "Before the metadata store applies a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }
            let applied = ps.rt.block_on(ps.app_store.apply_snapshot(data.clone()));
            ps.release_checkpoint_pin(&data.data_dir());
            applied?;
            crate::fault_point! {
                sync,
                name: "raft.snapshot.install.after_app_apply",
                description: "After the metadata store applied a snapshot",
                context: {"node" => ps.id as i64, "snapshot_id" => snapshot_id as i64},
            }
            let apply_ms = spend.used_ms();

            info!(
                "Apply snapshot, snap_data: {:?}, download used {} ms, apply used {} ms",
                data, download_ms, apply_ms
            );

            Ok::<(), RaftError>(())
        };

        self.spawn_job(job, job_ctl)
    }

    /// Whether the local log reads `(from, to]` as a single history:
    /// contiguous, non-decreasing in term and, when `ending_term` is given,
    /// ending at an entry carrying it. Pages the scan so an empty log does not
    /// allocate the whole backlog just to discover it is missing.
    fn owed_range_reads_as_one_history(
        &self,
        from: u64,
        to: u64,
        ending_term: Option<u64>,
    ) -> RaftResult<bool> {
        let mut low = from + 1;
        let mut previous = 0u64;
        while low <= to {
            let high = (low + OWED_ENTRIES_PAGE as u64).min(to + 1);
            let entries = self.scan_entries(low, high)?;
            let contiguous = entries.len() as u64 == high - low
                && entries
                    .iter()
                    .enumerate()
                    .all(|(offset, entry)| entry.index == low + offset as u64);
            if !contiguous {
                return Ok(false);
            }
            // Terms grow along a history: a decrease - inside a page or across
            // a page boundary - marks two histories spliced together by an
            // overwrite that did not retire its suffix, even when both ends
            // claim terms this snapshot applied.
            for entry in &entries {
                if entry.term < previous {
                    return Ok(false);
                }
                previous = entry.term;
            }
            // An entry is identified by (index, term), and a member is sent a
            // snapshot because its log stops matching the leader's below the
            // leader's first index. Matching indexes alone are therefore no
            // evidence: a stale tail from another term has them too. If the
            // last entry matches the snapshot's (index, term), the log matching
            // property makes every earlier entry match as well.
            if let Some(term) = ending_term {
                if high == to + 1 && entries.last().is_some_and(|last| last.term != term) {
                    return Ok(false);
                }
            }
            low = high;
        }
        Ok(true)
    }

    /// Whether the row behind `verified` continues a history ending at
    /// `join_term` without a term decrease. The join point is the one index
    /// `owed_range_reads_as_one_history` never visits - it starts at the
    /// prefix end - so a payload prefix and a recorded suffix can each read
    /// as sound and still splice two histories at the boundary. `None` when
    /// the row is not held: a compacted-away join cannot contradict a
    /// payload, it only forbids merging the suffix.
    fn owed_join_reads_as_continued(
        &self,
        verified: u64,
        join_term: u64,
    ) -> RaftResult<Option<bool>> {
        Ok(self
            .scan_entries(verified + 1, verified + 2)?
            .first()
            .map(|row| row.term >= join_term))
    }

    /// Whether the local log already holds the committed `(from, to]` range a
    /// snapshot owes. The record must belong to this snapshot - identity by
    /// applied (index, term) - with coverage starting no later than `from`:
    /// the same checkpoint can be reinstalled after its UFS watermark
    /// advanced, and the rows an earlier copy verified are still this
    /// snapshot's history. The applicable subrange must read as a single
    /// history ending at the snapshot's applied term, and the record is
    /// normalized to the watermark the range is now owed at.
    fn local_owed_range_is_readable(&self, from: u64, to: u64, to_term: u64) -> RaftResult<bool> {
        // Rows written by a version that did not record its verified range
        // cannot be attributed to this snapshot: a legacy install may have
        // left a foreign prefix in place, and an appended continuation can be
        // contiguous and non-decreasing over it. Terms alone cannot tell two
        // histories apart, so a range that was never verified is never served.
        let Some(record) = self.log_store.verified_owed_range()? else {
            return Ok(false);
        };
        if record.snapshot_index != to
            || record.snapshot_term != to_term
            || record.from > from
            || record.covered_to < to
        {
            return Ok(false);
        }
        if !self.owed_range_reads_as_one_history(from, to, Some(to_term))? {
            return Ok(false);
        }
        if record.from != from {
            self.log_store
                .set_verified_owed_range(VerifiedOwedRange { from, ..record })?;
        }
        Ok(true)
    }

    /// Keep the rows a previous install or adoption of this very snapshot
    /// verified before it was interrupted. The record must belong to this
    /// snapshot - same identity (applied index and term) - cover a strict
    /// prefix of the owed range (starting at or below this watermark, ending
    /// below the owed end), and the applicable subrange must still read as
    /// one history. Returns the prefix end when the record names one. A
    /// record whose covered end is a prefix is exactly what a partial payload
    /// produces, so its identity is the only thing separating it from a
    /// record another snapshot published; its watermark may lie below this
    /// install's, because a reinstall of the same checkpoint at an advanced
    /// watermark still owes the rows the earlier copy verified.
    fn verified_prefix_end(
        &self,
        owed_from: u64,
        owed_to: u64,
        data: &SnapshotData,
    ) -> RaftResult<Option<u64>> {
        let Some(record) = self.log_store.verified_owed_range()? else {
            return Ok(None);
        };
        if record.snapshot_index != owed_to
            || record.snapshot_term != data.fsm_state.applied.term
            || record.from > owed_from
            || record.covered_to <= owed_from
            || record.covered_to >= owed_to
            || !self.owed_range_reads_as_one_history(owed_from, record.covered_to, None)?
        {
            return Ok(None);
        }
        if record.from != owed_from {
            self.log_store.set_verified_owed_range(VerifiedOwedRange {
                from: owed_from,
                ..record
            })?;
        }
        Ok(Some(record.covered_to))
    }

    /// The coverage that a published record of this very checkpoint and the
    /// verified payload prefix form when they continue one history: the
    /// record starts at or below the prefix end and covers beyond it, the
    /// join row does not decrease its term, and the suffix still reads as
    /// one history ending at the applied term. Read-only: both the
    /// pre-quarantine publication and the post-quarantine merge consume it.
    fn joinable_record_coverage(
        &self,
        verified: u64,
        owed_from: u64,
        owed_to: u64,
        ufs_applied_term: u64,
        applied_term: u64,
    ) -> RaftResult<Option<u64>> {
        let Some(record) = self.log_store.verified_owed_range()? else {
            return Ok(None);
        };
        if record.snapshot_index != owed_to
            || record.snapshot_term != applied_term
            || record.from > verified
            || record.covered_to <= verified
        {
            return Ok(None);
        }
        let merged_to = record.covered_to.min(owed_to);
        let ending_term = if merged_to == owed_to {
            Some(applied_term)
        } else {
            None
        };
        let join_term = if verified == owed_from {
            Some(ufs_applied_term)
        } else {
            self.scan_entries(verified, verified + 1)?
                .first()
                .map(|entry| entry.term)
        };
        let joined = match join_term {
            Some(term) => matches!(
                self.owed_join_reads_as_continued(verified, term)?,
                Some(true)
            ),
            None => false,
        };
        if !joined || !self.owed_range_reads_as_one_history(verified, merged_to, ending_term)? {
            return Ok(None);
        }
        Ok(Some(merged_to))
    }

    /// Restore the owed entries an adopted snapshot's own payload carries and
    /// return the range to record with the registration. Only the payload the
    /// checkpoint was fetched with is evidence: the adopter's log is not,
    /// since a member adopts precisely because its own history diverged. The
    /// payload's rows are persisted before the record publishes, so the
    /// recorded coverage is backed by what is on disk - a record that vouched
    /// for rows this member never stored would let a later payload-free
    /// install serve a diverged tail. A structurally truncated payload
    /// restores and records the prefix it verified; a payload contradicting
    /// the committed history is rejected whole.
    fn adopt_owed_entries(&self, data: &mut SnapshotData) -> RaftResult<Option<VerifiedOwedRange>> {
        if data.files_data.is_none() {
            return Ok(None);
        }
        let owed_from = data.fsm_state.ufs_applied.index;
        let owed_to = data.fsm_state.applied.index;
        let record = |covered_to| VerifiedOwedRange {
            from: owed_from,
            covered_to,
            snapshot_index: owed_to,
            snapshot_term: data.fsm_state.applied.term,
        };
        if owed_from >= owed_to {
            return Ok(Some(record(owed_to)));
        }

        let dir = data.data_dir();
        if !RaftUtils::owed_entries_file_exists(&dir)? {
            return Ok(None);
        }
        let (verified, problem) = self.restore_owed_payload(
            &dir,
            owed_from,
            data.fsm_state.ufs_applied.term,
            owed_to,
            data.fsm_state.applied.term,
            OwedRestoreMode::Adopt,
        )?;
        if let Some(problem) = problem {
            warn!(
                "adopted snapshot {} carries an unusable {}: {}; its verified range stops at {}",
                data.snapshot_id,
                OWED_ENTRIES_FILE,
                problem.message(),
                verified
            );
            if matches!(
                problem,
                OwedPayloadProblem::Rejected(_) | OwedPayloadProblem::Unverified(_)
            ) {
                // The payload was refused for contradicting history this
                // member holds, or its unread tail was never checked against
                // that history. Left beside the registered snapshot, the next
                // startup would revalidate it in install mode - which cannot
                // see committed-row evidence - and publish the very rows the
                // adoption refused. Registration must therefore not proceed
                // unless the file is gone durably, and the manifest published
                // with the registration must stop listing it: a follower
                // downloads every listed file and would fail on the missing
                // one.
                let payload = RaftUtils::owed_entries_path(&dir);
                if let Err(e) = std::fs::remove_file(&payload) {
                    return err_box!(
                        "remove unaccepted owed payload {}: {}",
                        payload.display(),
                        e
                    );
                }
                if let Err(e) = std::fs::File::open(&dir).and_then(|d| d.sync_all()) {
                    return err_box!(
                        "sync snapshot dir {} after removing the unaccepted owed payload: {}",
                        dir,
                        e
                    );
                }
                if let Some(files) = data.files_data.as_mut() {
                    files.files.retain(|file| file.path != OWED_ENTRIES_FILE);
                }
            }
        }
        if verified > owed_from {
            Ok(Some(record(verified)))
        } else {
            Ok(None)
        }
    }

    /// Retract a payload whose rows this member never accepted - one an
    /// installation rejected, or one whose unread tail was never checked:
    /// rewrite the registered copy of `data` without its manifest entry, then
    /// delete the file. The manifest is what a joining member downloads from -
    /// a follower never holds the verified rows or the commit that judged the
    /// payload, so its own install would accept the very rows this member
    /// refused. The manifest rewrite commits before the file disappears, so a
    /// crash in between leaves an unadvertised file, never an advertised
    /// missing one. Removal is fail-closed: the caller's fallback keeps only
    /// what the payload verified and shrinks the record, and the next install
    /// reads a surviving file straight from disk without consulting the
    /// manifest, so the unaccepted rows would pass validation against the
    /// cleared evidence. A copy that is not the registered snapshot serves
    /// nothing and is left alone.
    fn quarantine_unaccepted_payload(&self, data: &SnapshotData, dir: &str) -> RaftResult<()> {
        let mut pruned = data.clone();
        let Some(files) = pruned.files_data.as_mut() else {
            return Ok(());
        };
        files.files.retain(|file| file.path != OWED_ENTRIES_FILE);
        let registered = match self.log_store.latest_snapshot()? {
            Some(snapshot) => SnapshotData::decode(snapshot.data.as_ref())
                .map(|registered| registered.snapshot_id == data.snapshot_id)
                .unwrap_or(false),
            None => false,
        };
        if registered {
            self.log_store
                .replace_snapshot_data_with_verified(pruned, None)?;
        }
        let payload = RaftUtils::owed_entries_path(dir);
        // Attempt the removal directly: an earlier install's quarantine can
        // already have unlinked the file before its directory sync failed, and
        // the sync below is what makes that earlier removal durable. `NotFound`
        // is therefore success, but any other failure propagates - a surviving
        // file beside the cleared evidence is exactly what the caller's
        // ordering exists to prevent.
        match std::fs::remove_file(&payload) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return err_box!(
                    "remove unaccepted owed payload {}: {}",
                    payload.display(),
                    e
                );
            }
        }
        // The unlink must be durable before the caller deletes its evidence,
        // whether this call or an earlier unsynced one performed it.
        if let Err(e) = std::fs::File::open(dir).and_then(|d| d.sync_all()) {
            return err_box!(
                "sync snapshot dir {} after removing the unaccepted owed payload: {}",
                dir,
                e
            );
        }
        Ok(())
    }

    /// Write `entries` below `first_index` unless the log store already holds
    /// exactly them. An entry is identified by (index, term), so a member
    /// reinstalling its own snapshot (every restart and every step-down) only
    /// reads the range instead of rewriting the whole UFS backlog.
    ///
    /// The check cannot be an index probe: a member is sent a snapshot because
    /// its log stops matching the leader's below the leader's first index,
    /// which is at most `applied + 1`. Such a member never holds the committed
    /// entry at `applied`; whatever it has up to there is a stale tail the
    /// payload has to replace.
    fn put_covered_entries_unless_held(&self, entries: &[Entry]) -> RaftResult<()> {
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return Ok(());
        };
        let same = match self.scan_entries(first.index, last.index + 1) {
            Ok(held) => {
                held.len() == entries.len()
                    && held
                        .iter()
                        .zip(entries)
                        .all(|(held, owed)| held.index == owed.index && held.term == owed.term)
            }
            // A range that cannot be read is not held: write the page, as an
            // install without this check would.
            Err(_) => false,
        };
        if same {
            return Ok(());
        }
        self.log_store.put_covered_entries(entries)
    }

    /// Whether any payload entry disagrees with a row this member must keep:
    /// a row it already verified for this very snapshot, a row a published
    /// record verified (adoptions only - an installation replaces history),
    /// or a committed entry at or below the local commit. Every window is
    /// compared against one scan of the held page: under full coverage a page
    /// lies inside all of them, and re-reading the same rows once per check
    /// while the shared installation lock is held buys no safety.
    fn held_evidence_conflict(
        &self,
        entries: &[Entry],
        verified: Option<&VerifiedOwedRange>,
        adopted: Option<&VerifiedOwedRange>,
        commit: Option<u64>,
    ) -> RaftResult<Option<String>> {
        let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
            return Ok(None);
        };
        let mut high = first.index;
        if let Some(record) = verified {
            high = high.max(record.covered_to + 1);
        }
        if let Some(record) = adopted {
            high = high.max(record.covered_to + 1);
        }
        if let Some(commit) = commit {
            high = high.max(commit + 1);
        }
        high = high.min(last.index + 1);
        if high <= first.index {
            return Ok(None);
        }
        let held: HashMap<u64, u64> = self
            .scan_entries(first.index, high)?
            .into_iter()
            .map(|entry| (entry.index, entry.term))
            .collect();
        let conflict = |low: u64, high: u64| {
            entries
                .iter()
                .filter(|entry| entry.index >= low && entry.index < high)
                .find_map(|entry| {
                    held.get(&entry.index)
                        .filter(|term| **term != entry.term)
                        .map(|term| (entry.index, entry.term, *term))
                })
        };
        // Rows restored from this very snapshot's own evidence are committed
        // history whatever UFS watermark published the record: an entry is
        // identified by (index, term), and the applied history is unique.
        if let Some(record) = verified {
            if conflict(record.from + 1, record.covered_to + 1).is_some() {
                return Ok(Some(format!(
                    "a term at or below index {} contradicts the rows already verified for \
                     this snapshot",
                    entries
                        .last()
                        .map(|entry| entry.index)
                        .unwrap_or(first.index)
                )));
            }
        }
        if let Some(record) = adopted {
            if let Some((index, owed, held)) = conflict(record.from + 1, record.covered_to + 1) {
                return Ok(Some(format!(
                    "term {} at index {} contradicts the term {} its rows were verified \
                     with for snapshot ({}, {})",
                    owed, index, held, record.snapshot_index, record.snapshot_term
                )));
            }
        }
        if let Some(commit) = commit {
            if let Some((index, owed, held)) = conflict(first.index, commit + 1) {
                return Ok(Some(format!(
                    "term {} at index {} contradicts the term {} of the entry committed there",
                    owed, index, held
                )));
            }
        }
        Ok(None)
    }

    /// Copy `(owed_from, owed_to]` from the snapshot payload in `dir` into the
    /// log store. Returns the last index the payload verified and, when it
    /// could not supply the whole range, why; a structurally truncated payload
    /// keeps the pages read before the cut, so UFS replay still gets the
    /// prefix. `Err` is a log store failure.
    ///
    /// The payload is validated against the history its snapshot claims: terms
    /// must never decrease, never exceed the applied term, and the entry at
    /// `owed_to` must carry the applied term exactly, because the applied term
    /// is the term of the last applied entry. A payload violating any of these
    /// is not a committed history of this checkpoint, and writing it would let
    /// UFS replay execute foreign operations - on an adoption the divergent
    /// rows would even overwrite committed entries. The whole payload is
    /// validated before a single row is written: a semantic failure in a later
    /// page must not leave earlier pages behind as verified coverage. Only a
    /// structural truncation - a short or unreadable file - keeps its prefix.
    ///
    /// Rows this member already verified for this very snapshot are committed
    /// history too: a payload that disagrees with them is rejected rather
    /// than allowed to replace them.
    fn restore_owed_payload(
        &self,
        dir: &str,
        owed_from: u64,
        owed_from_term: u64,
        owed_to: u64,
        applied_term: u64,
        mode: OwedRestoreMode,
    ) -> RaftResult<(u64, Option<OwedPayloadProblem>)> {
        self.restore_owed_payload_with(
            owed_from,
            owed_from_term,
            owed_to,
            applied_term,
            mode,
            &mut |apply| RaftUtils::read_owed_entries(dir, apply),
        )
    }

    /// [`Self::restore_owed_payload`] with the file read boundary injected:
    /// `read_payload` yields the payload page by page and is called once per
    /// validation/write pass. Production passes [`RaftUtils::read_owed_entries`];
    /// the seam exists so a regression can reproduce a transient failure of
    /// the validation pass.
    pub(crate) fn restore_owed_payload_with(
        &self,
        owed_from: u64,
        owed_from_term: u64,
        owed_to: u64,
        applied_term: u64,
        mode: OwedRestoreMode,
        read_payload: &mut OwedPayloadReader<'_>,
    ) -> RaftResult<(u64, Option<OwedPayloadProblem>)> {
        // Rows covered by the record of this very snapshot are verified
        // evidence whatever UFS watermark published it: the same checkpoint
        // reinstalled after its watermark advanced still owes the rows an
        // earlier copy verified, and a payload contradicting them describes a
        // foreign history. Rows outside its coverage are a stale tail an
        // install replaces.
        let published = self.log_store.verified_owed_range()?;
        let verified = published.filter(|record| {
            record.snapshot_index == owed_to && record.snapshot_term == applied_term
        });
        let commit = match mode {
            OwedRestoreMode::Adopt => Some(self.log_store.hard_state()?.commit),
            OwedRestoreMode::Install => None,
        };
        let adopted = match mode {
            OwedRestoreMode::Adopt => published.as_ref(),
            OwedRestoreMode::Install => None,
        };

        // The UFS watermark term is the term of the row at that index in this
        // checkpoint's own history. Any evidence this member already holds
        // about that index - the verified coverage of a published record (the
        // incoming checkpoint's or another one's) or a locally committed row -
        // fixes what the log holds there, so a watermark that disagrees
        // describes a foreign history: the payload would start from the
        // watermark term while the row behind it keeps the recorded one, a
        // splice the per-entry windows cannot see when no payload row overlaps
        // them. Reject it whole, before any row is written. An adoption is
        // where this can surface - an installation deletes the rows at and
        // below its watermark first - so only a row still held can contradict
        // the watermark.
        let watermark_row_is_evidence = published
            .as_ref()
            .is_some_and(|record| record.from < owed_from && record.covered_to >= owed_from)
            || commit.is_some_and(|commit| owed_from <= commit);
        if watermark_row_is_evidence {
            if let Some(row) = self.scan_entries(owed_from, owed_from + 1)?.first() {
                if row.term != owed_from_term {
                    return Ok((
                        owed_from,
                        Some(OwedPayloadProblem::Rejected(format!(
                            "it was rejected before any row was written: its UFS watermark \
                             term {} at index {} contradicts the term {} the evidence held \
                             there carries",
                            owed_from_term, owed_from, row.term
                        ))),
                    ));
                }
            }
        }

        // First pass: validate the whole payload without writing anything.
        // The history starts at the UFS watermark: its entry is part of the
        // snapshot's own log, so no entry after it can carry a lower term.
        let mut previous_term = owed_from_term;
        let mut next = owed_from + 1;
        let mut rejection: Option<String> = None;
        let mut store_error = None;
        let read = read_payload(&mut |entries: &[Entry]| {
            for entry in entries {
                let reason = if entry.index != next || entry.index > owed_to {
                    Some(format!(
                        "index {} where {} was expected in a range ending at {}",
                        entry.index, next, owed_to
                    ))
                } else if entry.term < previous_term || entry.term > applied_term {
                    Some(format!(
                        "term {} at index {} where a history ending at term {} was expected",
                        entry.term, entry.index, applied_term
                    ))
                } else if entry.index == owed_to && entry.term != applied_term {
                    Some(format!(
                        "term {} at index {} where the applied term {} was expected",
                        entry.term, entry.index, applied_term
                    ))
                } else {
                    None
                };
                if let Some(reason) = reason {
                    rejection = Some(reason.clone());
                    return err_box!("{}", reason);
                }
                previous_term = entry.term;
                next += 1;
            }
            match self.held_evidence_conflict(entries, verified.as_ref(), adopted, commit) {
                Ok(Some(reason)) => {
                    rejection = Some(reason.clone());
                    return err_box!("{}", reason);
                }
                Ok(None) => {}
                Err(e) => {
                    store_error = Some(e);
                    return err_box!("the log store failed");
                }
            }
            Ok(())
        });
        if let Some(e) = store_error {
            return Err(e);
        }
        if let Some(reason) = rejection {
            return Ok((
                owed_from,
                Some(OwedPayloadProblem::Rejected(format!(
                    "it was rejected before any row was written: {}",
                    reason
                ))),
            ));
        }

        // The last index whose entry passed every validation check. A
        // transient read failure can stop the validation pass early while the
        // write pass - reading the same file again - gets past the failure:
        // whatever lies beyond this bound was never checked and must not reach
        // the log, or unchecked terms would be recorded as verified coverage.
        let validated_to = next - 1;

        // The payload may be completed by the published record of this very
        // checkpoint (the merge in `restore_owed_entries`): the two halves
        // meet at `validated_to`. Each half is validated on its own, but the
        // join is not - a payload ending at a higher term than the record's
        // first row behind it would publish one history out of two that
        // cannot be joined. A partial record reaches no further than its own
        // covered end, so the check runs whenever that record covers rows
        // beyond the payload prefix, not only when it spans the whole owed
        // range. The join is checked here, before any row is written, and a
        // payload that cannot join is rejected whole, like any other
        // contradiction with recorded evidence. A join row that is no longer
        // held (zero-retention compaction) cannot contradict the payload; it
        // only prevents the merge below.
        //
        // An adoption's log is exactly where another checkpoint's verified
        // rows can sit behind a truncated payload: the adoption proves it is
        // eligible for the snapshot, not that the rows above its payload agree
        // with it. Any published coverage - whatever checkpoint it names - or
        // a committed row behind the payload pins the record's first row, so
        // the join must be checked against that evidence too, or a term
        // decrease at the boundary would be recorded as one continuous
        // verified range. An installation replaces the tail instead, and its
        // watermark row is compared before any row is deleted; only an
        // adoption can splice onto rows it merely competes with.
        let continues_record = verified.as_ref().is_some_and(|record| {
            record.from <= validated_to
                && record.covered_to > validated_to
                && validated_to < owed_to
        });
        let continues_other_evidence = mode == OwedRestoreMode::Adopt
            && validated_to < owed_to
            && (adopted.is_some_and(|record| {
                record.from <= validated_to && record.covered_to > validated_to
            }) || commit.is_some_and(|commit| validated_to < commit));
        if (continues_record || continues_other_evidence)
            && matches!(
                self.owed_join_reads_as_continued(validated_to, previous_term)?,
                Some(false)
            )
        {
            return Ok((
                owed_from,
                Some(OwedPayloadProblem::Rejected(format!(
                    "it was rejected before any row was written: its term {} at index \
                     {} exceeds the term of the verified row behind it",
                    previous_term, validated_to
                ))),
            ));
        }

        // Second pass: write the pages the first pass validated. A structural
        // stop leaves the pages read before it restored.
        let mut restored = owed_from;
        let mut store_error = None;
        let mut stopped = false;
        let write = read_payload(&mut |entries: &[Entry]| {
            let keep = entries.partition_point(|entry| entry.index <= validated_to);
            let beyond = keep < entries.len();
            let entries = &entries[..keep];
            if !entries.is_empty() {
                if let Err(e) = self.put_covered_entries_unless_held(entries) {
                    store_error = Some(e);
                    return err_box!("the log store failed");
                }
                restored = entries.last().map(|entry| entry.index).unwrap_or(restored);
            }
            if beyond {
                // Everything past `validated_to` was never checked. Stop the
                // reader instead of decoding the rest of the payload under
                // the install lock; the end of the validated prefix is the
                // end of what this pass has any use for.
                stopped = true;
                return err_box!("the validated prefix ended");
            }
            Ok(())
        });
        if let Some(e) = store_error {
            return Err(e);
        }

        let unusable = match (read, write) {
            // The validation pass stopped on a read error: the bytes beyond
            // `restored` were never checked but may still sit in the file.
            (Err(e), _) => Some(OwedPayloadProblem::Unverified(format!(
                "its {} could not be read past index {}: {}",
                OWED_ENTRIES_FILE, restored, e
            ))),
            // A write-pass failure after a full validation pass leaves a file
            // that is checked entirely: only the restore is partial.
            (Ok(_), Err(e)) if !stopped => Some(OwedPayloadProblem::Unusable(format!(
                "its {} is unusable after index {}: {}",
                OWED_ENTRIES_FILE, restored, e
            ))),
            (Ok(_), _) if restored != owed_to => Some(OwedPayloadProblem::Unusable(format!(
                "its {} ends at index {}",
                OWED_ENTRIES_FILE, restored
            ))),
            (Ok(_), _) => None,
        };
        Ok((restored, unusable))
    }

    /// Restore the journal entries a snapshot covers but that are still owed to
    /// the UFS replayer. They live in the snapshot payload rather than the log
    /// store because a member that downloads a snapshot never had them, and
    /// without them `UfsLoader` reports a gap and compaction stays pinned at
    /// `ufs_applied` forever.
    ///
    /// Returns whether this member holds the whole range afterwards. A range
    /// that cannot be restored (a snapshot from a version without the payload,
    /// a damaged payload) does not fail the install: every install path takes
    /// the member down when it fails (startup does not finish, a step-down or
    /// a runtime install stops the node with the snapshot already registered),
    /// and it stays down on every restart. Whatever the payload verified is
    /// kept; the unverified remainder is removed so the log store cannot serve
    /// a stale tail from another term to the UFS replayer. The hole itself
    /// only matters if this member leads before the range is replayed
    /// elsewhere, and the UFS replayer reports exactly that gap. Only a log
    /// store failure is an error.
    pub fn restore_owed_entries(&self, data: &SnapshotData) -> RaftResult<bool> {
        let owed_from = data.fsm_state.ufs_applied.index;
        let owed_to = data.fsm_state.applied.index;

        // In-memory application stores (test doubles) have no UFS replayer and
        // carry their state in `bytes_data`; only file snapshots can owe this
        // range.
        if data.files_data.is_none() {
            return Ok(true);
        }

        let covered = |covered_to| VerifiedOwedRange {
            from: owed_from,
            covered_to,
            snapshot_index: owed_to,
            snapshot_term: data.fsm_state.applied.term,
        };
        // Entries at or below the snapshot's UFS watermark can never be owed
        // again, and this install is the last moment they are attributable:
        // left in place they would satisfy a later snapshot's fallback probe
        // with a history that state has already replaced (a no-debt install is
        // the worst case, it otherwise leaves the whole covered range behind).
        if owed_from >= owed_to {
            self.log_store
                .delete_covered_entries(1, owed_from.min(owed_to) + 1)?;
            self.log_store.set_verified_owed_range(covered(owed_to))?;
            return Ok(true);
        }

        let dir = data.data_dir();
        let mut verified = owed_from;
        let unusable = if RaftUtils::owed_entries_file_exists(&dir)? {
            let (restored, problem) = self.restore_owed_payload(
                &dir,
                owed_from,
                data.fsm_state.ufs_applied.term,
                owed_to,
                data.fsm_state.applied.term,
                OwedRestoreMode::Install,
            )?;
            verified = restored;
            match problem {
                None => {
                    // The watermark deletion runs after the validation pass,
                    // not before: the row at the watermark is exactly the
                    // evidence another history's payload must join, and
                    // removing it first lets a payload starting below that
                    // row's term splice onto the missing boundary - a decrease
                    // the per-entry windows cannot see once no payload row
                    // overlaps them.
                    self.log_store.delete_covered_entries(1, owed_from + 1)?;
                    self.log_store.set_verified_owed_range(covered(owed_to))?;
                    info!(
                        "snapshot {} owes journal entries ({}, {}]; the log store holds them \
                         after restoring its {}",
                        data.snapshot_id, owed_from, owed_to, OWED_ENTRIES_FILE
                    );
                    return Ok(true);
                }
                Some(problem) => {
                    if matches!(
                        &problem,
                        OwedPayloadProblem::Rejected(_) | OwedPayloadProblem::Unverified(_)
                    ) {
                        // The rows the payload verified are on disk, but the
                        // record naming them would publish only at the end of
                        // the fallback chain below - after the quarantine has
                        // already removed the file. A crash in that window
                        // leaves the next startup with neither the payload nor
                        // a record: the prefix rows read as a stale tail and
                        // are deleted. Publish recoverable coverage before the
                        // removal, so any crash from here on leaves evidence
                        // (`verified_prefix_end`):
                        // - a record of this checkpoint that continues the
                        //   prefix publishes the joined coverage, exactly what
                        //   the merge below would;
                        // - a crossing record of this checkpoint (its coverage
                        //   includes the watermark row) is extended to the
                        //   prefix, keeping the row evidence a re-validation
                        //   of a surviving file needs;
                        // - any other crossing record stays untouched for that
                        //   same reason - it cannot vouch for the prefix, and
                        //   the fallback below publishes the prefix once the
                        //   removal is durable;
                        // - everything else is replaced by the verified prefix.
                        if verified > owed_from {
                            let record = self.log_store.verified_owed_range()?;
                            let same_checkpoint = record.as_ref().is_some_and(|r| {
                                r.snapshot_index == owed_to
                                    && r.snapshot_term == data.fsm_state.applied.term
                            });
                            let crossing = record
                                .as_ref()
                                .is_some_and(|r| r.from < owed_from && r.covered_to >= owed_from);
                            let joined = if same_checkpoint {
                                self.joinable_record_coverage(
                                    verified,
                                    owed_from,
                                    owed_to,
                                    data.fsm_state.ufs_applied.term,
                                    data.fsm_state.applied.term,
                                )?
                            } else {
                                None
                            };
                            let publication = match &record {
                                _ if joined.is_some() => Some(VerifiedOwedRange {
                                    from: if crossing {
                                        record.as_ref().unwrap().from
                                    } else {
                                        owed_from
                                    },
                                    covered_to: joined.unwrap(),
                                    snapshot_index: owed_to,
                                    snapshot_term: data.fsm_state.applied.term,
                                }),
                                None => Some(covered(verified)),
                                Some(r) if same_checkpoint && r.covered_to < verified => {
                                    if crossing {
                                        Some(VerifiedOwedRange {
                                            covered_to: verified,
                                            ..*r
                                        })
                                    } else {
                                        Some(covered(verified))
                                    }
                                }
                                Some(_) if same_checkpoint || crossing => None,
                                Some(_) => Some(covered(verified)),
                            };
                            if let Some(record) = publication {
                                self.log_store.set_verified_owed_range(record)?;
                            }
                        }
                        // The quarantine must complete before the covered
                        // rows are deleted: the watermark row is the evidence
                        // that rejected this payload (or would judge the tail
                        // it was never read through), and a restart re-reads
                        // a payload file whose removal failed. Deleting the
                        // evidence first would let the surviving file pass
                        // validation without it.
                        self.quarantine_unaccepted_payload(data, &dir)?;
                    }
                    self.log_store.delete_covered_entries(1, owed_from + 1)?;
                    problem.message().to_string()
                }
            }
        } else {
            // A missing payload may be the unlink a previous install's
            // quarantine performed before its directory sync failed: that
            // install aborted with the rows below still held, and only a
            // power loss can bring the file back. The watermark row among
            // them is the evidence that rejected it, so make the removal
            // durable before deleting the evidence - on a sync failure the
            // install must fail instead, keeping what a resurrected file
            // would have to be rejected against.
            if let Err(e) = std::fs::File::open(&dir).and_then(|d| d.sync_all()) {
                return err_box!(
                    "sync snapshot dir {} before dropping the rows a missing owed payload \
                     could reappear over: {}",
                    dir,
                    e
                );
            }
            self.log_store.delete_covered_entries(1, owed_from + 1)?;
            format!("it carries no {}", OWED_ENTRIES_FILE)
        };

        // A snapshot produced before this payload existed, or one whose payload
        // is damaged, is still complete when the log store kept the range
        // itself: `apply_snapshot` leaves covered entries on disk, so a member
        // reinstalling its own snapshot has them. Probe in pages;
        // `scan_entries` materializes the whole range otherwise.
        if self.local_owed_range_is_readable(owed_from, owed_to, data.fsm_state.applied.term)? {
            info!(
                "snapshot {} owes journal entries ({}, {}] and {}; the local log holds the range",
                data.snapshot_id, owed_from, owed_to, unusable
            );
            return Ok(true);
        }

        // The payload may verify a prefix of the range while the published
        // record of this very checkpoint holds the rest: a copy fetched at a
        // later watermark stopped at 8, the record covers (8, 12]. Treating
        // them as separate histories would delete rows the record already
        // verified and stall UFS replay at 9. They form one range when the
        // record continues the payload prefix without a term decrease at the
        // join and the combined suffix still reads as one history ending at
        // the applied term. A record that stops before the owed end merges
        // just the same: its rows are what a previous install of this
        // checkpoint verified, and only the coverage beyond it stays owed.
        // A join row that is no longer held cannot prove the suffix continues
        // the prefix, so the record is not merged either.
        if let Some(merged_to) = self.joinable_record_coverage(
            verified,
            owed_from,
            owed_to,
            data.fsm_state.ufs_applied.term,
            data.fsm_state.applied.term,
        )? {
            self.log_store.set_verified_owed_range(covered(merged_to))?;
            if merged_to == owed_to {
                info!(
                    "snapshot {} owes journal entries ({}, {}]; the payload prefix and the \
                     published record complete the range",
                    data.snapshot_id, owed_from, owed_to
                );
                return Ok(true);
            }
            self.log_store
                .delete_covered_entries(merged_to + 1, owed_to + 1)?;
            error!(
                "snapshot {} owes journal entries ({}, {}] to UFS replay, but {} and the \
                 local log holds only the merged range ({}, {}]; kept it and dropped the \
                 unverified remainder. If this member leads before another leader has \
                 replayed that range, UFS replay reports the missing entry and stalls \
                 there until leadership moves to a member that holds it",
                data.snapshot_id, owed_from, owed_to, unusable, owed_from, merged_to
            );
            return Ok(false);
        }

        // A previous install of this very snapshot may have verified only a
        // prefix of the range and recorded it; the later install without the
        // payload must keep those rows. The payload of this install may verify
        // even further - keep the larger prefix and record its end. Dropping
        // either part would discard what a snapshot has already accepted, and
        // UFS replay would stall at the first index of a range whose beginning
        // is still replayable.
        if let Some(prefix_to) = self.verified_prefix_end(owed_from, owed_to, data)? {
            let kept = verified.max(prefix_to);
            self.log_store
                .delete_covered_entries(kept + 1, owed_to + 1)?;
            if kept != prefix_to {
                self.log_store.set_verified_owed_range(covered(kept))?;
            }
            error!(
                "snapshot {} owes journal entries ({}, {}] to UFS replay, but {} and the local log \
                 holds only the verified prefix ({}, {}]; kept the prefix and dropped the \
                 unverified remainder. If this member leads before another leader has replayed \
                 that range, UFS replay reports the missing entry and stalls there until \
                 leadership moves to a member that holds it",
                data.snapshot_id, owed_from, owed_to, unusable, owed_from, kept
            );
            return Ok(false);
        }

        // The probe rejected the local range, so whatever it holds above the
        // verified prefix is a stale tail from another term. Remove it
        // durably: `UfsLoader::cycle` resolves entries by index alone, so a
        // tail left in place would let a promoted member replay foreign UFS
        // side effects instead of reporting the gap. The record shrinks to the
        // prefix the payload verified, so no later probe can name the tail.
        self.log_store
            .delete_covered_entries(verified + 1, owed_to + 1)?;
        self.log_store.set_verified_owed_range(covered(verified))?;
        error!(
            "snapshot {} owes journal entries ({}, {}] to UFS replay, but {} and the local log \
             does not hold the range; dropped the unverified entries and installing it anyway. \
             If this member leads before another leader has replayed that range, UFS replay \
             reports the missing entry and stalls there until leadership moves to a member that \
             holds it",
            data.snapshot_id, owed_from, owed_to, unusable
        );
        Ok(false)
    }

    pub fn gen_create_snapshot_job(&self) -> RaftResult<()> {
        if !self.can_generate_snapshot() {
            return err_box!("Currently creating snapshot");
        }

        let id = self.id;
        let log_store = self.log_store.clone();
        let app_store = self.app_store.clone();
        let rt = self.rt.clone();
        let client = self.client.clone();
        let snapshot_install_lock = self.snapshot_install_lock.clone();
        let pins = self.snapshot_pins.clone();

        let job_ctl = JobCtl::new();
        let mut snap_state = self.snap_state.lock().unwrap();
        *snap_state = SnapshotState::Generating(job_ctl.clone());

        let job = move || {
            let cost = TimeSpent::new();

            // The evidence the application layer collects describes the rows
            // on disk when it scans them, and this registration publishes it.
            // Serialize both with adoptions and installs: an adoption rewriting
            // the covered rows in between would leave them under a record that
            // vouches for another history.
            let registration = match snapshot_install_lock.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };

            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.before",
                description: "Before a follower creates a metadata snapshot",
                context: {"node" => id as i64},
            }
            let mut snap_data = rt.block_on(app_store.create_snapshot())?;
            snap_data.node_id = id;
            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.after_app_snapshot",
                description: "After the metadata store produced a snapshot",
                context: {"node" => id as i64, "snapshot_id" => snap_data.snapshot_id as i64},
            }
            log_store.create_snapshot(snap_data.clone())?;
            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.after_log_snapshot",
                description: "After the log store registered a snapshot",
                context: {"node" => id as i64, "snapshot_id" => snap_data.snapshot_id as i64},
            }
            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.before_compact",
                description: "Before the log is compacted behind a snapshot",
                context: {"node" => id as i64, "snapshot_id" => snap_data.snapshot_id as i64},
            }
            // A pending restore still owes the entries above its checkpoint,
            // and the registration below this job's snapshot can serve one:
            // clamp the compaction by those pins, as the other registration
            // paths do.
            let compact_index = Self::compact_respecting_pending_restores(
                &pins,
                snap_data.fsm_state.compact_upto(None),
            );
            log_store.compact(compact_index)?;
            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.after_compact",
                description: "After the log is compacted behind a snapshot",
                context: {"node" => id as i64, "snapshot_id" => snap_data.snapshot_id as i64},
            }
            drop(registration);

            info!(
                "create new snapshot, dir {}, fsm_state: {:?}, used {} ms",
                snap_data.data_dir(),
                snap_data.fsm_state,
                cost.used_ms()
            );

            let snapshot_dir = snap_data.data_dir();
            match client.report_snapshot(snap_data) {
                Ok(accepted) => info!("report snapshot {} accepted: {}", snapshot_dir, accepted),
                Err(e) => {
                    warn!("report snapshot {} failed: {}", snapshot_dir, e)
                }
            }

            Ok::<(), RaftError>(())
        };

        drop(self.spawn_job(job, job_ctl)?);
        Ok(())
    }

    pub fn register_snapshot(
        &self,
        snapshot: SnapshotData,
        min_commit: Option<u64>,
    ) -> RaftResult<bool> {
        // Never make this member's restart depend on another member's
        // checkpoint: the owner purges checkpoints behind
        // `retain_checkpoint_num`, and an unavailable owner would then keep
        // this member from starting and from serving a joining member. Take a
        // private copy and register that instead.
        if snapshot.node_id != self.id && snapshot.files_data.is_some() {
            let reported_index = snapshot.fsm_state.applied.index;
            let reported_term = snapshot.fsm_state.applied.term;
            let owner = snapshot.node_id;
            // A report for a checkpoint already being adopted (an RPC retry,
            // a re-report) must not start a second full copy: the executor is
            // still fetching the first, and two installs would race
            // `replace_snapshot_data`. Answer like the first report.
            let Some(adopted) = self.adoption_in_flight.begin((reported_index, owner)) else {
                info!(
                    "adopt snapshot {} from node {} is already in flight",
                    snapshot.snapshot_id, owner
                );
                return Ok(true);
            };

            // Decide under the admission, not before it: a retry can read
            // `latest_snapshot` before a finished adoption publishes its local
            // copy, and only reach `begin` after that job released its key.
            // With the key held, this read observes every earlier adoption.
            if !self.adoption_is_needed(reported_index, reported_term)? {
                return Ok(false);
            }

            let snapshot_id = snapshot.snapshot_id;
            let ps = self.clone();
            // The adoption can take as long as the checkpoint is large; never
            // block the raft driver on a full executor queue. The slot guard
            // travels with the job and is cleared when the adoption ends;
            // a failed try_spawn drops the job, which clears it too.
            let spawned = self.executor.try_spawn(move || {
                let _adopted = adopted;
                if let Err(e) = ps.adopt_peer_snapshot(snapshot, min_commit) {
                    warn!(
                        "adopt snapshot {} from node {} failed: {}",
                        snapshot_id, owner, e
                    );
                }
            });
            return match spawned {
                Ok(()) => Ok(true),
                Err(e) => {
                    warn!(
                        "adopt snapshot {} from node {} not queued: {}",
                        snapshot_id, owner, e
                    );
                    Ok(false)
                }
            };
        }

        let spent = TimeSpent::new();

        let store = self.log_store.clone();
        crate::fault_point! {
            sync,
            name: "raft.snapshot.register.before",
            description: "Before the leader registers a reported snapshot",
            context: {"node" => self.id as i64, "snapshot_id" => snapshot.snapshot_id as i64},
        }
        let accepted = store.register_snapshot(snapshot.clone())?;
        crate::fault_point! {
            sync,
            name: "raft.snapshot.register.after",
            description: "After the leader registers a reported snapshot",
            context: {
                "node" => self.id as i64,
                "snapshot_id" => snapshot.snapshot_id as i64,
                "accepted" => accepted,
            },
        }
        info!(
            "register snapshot from node id {}, accepted {}, node addr {}, dir {}, fsm_state {:?} cost {}ms",
            snapshot.node_id,
            accepted,
            self.client.get_addr_string(snapshot.node_id),
            snapshot.data_dir(),
            snapshot.fsm_state,
            spent.used_ms()
        );

        if accepted {
            let pins = self.snapshot_pins.clone();
            let install = self.snapshot_install_lock.clone();
            let app_store = self.app_store.clone();
            self.executor.spawn(move || {
                Self::compact_behind_registration(&store, &pins, &install, &app_store, min_commit);
            })?;
        }

        Ok(accepted)
    }

    /// Whether a reported snapshot at `reported_index` still needs adopting:
    /// only when it is newer than the registered copy, or the registered copy
    /// at the same index is still a peer's directory, or this member's own
    /// copy of that very checkpoint never verified the whole range it owes.
    fn adoption_is_needed(&self, reported_index: u64, reported_term: u64) -> RaftResult<bool> {
        let Some(latest) = self.log_store.latest_snapshot()? else {
            return Ok(true);
        };
        let registered_index = latest.get_metadata().index;
        if reported_index < registered_index {
            return Ok(false);
        }
        if reported_index == registered_index {
            let Ok(registered) = SnapshotData::decode(latest.data.as_ref()) else {
                return Ok(true);
            };
            if registered.node_id != self.id {
                return Ok(true);
            }
            // Equal indexes do not identify a checkpoint; another history
            // reaching this index is not the repair this member waits for.
            if reported_term != registered.fsm_state.applied.term {
                return Ok(false);
            }
            // The owned copy may still owe rows: an adoption verifies only
            // the payload prefix it can attribute, and the published record
            // stops where that prefix ended. Until the record spans the
            // whole owed range - from the registered UFS watermark, not just
            // up to the owed end - a healthy report of the same checkpoint
            // carries the rows the earlier copy could not restore. The probe
            // is bounded reads only: compaction shrinks the record in the
            // same batch as the rows it retires, so a record never outlives
            // what the log can serve, and the raft driver never scans the
            // owed backlog here.
            let owed_from = registered.fsm_state.ufs_applied.index;
            let owed_to = registered.fsm_state.applied.index;
            let mut required = (owed_to > owed_from).then_some((owed_from, owed_to));
            // The copy's own no-debt state does not describe the running
            // application: an adoption registers rows for later installs but
            // leaves the live apply and UFS watermarks untouched. A copy
            // fetched at a later watermark can owe nothing while the
            // application still needs the rows of its own replay range;
            // judging only by the copy's bounds would refuse the healthy
            // report that carries them. A store that has applied nothing (a
            // fresh double, a member still restoring) owes nothing of its
            // own.
            let app_state = self.app_store.get_fsm_state();
            if app_state.applied.index > 0 && app_state.ufs_applied.index < owed_to {
                let app_from = app_state.ufs_applied.index;
                required = Some(match required {
                    Some((from, to)) => (from.min(app_from), to),
                    None => (app_from, owed_to),
                });
            }
            let complete = match required {
                None => true,
                Some((from, to)) => self.log_store.verified_owed_range()?.is_some_and(|record| {
                    record.snapshot_index == owed_to
                        && record.snapshot_term == registered.fsm_state.applied.term
                        && record.from <= from
                        && record.covered_to >= to
                }),
            };
            if complete {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Serialize every path that rewrites the covered rows and the verified
    /// record: adoption registration and runtime snapshot installation. The
    /// eligibility check, the payload rows a writer restores, and its
    /// registration commit form one critical section, so a delayed adoption
    /// can never write rows inside an install's - or another adoption's -
    /// critical section. Its registration would then be rejected while the
    /// overwritten rows stayed behind, vouched for by the winner's record.
    fn lock_snapshot_install(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.snapshot_install_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Wait for the install lock without parking the calling worker. The
    /// holder can be a snapshot-generation job whose application snapshot
    /// waits on the apply worker - a task this very runtime must poll - so a
    /// blocking `lock()` on a worker can deadlock against it. Callers that
    /// run on a runtime take this; dedicated job threads and tests use the
    /// blocking [`Self::lock_snapshot_install`].
    pub(crate) async fn lock_snapshot_install_async(&self) -> std::sync::MutexGuard<'_, ()> {
        loop {
            // Keep the failed `try_lock` result out of the sleep's scope: the
            // match scrutinee carries a guard type and would make the future
            // non-Send.
            let held = match self.snapshot_install_lock.try_lock() {
                Ok(guard) => return guard,
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    return poisoned.into_inner();
                }
                Err(std::sync::TryLockError::WouldBlock) => true,
            };
            if held {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
    }

    /// Keep the checkpoint directory an install is restoring application
    /// state from. Called under the install lock before the install returns;
    /// a runtime install's caller releases the pin after
    /// `app_store.apply_snapshot` finishes, a recovery's caller after its
    /// catch-up scan replayed the committed entries above the checkpoint.
    /// `ufs_floor` is the checkpoint's UFS watermark: its UFS replay range
    /// `(ufs_floor, applied]` lives in the log the install just restored, so
    /// it must survive until the restore finishes too.
    fn pin_checkpoint(&self, dir: &str, applied: u64, ufs_floor: u64) {
        self.snapshot_pins
            .lock()
            .unwrap()
            .pin(dir, applied, ufs_floor);
    }

    /// Release the pin an install took once the application store finished
    /// applying, and reclaim the copies adoptions superseded while the apply
    /// ran. Runs under the install lock so the deletion decision cannot race
    /// a new adoption's.
    pub(crate) fn release_checkpoint_pin(&self, dir: &str) {
        let _install = self.lock_snapshot_install();
        self.release_checkpoint_pin_locked(dir);
    }

    /// [`Self::release_checkpoint_pin`] for callers that run on a runtime:
    /// waits for the install lock without parking the worker.
    pub(crate) async fn release_checkpoint_pin_async(&self, dir: &str) {
        let _install = self.lock_snapshot_install_async().await;
        self.release_checkpoint_pin_locked(dir);
    }

    fn release_checkpoint_pin_locked(&self, dir: &str) {
        let mut pins = self.snapshot_pins.lock().unwrap();
        pins.active.retain(|(active, _, _)| active != dir);
        let deferred = std::mem::take(&mut pins.deferred);
        for dir in deferred {
            if pins.active.iter().any(|(active, _, _)| active == &dir) {
                pins.deferred.push(dir);
            } else if let Err(e) = FileUtils::delete_path(&dir, true) {
                warn!("delete superseded adopted snapshot {} failed: {}", dir, e);
            }
        }
    }

    /// Reclaim a checkpoint copy an adoption superseded unless an install is
    /// still restoring application state from it. A pinned copy is deferred
    /// and reclaimed when its pin is released: keeping one directory for a
    /// while is preferable to failing the restore on missing files.
    fn reclaim_checkpoint(&self, dir: &str) {
        let mut pins = self.snapshot_pins.lock().unwrap();
        if pins.active.iter().any(|(active, _, _)| active == dir) {
            warn!(
                "checkpoint {} still serves an application restore; deferring its reclamation",
                dir
            );
            if !pins.deferred.iter().any(|deferred| deferred == dir) {
                pins.deferred.push(dir.to_string());
            }
            return;
        }
        drop(pins);
        if let Err(e) = FileUtils::delete_path(dir, true) {
            warn!("delete superseded adopted snapshot {} failed: {}", dir, e);
        }
    }

    /// Install a registered snapshot's payload and restore the journal range
    /// it owes, under the same lock that serializes adoptions. The payload
    /// rows and the verified record are rewritten here, so interleaving this
    /// installation with an adoption would let the loser's rows stay behind
    /// under the winner's record. `selected_dir` is the directory of the
    /// registration this install was selected from, captured before fetching:
    /// fetching a peer-owned copy materializes it under a fresh local
    /// directory, which is the directory to install, not the identity to
    /// recheck.
    pub(crate) fn install_snapshot_payload(
        &self,
        snapshot: Snapshot,
        data: &SnapshotData,
        selected_dir: &str,
    ) -> RaftResult<()> {
        let _install = self.lock_snapshot_install();
        self.install_snapshot_payload_locked(snapshot, data, selected_dir)
    }

    /// [`Self::install_snapshot_payload`]'s body, for callers that already
    /// hold the install lock. Runtime callers take the lock with
    /// [`Self::lock_snapshot_install_async`] so waiting for it cannot park a
    /// worker the lock holder's own work needs.
    pub(crate) fn install_snapshot_payload_locked(
        &self,
        snapshot: Snapshot,
        data: &SnapshotData,
        selected_dir: &str,
    ) -> RaftResult<()> {
        // The selection happened outside the lock: an adoption may register a
        // newer checkpoint while the payload downloads or the selection waits.
        // Re-registering the older selection would replace the newer
        // registration - possibly naming a directory the adoption has already
        // removed - and every later restart would fail on the missing
        // checkpoint. Report it out of date; recovery retries from what is
        // registered now and a leader-driven install stands down.
        let selected = snapshot.get_metadata();
        if let Some(latest) = self.log_store.latest_snapshot()? {
            let registered = latest.get_metadata();
            // (index, term) name the checkpoint, not the copy: a peer adoption
            // may register its own copy of the very checkpoint this selection
            // names and reclaim the selected directory. A selection whose
            // registered directory changed is stale even when index and term
            // still match.
            let copy_replaced = registered.index == selected.index
                && registered.term == selected.term
                && !selected_dir.is_empty()
                && SnapshotData::decode(latest.data.as_ref())
                    .map(|current| current.data_dir() != selected_dir)
                    .unwrap_or(false);
            if registered.index > selected.index
                || (registered.index == selected.index && registered.term > selected.term)
                || copy_replaced
            {
                warn!(
                    "snapshot {} at ({}, {}) dir {} was superseded by the registered copy at \
                     ({}, {}) while the install waited for the lock",
                    data.snapshot_id,
                    selected.index,
                    selected.term,
                    selected_dir,
                    registered.index,
                    registered.term
                );
                // The fetched copy was registered by nobody: when it lives in
                // its own directory, nobody will reclaim it either - adoptions
                // only reclaim the registration they replace. Reclaim it here,
                // under the install lock, keeping whatever is registered now
                // and deferring a copy a pending restore still reads.
                let fetched_dir = data.data_dir();
                let registered_dir = SnapshotData::decode(latest.data.as_ref())
                    .map(|current| current.data_dir())
                    .unwrap_or_else(|_| fetched_dir.clone());
                if !fetched_dir.is_empty() && fetched_dir != registered_dir {
                    self.reclaim_checkpoint(&fetched_dir);
                }
                return err_ext!(RaftError::raft(raft::Error::Store(
                    raft::StorageError::SnapshotOutOfDate
                )));
            }
        }
        self.log_store.apply_snapshot(snapshot)?;
        self.restore_owed_entries(data)?;
        // The registration above made this copy the one this member serves;
        // the application store reads its files next, outside this lock.
        self.pin_checkpoint(
            &data.data_dir(),
            data.fsm_state.applied.index,
            data.fsm_state.ufs_applied.index,
        );
        Ok(())
    }

    /// Park the current adoption while a regression holds it inside its
    /// critical section; the test learns the lock is held and releases it.
    #[cfg(test)]
    fn wait_on_adoption_gate(&self) {
        let gate = self.adoption_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.recv();
        }
    }

    #[cfg(test)]
    pub(crate) fn set_adoption_gate(&self, gate: AdoptionGate) {
        *self.adoption_gate.lock().unwrap() = Some(gate);
    }

    /// Park the startup catch-up scan while a regression interleaves a
    /// registration between the checkpoint apply and the scan.
    #[cfg(test)]
    pub(crate) fn wait_on_recovery_scan_gate(&self) {
        let gate = self.recovery_scan_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.recv();
        }
    }

    #[cfg(test)]
    pub(crate) fn set_recovery_scan_gate(&self, gate: AdoptionGate) {
        *self.recovery_scan_gate.lock().unwrap() = Some(gate);
    }

    /// Whether the snapshot registered now differs from a selection made
    /// outside the install lock - another checkpoint, or the same checkpoint
    /// registered from another directory (an adoption rewrote the
    /// registration to its own copy and may have reclaimed the selected one).
    /// Recovery retries a fetch that failed against a superseded selection
    /// instead of stopping the member.
    pub(crate) fn recovery_selection_was_superseded(
        &self,
        selected_index: u64,
        selected_term: u64,
        selected_dir: &str,
    ) -> RaftResult<bool> {
        let Some(current) = self.log_store.latest_snapshot()? else {
            return Ok(false);
        };
        let registered = current.get_metadata();
        if registered.index != selected_index || registered.term != selected_term {
            return Ok(true);
        }
        Ok(!selected_dir.is_empty()
            && SnapshotData::decode(current.data.as_ref())
                .map(|current| current.data_dir() != selected_dir)
                .unwrap_or(false))
    }

    /// Whether `data` may still be registered. A snapshot strictly older than
    /// the registered copy was superseded while it was downloading, and its
    /// payload rows belong to a history the registered snapshot has replaced:
    /// they must not touch the log, not even for the moment before the
    /// registration is rejected. A copy at the registered index stays
    /// eligible only when it names the same applied term - equal indexes do
    /// not identify a checkpoint - so another owner's payload may verify more
    /// of the same checkpoint than the one registered.
    ///
    /// The local commit bounds an adoption too, and it is checked here rather
    /// than at registration: a copy past the commit cannot be registered, and
    /// restoring its rows first would leave them behind when the registration
    /// fails. When the applied index is already committed locally, this
    /// member's own entry at that index identifies the checkpoint's endpoint;
    /// a foreign history reaching the same index at another term would
    /// otherwise register local raft metadata alongside foreign checkpoint
    /// data and coverage.
    fn adopted_snapshot_is_eligible(&self, data: &SnapshotData) -> RaftResult<bool> {
        let applied = &data.fsm_state.applied;
        if applied.index > self.log_store.hard_state()?.commit {
            return Ok(false);
        }
        if applied.index > 0 {
            if let Some(local) = self.scan_entries(applied.index, applied.index + 1)?.first() {
                if local.term != applied.term {
                    return Ok(false);
                }
            }
        }
        let Some(latest) = self.log_store.latest_snapshot()? else {
            return Ok(true);
        };
        let registered = latest.get_metadata();
        Ok(applied.index > registered.index
            || (applied.index == registered.index && applied.term == registered.term))
    }

    /// Download a checkpoint another member reported and register this
    /// member's own copy of it. Runs off the raft driver thread: the download
    /// may take as long as the checkpoint is large.
    fn adopt_peer_snapshot(
        &self,
        snapshot: SnapshotData,
        min_commit: Option<u64>,
    ) -> RaftResult<()> {
        let snapshot_id = snapshot.snapshot_id;
        let owner = snapshot.node_id;

        // The owner just reported this checkpoint, so a failure is almost
        // always transient (RPC retry window). Retry a few times instead of
        // losing the report until the owner creates its next snapshot.
        const ADOPT_ATTEMPTS: u32 = 3;
        let mut fetched = None;
        let mut last_error = None;
        for attempt in 1..=ADOPT_ATTEMPTS {
            match self.create_fetcher(snapshot.clone()) {
                Ok(fetcher) => match self.rt.block_on(fetcher.fetch()) {
                    Ok(data) => {
                        fetched = Some(data);
                        break;
                    }
                    Err(e) => last_error = Some(e),
                },
                Err(e) => last_error = Some(e),
            }

            warn!(
                "adopt snapshot {} from node {} attempt {}/{} failed: {}",
                snapshot_id,
                owner,
                attempt,
                ADOPT_ATTEMPTS,
                last_error
                    .as_ref()
                    .map(|e| e.to_string())
                    .unwrap_or_default()
            );
            if attempt < ADOPT_ATTEMPTS {
                std::thread::sleep(Duration::from_secs(attempt as u64));
            }
        }
        let Some(mut data) = fetched else {
            return Err(last_error
                .unwrap_or_else(|| RaftError::other("snapshot adoption produced no data".into())));
        };

        data.node_id = self.id;
        let data_dir = data.data_dir();
        let result = self.install_adopted_snapshot(data, owner, min_commit);
        if result.is_err() {
            let _ = FileUtils::delete_path(&data_dir, true);
        }
        result
    }

    pub(crate) fn install_adopted_snapshot(
        &self,
        mut data: SnapshotData,
        owner: u64,
        min_commit: Option<u64>,
    ) -> RaftResult<()> {
        let snapshot_id = data.snapshot_id;
        let data_dir = data.data_dir();
        let fsm_state = data.fsm_state.clone();
        let compact_index = data.fsm_state.compact_upto(min_commit);
        let spent = TimeSpent::new();

        crate::fault_point! {
            sync,
            name: "raft.snapshot.adopt.before",
            description: "Before a member adopts a peer snapshot as its own copy",
            context: {"node" => self.id as i64, "snapshot_id" => snapshot_id as i64, "owned" => true},
        }
        // Competing adoptions and runtime installs are serialized from the
        // eligibility check to the registration: a copy superseded while
        // downloading must not write its payload rows, or a divergent payload
        // would overwrite committed entries - or the verified range of the
        // snapshot registered meanwhile - before the stale registration is
        // rejected.
        let _registration = self.lock_snapshot_install();
        #[cfg(test)]
        self.wait_on_adoption_gate();
        if !self.adopted_snapshot_is_eligible(&data)? {
            warn!(
                "snapshot {} from node {} is older than the snapshot registered meanwhile, discarded",
                snapshot_id, owner
            );
            let _ = FileUtils::delete_path(&data_dir, true);
            return Ok(());
        }

        // Restore the owed range the adopted payload carries and record it in
        // the registration batch itself: an install of this snapshot after the
        // optional payload is lost must still find the payload's own rows. The
        // record alone would vouch for whatever the adopter's diverged log
        // held, so the rows go in before the record publishes.
        let verified_owed = self.adopt_owed_entries(&mut data)?;
        let previous = self
            .log_store
            .replace_snapshot_data_with_verified(data, verified_owed)?;
        crate::fault_point! {
            sync,
            name: "raft.snapshot.adopt.after",
            description: "After a member adopted a peer snapshot as its own copy",
            context: {
                "node" => self.id as i64,
                "snapshot_id" => snapshot_id as i64,
                "accepted" => previous.is_some(),
                "owned" => true,
            },
        }

        let Some(previous) = previous else {
            // A newer report was registered while this copy was downloading.
            warn!(
                "snapshot {} from node {} is older than the snapshot registered meanwhile, discarded",
                snapshot_id, owner
            );
            let _ = FileUtils::delete_path(&data_dir, true);
            return Ok(());
        };

        // The superseded registration is no longer referenced. Reclaim the copy
        // this member made for it; a peer-owned directory is left alone.
        let previous_dir = previous.data_dir();
        if previous.node_id == self.id && !previous_dir.is_empty() && previous_dir != data_dir {
            self.reclaim_checkpoint(&previous_dir);
        }

        info!(
            "adopted snapshot {} from node {}, dir {}, fsm_state {:?} cost {}ms",
            snapshot_id,
            self.client.get_addr_string(owner),
            data_dir,
            fsm_state,
            spent.used_ms()
        );

        // A directory pin only outlives the restore it serves; the rows the
        // running application still owes outlive every pin. The application's
        // own replay floor - the prefix both metadata apply and UFS replay
        // have passed - bounds the compaction independently of the pins.
        let app_floor = self.app_store.get_fsm_state().compact();
        Self::compact_after_registration(
            &self.log_store,
            Self::compact_respecting_pending_restores(&self.snapshot_pins, compact_index)
                .min(app_floor),
        );
        Ok(())
    }

    /// Cap a registration's compaction at the oldest pending application
    /// restore's replay floor. `install_snapshot_payload` registered a
    /// checkpoint and the member replays the committed entries above its
    /// applied index once the restore finishes; the UFS replayer still owes
    /// `(watermark, applied]` from the log either way. Compacting past either
    /// in the meantime would leave a replay gap under the index whose rows
    /// no longer exist. Later registrations compact what this one deferred.
    fn compact_respecting_pending_restores(pins: &Mutex<SnapshotPins>, compact_index: u64) -> u64 {
        pins.lock().unwrap().compact_bound(compact_index)
    }

    /// Compact behind the checkpoint registered when this job runs, not the
    /// one that queued it: an install may have registered a newer checkpoint
    /// and restored the rows of its owed range in the meantime, and those rows
    /// are trimmed by their own UFS watermark, not the queued one. The read
    /// and the deletion form one critical section with installs and
    /// adoptions, and the bound is clamped by the pending replay pins and by
    /// the running application's replay floor - a pin can be released before
    /// the application restored the checkpoint, and the rows it still owes
    /// outlive the pin.
    fn compact_behind_registration<L: LogStorage, S: AppStorage>(
        store: &L,
        pins: &Mutex<SnapshotPins>,
        install: &Mutex<()>,
        app_store: &S,
        min_commit: Option<u64>,
    ) {
        let _install = match install.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Ok(Some(current)) = store.latest_snapshot() else {
            return;
        };
        let Ok(data) = SnapshotData::decode(current.data.as_ref()) else {
            return;
        };
        let compact_index = data
            .fsm_state
            .compact_upto(min_commit)
            .min(app_store.get_fsm_state().compact());
        Self::compact_after_registration(
            store,
            Self::compact_respecting_pending_restores(pins, compact_index),
        );
    }

    /// Run the compaction a queued registration would run, for regressions
    /// that interleave a registration before the job executes.
    #[cfg(test)]
    pub(crate) fn compact_queued_registration(&self, min_commit: Option<u64>) {
        Self::compact_behind_registration(
            &self.log_store,
            &self.snapshot_pins,
            &self.snapshot_install_lock,
            &self.app_store,
            min_commit,
        );
    }

    fn compact_after_registration<L: LogStorage>(store: &L, compact_index: u64) {
        crate::fault_point! {
            sync,
            name: "raft.snapshot.register.before_compact",
            description: "Before the leader compacts behind a reported snapshot",
            context: {"compact_index" => compact_index as i64},
        }
        if let Err(e) = store.compact(compact_index) {
            warn!("log store compact failed: {}", e);
        }
        crate::fault_point! {
            sync,
            name: "raft.snapshot.register.after_compact",
            description: "After the leader compacts behind a reported snapshot",
            context: {"compact_index" => compact_index as i64},
        }
    }

    pub fn create_fetcher(&self, data: SnapshotData) -> RaftResult<SnapshotFetcher> {
        SnapshotFetcher::new(
            self.id,
            &self.app_store,
            &self.conf,
            self.client.clone(),
            data,
        )
    }

    fn spawn_job<F>(&self, job: F, job_ctl: JobCtl) -> RaftResult<oneshot::Receiver<RaftResult<()>>>
    where
        F: FnOnce() -> RaftResult<()> + Send + 'static,
    {
        let (sender, receiver) = oneshot::channel();
        self.executor.spawn(move || {
            job_ctl.advance_state(JobState::Running);
            let result = job();
            match &result {
                Ok(()) => {
                    job_ctl.advance_state(JobState::Finished);
                }

                Err(e) => {
                    job_ctl.advance_state(JobState::Failed);
                    error!("snapshot job failed: {}", e)
                }
            }
            let _ = sender.send(result);
        })?;

        Ok(receiver)
    }
}

impl<A, B> Storage for PeerStorage<A, B>
where
    A: LogStorage,
    B: AppStorage,
{
    fn initial_state(&self) -> LibRaftResult<RaftState> {
        self.log_store.initial_state()
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> LibRaftResult<Vec<Entry>> {
        self.log_store.entries(low, high, max_size, context)
    }

    fn term(&self, idx: u64) -> LibRaftResult<u64> {
        self.log_store.term(idx)
    }

    fn first_index(&self) -> LibRaftResult<u64> {
        self.log_store.first_index()
    }

    fn last_index(&self) -> LibRaftResult<u64> {
        self.log_store.last_index()
    }

    fn snapshot(&self, request_index: u64, to: u64) -> LibRaftResult<Snapshot> {
        if !self.can_generate_snapshot() {
            return Err(raft::Error::Store(
                raft::StorageError::SnapshotTemporarilyUnavailable,
            ));
        }

        self.log_store.snapshot(request_index, to)
    }
}

#[cfg(test)]
mod adoption_slots_tests {
    use super::AdoptionSlots;

    #[test]
    fn a_duplicate_report_is_not_admitted_twice() {
        let slots = AdoptionSlots::default();
        let _first = slots.begin((7, 2)).expect("first report admitted");
        assert!(slots.begin((7, 2)).is_none());
    }

    #[test]
    fn a_retry_after_the_admission_ended_is_admitted_again() {
        let slots = AdoptionSlots::default();
        drop(slots.begin((7, 2)).expect("first report admitted"));
        assert!(slots.begin((7, 2)).is_some());
    }

    #[test]
    fn the_guard_removes_only_its_own_key() {
        let slots = AdoptionSlots::default();
        let older = slots.begin((7, 2)).expect("older report admitted");
        let newer = slots.begin((8, 2)).expect("newer report admitted");
        drop(older);
        assert!(
            slots.begin((8, 2)).is_none(),
            "the older guard must not clear the newer key"
        );
        assert!(
            slots.begin((7, 2)).is_some(),
            "the older key must be free once its job ended"
        );
        drop(newer);
        assert!(slots.begin((8, 2)).is_some());
    }

    /// A report for index 8 can supersede index 7 while 7 still downloads and
    /// complete first; a retry of 7 must then wait for the original job
    /// instead of starting a third copy. The set admits A -> B -> A as exactly
    /// two jobs, and an older guard can no longer clear a newer admission of
    /// the same key.
    #[test]
    fn a_superseded_key_is_admitted_at_most_once() {
        let slots = AdoptionSlots::default();
        let older = slots.begin((7, 2)).expect("adoption of 7 admitted");
        let newer = slots.begin((8, 2)).expect("adoption of 8 admitted");
        drop(newer);
        assert!(
            slots.begin((7, 2)).is_none(),
            "the retry of 7 must wait for the still-running adoption"
        );
        drop(older);
        assert!(
            slots.begin((7, 2)).is_some(),
            "the key is free again once the running job ends"
        );
    }

    #[test]
    fn a_report_from_another_owner_is_admitted() {
        let slots = AdoptionSlots::default();
        let _first = slots.begin((7, 2)).expect("first report admitted");
        assert!(slots.begin((7, 3)).is_some());
    }
}
