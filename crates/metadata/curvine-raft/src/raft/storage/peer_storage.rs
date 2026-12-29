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
use crate::raft::storage::{AppStorage, ApplyMsg, LogStorage};
use crate::raft::{
    LibRaftResult, RaftClient, RaftError, RaftResult, RaftUtils, OWED_ENTRIES_FILE,
    OWED_ENTRIES_PAGE,
};
use curvine_core_error::err_box;
use curvine_runtime::common::{FileUtils, TimeSpent};
use curvine_runtime::runtime::{GroupExecutor, JobCtl, JobState, RpcRuntime, Runtime};
use log::{error, info, warn};
use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, StateRole, Storage};
use std::collections::HashSet;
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
    pub(crate) client: RaftClient,
}

/// Admission of peer snapshot adoptions, keyed by (index, owner). A key is
/// admitted at most once while its job runs, and each guard removes exactly
/// its own key on drop, so an older admission can never clear a newer one.
/// Adoptions of different keys (a newer checkpoint, another owner) proceed
/// side by side; the log store discards an older copy that finishes second.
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

        Self {
            rt,
            id,
            log_store,
            app_store,
            conf: conf.clone(),
            executor: Arc::new(executor),
            snap_state: Arc::new(Mutex::new(SnapshotState::Relax)),
            adoption_in_flight: AdoptionSlots::default(),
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
            if let Err(e) = ps.log_store.apply_snapshot(snapshot) {
                return if e.is_snapshot_out_of_date() {
                    warn!("{}, skip apply; local state is already newer", e);
                    Ok(())
                } else {
                    Err(e)
                };
            }
            // The snapshot's checkpoint is at `applied`, but the UFS replayer
            // still owes `(ufs_applied, applied]`. A remote receiver never had
            // those entries, so the snapshot carries them; restore them below
            // `first_index` before the application state is installed. The
            // snapshot is registered by now and a failed job stops the node,
            // so a range that cannot be restored is reported, not returned.
            ps.restore_owed_entries(&data)?;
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
            ps.rt.block_on(ps.app_store.apply_snapshot(data.clone()))?;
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

    /// Whether the local log already holds the contiguous `(from, to]` range a
    /// snapshot owes. Pages the probe so an empty log does not allocate the
    /// whole backlog just to discover it is missing.
    fn local_owed_range_is_readable(&self, from: u64, to: u64) -> RaftResult<bool> {
        let mut low = from + 1;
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
            low = high;
        }
        Ok(true)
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

    /// Copy `(owed_from, owed_to]` from the snapshot payload in `dir` into the
    /// log store. Returns why the payload could not supply the whole range, if
    /// it could not; the pages read before that point stay restored, so UFS
    /// replay still gets the prefix. `Err` is a log store failure.
    fn restore_owed_payload(
        &self,
        dir: &str,
        owed_from: u64,
        owed_to: u64,
    ) -> RaftResult<Option<String>> {
        let mut restored = owed_from;
        let mut store_error = None;
        let read = RaftUtils::read_owed_entries(dir, |entries| {
            let mut next = restored + 1;
            for entry in entries {
                if entry.index != next || entry.index > owed_to {
                    return err_box!(
                        "index {} where {} was expected in a range ending at {}",
                        entry.index,
                        next,
                        owed_to
                    );
                }
                next += 1;
            }
            if let Err(e) = self.put_covered_entries_unless_held(entries) {
                store_error = Some(e);
                return err_box!("the log store failed");
            }
            restored = next - 1;
            Ok(())
        });
        if let Some(e) = store_error {
            return Err(e);
        }

        Ok(match read {
            Err(e) => Some(format!(
                "its {} is unusable after index {}: {}",
                OWED_ENTRIES_FILE, restored, e
            )),
            Ok(_) if restored != owed_to => Some(format!(
                "its {} ends at index {}",
                OWED_ENTRIES_FILE, restored
            )),
            Ok(_) => None,
        })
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
    /// and it stays down on every restart. The hole itself only matters if
    /// this member leads before the range is replayed elsewhere, and the UFS
    /// replayer reports exactly that gap. Only a log store failure is an error.
    pub fn restore_owed_entries(&self, data: &SnapshotData) -> RaftResult<bool> {
        let owed_from = data.fsm_state.ufs_applied.index;
        let owed_to = data.fsm_state.applied.index;
        if owed_from >= owed_to {
            return Ok(true);
        }

        // In-memory application stores (test doubles) have no UFS replayer and
        // carry their state in `bytes_data`; only file snapshots can owe this
        // range.
        if data.files_data.is_none() {
            return Ok(true);
        }

        let dir = data.data_dir();
        let unusable = if RaftUtils::owed_entries_path(&dir).is_file() {
            match self.restore_owed_payload(&dir, owed_from, owed_to)? {
                None => {
                    info!(
                        "snapshot {} owes journal entries ({}, {}]; the log store holds them \
                         after restoring its {}",
                        data.snapshot_id, owed_from, owed_to, OWED_ENTRIES_FILE
                    );
                    return Ok(true);
                }
                Some(reason) => reason,
            }
        } else {
            format!("it carries no {}", OWED_ENTRIES_FILE)
        };

        // A snapshot produced before this payload existed, or one whose payload
        // is damaged, is still complete when the log store kept the range
        // itself: `apply_snapshot` leaves covered entries on disk, so a member
        // reinstalling its own snapshot has them. Probe in pages;
        // `scan_entries` materializes the whole range otherwise.
        if self.local_owed_range_is_readable(owed_from, owed_to)? {
            info!(
                "snapshot {} owes journal entries ({}, {}] and {}; the local log holds the range",
                data.snapshot_id, owed_from, owed_to, unusable
            );
            return Ok(true);
        }

        error!(
            "snapshot {} owes journal entries ({}, {}] to UFS replay, but {} and the local log \
             does not hold the range; installing it anyway. If this member leads before another \
             leader has replayed that range, UFS replay reports the missing entry and stalls \
             there until leadership moves to a member that holds it",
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

        let job_ctl = JobCtl::new();
        let mut snap_state = self.snap_state.lock().unwrap();
        *snap_state = SnapshotState::Generating(job_ctl.clone());

        let job = move || {
            let cost = TimeSpent::new();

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
            log_store.compact(snap_data.fsm_state.compact_upto(None))?;
            crate::fault_point! {
                sync,
                name: "raft.snapshot.create.after_compact",
                description: "After the log is compacted behind a snapshot",
                context: {"node" => id as i64, "snapshot_id" => snap_data.snapshot_id as i64},
            }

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
            if !self.adoption_is_needed(reported_index)? {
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
            let compact_index = snapshot.fsm_state.compact_upto(min_commit);
            self.executor.spawn(move || {
                Self::compact_after_registration(&store, compact_index);
            })?;
        }

        Ok(accepted)
    }

    /// Whether a reported snapshot at `reported_index` still needs adopting:
    /// only when it is newer than the registered copy, or the registered copy
    /// at the same index is still a peer's directory.
    fn adoption_is_needed(&self, reported_index: u64) -> RaftResult<bool> {
        let Some(latest) = self.log_store.latest_snapshot()? else {
            return Ok(true);
        };
        let registered_index = latest.get_metadata().index;
        if reported_index < registered_index {
            return Ok(false);
        }
        if reported_index == registered_index {
            let owned = SnapshotData::decode(latest.data.as_ref())
                .map(|registered| registered.node_id == self.id)
                .unwrap_or(false);
            if owned {
                return Ok(false);
            }
        }
        Ok(true)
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

    fn install_adopted_snapshot(
        &self,
        data: SnapshotData,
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
        let previous = self.log_store.replace_snapshot_data(data)?;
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
            if let Err(e) = FileUtils::delete_path(&previous_dir, true) {
                warn!(
                    "delete superseded adopted snapshot {} failed: {}",
                    previous_dir, e
                );
            }
        }

        info!(
            "adopted snapshot {} from node {}, dir {}, fsm_state {:?} cost {}ms",
            snapshot_id,
            self.client.get_addr_string(owner),
            data_dir,
            fsm_state,
            spent.used_ms()
        );

        Self::compact_after_registration(&self.log_store, compact_index);
        Ok(())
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
