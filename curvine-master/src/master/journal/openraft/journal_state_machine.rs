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

use std::io;
use std::sync::{Arc, OnceLock, Weak};

use crate::master::journal::openraft::SnapshotPolicy;
use crate::master::journal::{JournalApplier, JournalBatch, JournalEntry, SnapshotManager};
use crate::master::MasterMonitor;
use curvine_config::JournalConf;
use curvine_core_error::{err_box, err_ext};
use curvine_error::{FsError, FsResult};
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::openraft_core::entry::{EntryPayload, RaftEntry};
use curvine_openraft::openraft_core::storage::{ApplyResponder, EntryResponder, RaftStateMachine};
use curvine_openraft::openraft_core::type_config::alias::{
    LeaderIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf,
};
use curvine_openraft::openraft_core::vote::RaftLeaderId;
use curvine_openraft::openraft_core::OptionalSend;
use curvine_openraft::rpc::RaftClientFactory;
use curvine_openraft::state_machine::SnapshotBuilder;
use curvine_openraft::{
    Config, Entry, IoResult, LabError, LabResponse, LabResult, LogId, RaftNode, RaftUtils,
    SnapshotData, SnapshotFileList, StoredSnapshot,
};
use curvine_raft::proto::raft::{AppliedIndex, FsmState};
use curvine_runtime::common::FileUtils;
use futures::StreamExt;
use log::{debug, error, info, warn};
use tokio::task::spawn_blocking;

struct SmCore {
    applier: JournalApplier,
    node_id: u64,
    session: u64,
    ignore_reply_error: bool,
}

struct ApplyOutput {
    applied: Option<LogId>,
    membership: Option<StoredMembershipOf<Config>>,
    snapshot: Option<StoredSnapshot>,
    op_id: u64,
    responders: Vec<Option<ApplyResponder<Config>>>,
    error: Option<FsError>,
}

impl SmCore {
    fn apply_entries(
        &self,
        entries: Vec<(Entry, Option<ApplyResponder<Config>>)>,
        mut applied: Option<LogId>,
        mut current_membership: StoredMembershipOf<Config>,
    ) -> FsResult<ApplyOutput> {
        let mut responders = Vec::with_capacity(entries.len());
        let mut membership = None;
        let mut watermark = self.applier.get_applied()?;
        let mut barrier = None;
        let mut error: Option<FsError> = None;
        let batch_len = entries.len() as i64;
        let first_log = entries.first().map(|(entry, _)| entry.log_id());
        let first_index = first_log.map_or(0, |id| id.index as i64);
        let first_term = first_log.map_or(0, |id| id.leader_id.term as i64);
        let _ = (batch_len, first_index, first_term);

        crate::fault_point! {
            sync,
            name: "openraft.journal.apply.before_batch",
            description: "Before a committed journal batch is applied",
            context: {
                "node" => self.node_id as i64,
                "index" => first_index,
                "term" => first_term,
                "entries" => batch_len,
            },
        }

        for (entry, responder) in entries {
            let log_id = entry.log_id();
            if let Some(prev) = &applied {
                if log_id.index != prev.index + 1 {
                    error = Some(
                        LabError::invalid(format!(
                            "apply index {} is not the successor of applied index {}",
                            log_id.index, prev.index
                        ))
                        .into(),
                    );
                    break;
                }
            }

            watermark.term = log_id.leader_id.term;
            watermark.index = log_id.index;

            let mut snapshot_dir = None;
            match &entry.payload {
                EntryPayload::Blank => {}

                EntryPayload::Membership(next) => {
                    let stored = StoredMembershipOf::<Config>::new(Some(log_id), next.clone());
                    current_membership = stored.clone();
                    membership = Some(stored);
                }

                EntryPayload::Normal(command) => match self.apply_command(
                    log_id,
                    responder.is_some(),
                    command.as_bytes(),
                    watermark.clone(),
                ) {
                    Ok((next, dir)) => {
                        watermark = next;
                        snapshot_dir = dir;
                    }
                    Err(e) => {
                        error = Some(e.into());
                        break;
                    }
                },
            }

            crate::fault_point! {
                sync,
                name: "openraft.journal.apply.before_watermark",
                description: "Before the applied watermark advances past an entry",
                context: {
                    "node" => self.node_id as i64,
                    "index" => log_id.index as i64,
                    "term" => log_id.leader_id.term as i64,
                },
            }
            if let Err(e) = self.applier.set_applied(watermark.clone()) {
                error = Some(e.into());
                break;
            }
            applied.replace(log_id);
            responders.push(responder);

            if let Some(dir) = snapshot_dir {
                match self.applier.fsm_state_snapshot() {
                    Ok(state) => {
                        barrier = Some((dir, applied, current_membership.clone(), state));
                    }
                    Err(e) => {
                        error = Some(e.into());
                        break;
                    }
                }
            }
        }

        let mut snapshot = None;
        if error.is_none() {
            let applied_index = applied.map_or(0, |id| id.index as i64);
            let _ = applied_index;
            crate::fault_point! {
                sync,
                name: "openraft.journal.apply.after_batch",
                description: "After a committed journal batch is applied",
                context: {
                    "node" => self.node_id as i64,
                    "index" => applied_index,
                    "entries" => batch_len,
                },
            }

            if let Some((dir, applied, membership, state)) = barrier {
                match JournalStateMachine::build_stored_snapshot_sync(
                    self,
                    applied,
                    membership,
                    Some(dir),
                    Some(state),
                ) {
                    Ok(stored) => snapshot = Some(stored),
                    Err(e) => error = Some(e),
                }
            }
        }

        Ok(ApplyOutput {
            applied,
            membership,
            snapshot,
            op_id: watermark.op_id,
            responders,
            error,
        })
    }

    fn apply_command(
        &self,
        log_id: LogId,
        has_responder: bool,
        bytes: &[u8],
        mut watermark: AppliedIndex,
    ) -> LabResult<(AppliedIndex, Option<String>)> {
        if bytes.is_empty() {
            return Ok((watermark, None));
        }

        let batch = match JournalBatch::decode(bytes) {
            Ok(batch) => batch,
            Err(e) if self.ignore_reply_error => {
                error!(
                    "skip failed journal batch deserialization, entry index={}, term={}, error={}",
                    log_id.index, log_id.leader_id.term, e
                );
                return Ok((watermark, None));
            }
            Err(e) => {
                return err_ext!(LabError::other(format!(
                    "failed to decode journal batch: {}",
                    e
                )));
            }
        };

        let skip = has_responder && batch.session_id != 0 && batch.session_id == self.session;
        let batch_len = batch.batch.len();
        let mut snapshot_dir = None;
        for (seq, op) in batch.batch.iter().enumerate() {
            // UfsApplied markers carry the op_id of the replayed entry and may
            // trail the mutations around them; never move the watermark back.
            let op_id = op.op_id();
            if op_id > watermark.op_id {
                watermark.op_id = op_id;
                watermark.rpc_id = op.rpc_id();
            }

            if let JournalEntry::Snapshot(e) = op {
                if e.node_id == self.node_id {
                    if seq + 1 != batch_len {
                        return err_ext!(LabError::other("snapshot should be the last entry"));
                    }
                    if let Err(e) = self.applier.advance_op_ids(op) {
                        return err_ext!(LabError::other(format!(
                            "failed to reserve snapshot op id: {}",
                            e
                        )));
                    }
                    snapshot_dir = Some(e.dir.clone());
                    continue;
                }
            }

            if skip {
                continue;
            }
            let op_id = op.op_id() as i64;
            let _ = op_id;
            crate::fault_point! {
                sync,
                name: "openraft.journal.replay.before_entry",
                description: "Before one journal operation is replayed",
                context: {"node" => self.node_id as i64, "op_id" => op_id},
            }
            let result = self.applier.apply_op(op);
            crate::fault_point! {
                sync,
                name: "openraft.journal.replay.after_entry",
                description: "After one journal operation was replayed",
                context: {"node" => self.node_id as i64, "op_id" => op_id},
            }
            if let Err(e) = result {
                if self.ignore_reply_error {
                    error!(
                        "skip failed journal replay, entry index={}, term={}, journal={:?}, error={}",
                        log_id.index, log_id.leader_id.term, op, e
                    );
                    continue;
                }
                return err_ext!(LabError::other(format!(
                    "failed to apply journal: {:?}: {}",
                    op, e
                )));
            }
        }

        Ok((watermark, snapshot_dir))
    }
}

/// Back-reference the state machine uses to ask for a local snapshot build.
/// The journal builder fills it once the node exists; weak so it never outlives
/// the node.
pub(crate) type RaftSlot = Arc<OnceLock<Weak<RaftNode<RocksLogStorage, JournalStateMachine>>>>;

/// The master metadata store as an openraft state machine.
///
/// Metadata mutations are installed through [`JournalApplier`]. Leader
/// pre-applied batches are skipped only when the submission carried a
/// responder and the batch's writer session matches this node's session;
/// replayed batches (no responder) and batches from other sessions are
/// installed normally.
pub struct JournalStateMachine {
    core: Arc<SmCore>,
    log_storage: RocksLogStorage,
    applied: Option<LogId>,
    membership: StoredMembershipOf<Config>,
    snapshot_policy: SnapshotPolicy,
    raft: RaftSlot,
    monitor: MasterMonitor,
    client_factory: RaftClientFactory,
    leader_create_snapshot: bool,
    snapshot_manager: SnapshotManager,
}

impl JournalStateMachine {
    pub fn new(
        applier: JournalApplier,
        log_storage: RocksLogStorage,
        node_id: u64,
        session: u64,
        monitor: MasterMonitor,
        conf: &JournalConf,
        client_factory: RaftClientFactory,
    ) -> FsResult<Self> {
        if session == 0 {
            return err_box!("journal state machine session must be nonzero");
        }
        applier.reset_storage()?;

        Ok(Self {
            core: Arc::new(SmCore {
                applier,
                node_id,
                session,
                ignore_reply_error: conf.ignore_reply_error,
            }),
            log_storage,
            applied: None,
            membership: StoredMembershipOf::<Config>::default(),
            snapshot_policy: SnapshotPolicy::new(conf),
            raft: Arc::new(OnceLock::new()),
            monitor,
            client_factory,
            leader_create_snapshot: conf.leader_creates_snapshot(),
            snapshot_manager: SnapshotManager::new(conf),
        })
    }

    // Startup replay applies entries before the journal builder installs the
    // raft slot; snapshot policy and reports only run once the slot exists.
    fn raft_ready(&self) -> bool {
        self.raft.get().is_some()
    }

    fn applied_index(log_id: Option<LogId>, op_id: u64) -> AppliedIndex {
        let (term, index) = log_id.map_or((0, 0), |id| (id.leader_id.term, id.index));
        AppliedIndex {
            term,
            index,
            op_id,
            rpc_id: 0,
        }
    }

    fn ufs_log_id(ufs: &AppliedIndex) -> Option<LogId> {
        if ufs.index == 0 {
            return None;
        }
        // node_id is not part of the UFS watermark; LogId only carries its term and index.
        Some(LogId::new(
            <LeaderIdOf<Config> as RaftLeaderId>::new(ufs.term, 0),
            ufs.index,
        ))
    }

    fn build_stored_snapshot_sync(
        core: &SmCore,
        applied: Option<LogId>,
        membership: StoredMembershipOf<Config>,
        checkpoint: Option<String>,
        state: Option<FsmState>,
    ) -> FsResult<StoredSnapshot> {
        let snapshot_id = applied.map(|id| id.index).unwrap_or(0);
        crate::fault_point! {
            sync,
            name: "openraft.snapshot.create.before",
            description: "Before the state machine creates a snapshot",
            context: {
                "node" => core.node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
        }

        let dir = match checkpoint {
            Some(dir) => dir,
            None => core.applier.create_checkpoint(snapshot_id)?,
        };

        let files_data = SnapshotFileList::scan(&dir)?;
        let state = match state {
            Some(state) => state,
            None => core.applier.fsm_state_snapshot()?,
        };

        info!(
            "journal snapshot created: node {}, index {}, dir {}, files {}, bytes {}",
            core.node_id,
            snapshot_id,
            dir,
            files_data.file_count(),
            files_data.file_bytes_str()
        );

        let stored = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: applied,
                last_membership: membership,
            },
            data: SnapshotData {
                node_id: core.node_id,
                files_data,
                ufs_applied: Self::ufs_log_id(&state.ufs_applied),
                op_id: state.applied.op_id,
            },
        };

        crate::fault_point! {
            sync,
            name: "openraft.snapshot.create.after_app_snapshot",
            description: "After the state machine created a snapshot",
            context: {
                "node" => core.node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
        }
        Ok(stored)
    }

    async fn build_stored_snapshot(&self) -> FsResult<StoredSnapshot> {
        let core = self.core.clone();
        let applied = self.applied;
        let membership = self.membership.clone();

        spawn_blocking(move || {
            Self::build_stored_snapshot_sync(&core, applied, membership, None, None)
        })
        .await?
    }

    async fn report_snapshot(&self, stored: &StoredSnapshot) -> bool {
        let dir = stored.data_dir().to_string();
        let index = stored.index();
        let node_id = self.core.node_id;
        let Some(node) = self.raft.get().and_then(|weak| weak.upgrade()) else {
            warn!(
                "journal raft slot is not set, dropping snapshot report for {}",
                dir
            );
            return false;
        };
        if node.raft().is_leader() {
            return true;
        }
        let Some(leader_id) = node.raft().current_leader().await else {
            warn!(
                "skip reporting snapshot {} at index {}: no leader is known",
                dir, index
            );
            return false;
        };
        if leader_id == node_id {
            return true;
        }

        let client = self.client_factory.client(leader_id);
        match client.report_snapshot(stored).await {
            Ok(true) => {
                info!(
                    "report snapshot {} at index {} to leader {} accepted",
                    dir, index, leader_id
                );
                true
            }
            Ok(false) => {
                info!(
                    "report snapshot {} at index {} to leader {} rejected: leader has a newer snapshot",
                    dir, index, leader_id
                );
                true
            }
            Err(e) => {
                warn!(
                    "report snapshot {} at index {} to leader {} failed: {}",
                    dir, index, leader_id, e
                );
                false
            }
        }
    }

    async fn save_snapshot_and_purge(&mut self, snapshot: StoredSnapshot) -> LabResult<()> {
        let dir = snapshot.data_dir().to_string();
        self.log_storage.save_snapshot(snapshot).await?;

        let snapshot_manager = self.snapshot_manager;
        match spawn_blocking(move || snapshot_manager.purge_checkpoint(&dir)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!("purge checkpoint: {}", e),
            Err(e) => warn!("purge checkpoint task failed: {}", e),
        }
        Ok(())
    }

    async fn save_snapshot(
        &mut self,
        prepared: Option<StoredSnapshot>,
    ) -> FsResult<StoredSnapshot> {
        let result = self.save_snapshot_inner(prepared).await;
        self.snapshot_policy.clear_pending();
        result
    }

    async fn save_snapshot_inner(
        &mut self,
        prepared: Option<StoredSnapshot>,
    ) -> FsResult<StoredSnapshot> {
        let creation = prepared.is_none();
        let stored = match prepared {
            Some(stored) => stored,
            None => self.build_stored_snapshot().await?,
        };
        let op_id = stored.data.op_id;
        let node_id = self.core.node_id;
        let snapshot_id = stored.index();
        let _ = (node_id, snapshot_id);
        if creation {
            crate::fault_point! {
                async,
                name: "openraft.snapshot.create.before_log_snapshot",
                description: "Before the snapshot is stored in the log store",
                context: {
                    "node" => node_id as i64,
                    "snapshot_id" => snapshot_id as i64,
                },
                return_error: |fault| async move { Err(curvine_error::FsError::common(fault.message)) },
            }
        }
        self.save_snapshot_and_purge(stored.clone()).await?;
        if creation {
            crate::fault_point! {
                async,
                name: "openraft.snapshot.create.after_log_snapshot",
                description: "After the snapshot was stored in the log store",
                context: {
                    "node" => node_id as i64,
                    "snapshot_id" => snapshot_id as i64,
                },
            }
        }
        self.snapshot_policy.anchor(op_id);
        if !self.leader_create_snapshot && self.raft_ready() && !self.monitor.is_leader() {
            let _ = self.report_snapshot(&stored).await;
        }
        Ok(stored)
    }

    async fn create_snapshot_builder(&mut self, force: bool) -> Option<SnapshotBuilder> {
        if self.monitor.is_leader() {
            let builder = self.reuse_snapshot_builder(force).await;
            self.snapshot_policy.clear_pending();
            return builder;
        }

        if !force {
            let Some(applied) = self.applied else {
                self.snapshot_policy.clear_pending();
                return None;
            };
            let covered = self
                .log_storage
                .last_snapshot_index()
                .await
                .unwrap_or_else(|e| {
                    warn!("cannot inspect the stored snapshot: {}", e);
                    0
                });
            if applied.index <= covered {
                self.snapshot_policy.clear_pending();
                return None;
            }
        }
        Some(self.build_snapshot_builder().await)
    }

    async fn build_snapshot_builder(&mut self) -> SnapshotBuilder {
        let prepared = match self.save_snapshot(None).await {
            Ok(stored) => Ok(stored),
            Err(e) => Err(LabError::other(e)),
        };
        SnapshotBuilder::new(prepared)
    }

    async fn reuse_snapshot_builder(&mut self, force: bool) -> Option<SnapshotBuilder> {
        match self.log_storage.read_snapshot().await {
            Ok(Some(stored)) => Some(SnapshotBuilder::new(Ok(stored))),
            Ok(None) if !force => None,
            Ok(None) => Some(SnapshotBuilder::new(Err(LabError::other(
                "leader has no stored barrier snapshot",
            )))),
            Err(e) => {
                warn!("cannot inspect the stored snapshot: {}", e);
                if force {
                    Some(SnapshotBuilder::new(Err(LabError::other(e))))
                } else {
                    None
                }
            }
        }
    }

    async fn apply_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> FsResult<()> {
        let result = self.apply_snapshot_inner(meta, snapshot).await;
        self.snapshot_policy.clear_pending();
        result
    }

    async fn apply_snapshot_inner(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> FsResult<()> {
        snapshot.files_data.check_ready()?;
        let dir = snapshot.files_data.dir.clone();

        let applied = meta.last_log_id;
        let op_id = snapshot.op_id;
        let ufs_applied = snapshot.ufs_applied;
        let checkpoint_size = snapshot.files_data.file_bytes();

        let node_id = self.core.node_id;
        let snapshot_id = applied.map(|id| id.index).unwrap_or(0);
        let snapshot_id_i64 = snapshot_id as i64;
        let _ = snapshot_id_i64;
        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.before_app_apply",
            description: "Before the state machine applies a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id_i64,
            },
            return_error: |fault| async move { Err(curvine_error::FsError::common(fault.message)) },
        }

        let applier = self.core.applier.clone();
        let restore_dir = dir.clone();
        let (fs_ms, mount_ms) = spawn_blocking(move || {
            applier.restore_checkpoint(snapshot_id, &restore_dir, checkpoint_size, op_id)
        })
        .await??;

        info!(
            "journal snapshot restored: node {}, dir {}, fs_dir_restore={} ms, mount_restore={} ms",
            node_id, dir, fs_ms, mount_ms
        );

        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.before_log_apply",
            description: "Before the log store installs a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id_i64,
            },
            return_error: |fault| async move { Err(curvine_error::FsError::common(fault.message)) },
        }
        self.save_snapshot_and_purge(StoredSnapshot {
            meta: meta.clone(),
            data: snapshot,
        })
        .await?;
        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.after_log_apply",
            description: "After the log store installed a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id_i64,
            },
        }

        let state = FsmState {
            applied: Self::applied_index(applied, op_id),
            ufs_applied: Self::applied_index(ufs_applied, 0),
        };
        self.core.applier.set_fsm_state(state)?;
        self.monitor
            .set_applied_term(applied.map_or(0, |id| id.leader_id.term));

        self.applied = applied;
        self.membership = meta.last_membership.clone();
        self.snapshot_policy.anchor(op_id);

        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.after_app_apply",
            description: "After the state machine applied a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id_i64,
            },
        }

        info!(
            "journal snapshot installed: node {}, applied {:?}, dir {}",
            self.core.node_id, applied, dir
        );
        Ok(())
    }

    async fn apply_entries(
        &mut self,
        batch: Vec<(Entry, Option<ApplyResponder<Config>>)>,
    ) -> FsResult<()> {
        if batch.is_empty() {
            return Ok(());
        }

        let core = self.core.clone();
        let applied = self.applied;
        let membership = self.membership.clone();
        let output =
            spawn_blocking(move || core.apply_entries(batch, applied, membership)).await??;

        self.applied = output.applied;
        if let Some(id) = output.applied {
            self.monitor.set_applied_term(id.leader_id.term);
        }
        if let Some(membership) = output.membership {
            self.membership = membership;
        }
        let mut snapshot_error = None;
        if let Some(snapshot) = output.snapshot {
            match self.save_snapshot(Some(snapshot)).await {
                Ok(_) => {
                    // The barrier checkpoint is already stored; record it with the
                    // openraft engine so raft-log purge can advance. The leader reuses
                    // that stored snapshot, so the build writes nothing new.
                    self.request_snapshot();
                }
                Err(e) => snapshot_error = Some(e),
            }
        }
        let applied_op_id = output.op_id;
        let node_id = self.core.node_id;
        let _ = node_id;
        crate::fault_point! {
            async,
            name: "openraft.journal.apply.before_ack",
            description: "Before applied results are acknowledged to the submitter",
            context: {"node" => node_id as i64},
        }

        // The effect is published before the client is told it happened.
        for responder in output.responders.into_iter().flatten() {
            responder.send(LabResponse::Applied);
        }

        crate::fault_point! {
            async,
            name: "openraft.journal.apply.after_ack",
            description: "After applied results were acknowledged to the submitter",
            context: {"node" => node_id as i64},
        }

        if let Some(error) = snapshot_error.or(output.error) {
            return Err(error);
        }

        if self.raft_ready()
            && !self.monitor.is_leader()
            && self.snapshot_policy.should_snapshot(applied_op_id)
        {
            self.request_snapshot();
        }

        Ok(())
    }

    /// Ask the raft engine for a local snapshot without blocking the apply
    /// task: awaiting the Raft API here could otherwise cycle with a full
    /// state machine command channel.
    fn request_snapshot(&self) {
        let Some(node) = self.raft.get().and_then(|weak| weak.upgrade()) else {
            return;
        };
        tokio::spawn(async move {
            if let Err(e) = node.trigger_snapshot().await {
                warn!("openraft journal snapshot trigger failed: {}", e);
            }
        });
    }
}

impl curvine_openraft::snapshot::SnapshotReportHandler for JournalStateMachine {
    async fn handle_report_snapshot(&mut self, snapshot: StoredSnapshot) -> LabResult<bool> {
        let node_id = snapshot.data.node_id;
        let dir = snapshot.data_dir().to_string();
        let index = snapshot.index();
        if self.leader_create_snapshot {
            debug!(
                "reject snapshot report from node id {}, dir {}, index {}: leader creates snapshots",
                node_id, dir, index
            );
            return Ok(false);
        }
        let registered = self.log_storage.last_snapshot_index().await?;
        let applied = self.applied.map_or(0, |id| id.index);
        if index < registered || index > applied {
            info!(
                "reject snapshot report from node id {}, dir {}, index {}: registered index is {}, applied index is {}",
                node_id, dir, index, registered, applied
            );
            return Ok(false);
        }

        self.save_snapshot_and_purge(snapshot).await?;
        info!(
            "register snapshot from node id {}, dir {}, index {}",
            node_id, dir, index
        );
        self.request_snapshot();
        Ok(true)
    }

    async fn remove_unselected_staging_dir(&mut self, dir: &str) {
        match self.log_storage.read_snapshot().await {
            Ok(Some(current)) if RaftUtils::same_directory(current.data_dir(), dir) => return,
            Ok(_) => {}
            Err(e) => {
                warn!("keeping unselected snapshot checkpoint {}: {}", dir, e);
                return;
            }
        }
        let root = self.core.applier.checkpoint_dir();
        let dir = match RaftUtils::confined_dir(&root, dir) {
            Ok(dir) => dir,
            Err(e) => {
                warn!("refusing to remove snapshot checkpoint {}: {}", dir, e);
                return;
            }
        };
        let _ = spawn_blocking(move || {
            if let Err(e) = FileUtils::delete_path(&dir, true) {
                warn!("failed to remove snapshot checkpoint {}: {}", dir, e);
            }
        })
        .await;
    }
}

impl RaftStateMachine<Config> for JournalStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<Config>), io::Error> {
        Ok((self.applied, self.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<Config>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut batch = vec![];
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        self.apply_entries(batch).await.map_err(io::Error::other)
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<SnapshotBuilder> {
        self.create_snapshot_builder(force).await
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        match self.create_snapshot_builder(true).await {
            Some(builder) => builder,
            None => SnapshotBuilder::new(Err(LabError::other("snapshot builder unavailable"))),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> IoResult<()> {
        self.apply_snapshot(meta, snapshot)
            .await
            .map_err(io::Error::other)
    }

    async fn get_current_snapshot(&mut self) -> IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
        self.log_storage
            .read_snapshot()
            .await
            .map(|snapshot| snapshot.map(Into::into))
            .map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    use curvine_config::{ClusterConf, JournalConf, MasterConf};
    use curvine_model::MkdirOptsBuilder;
    use curvine_openraft::openraft_core::storage::RaftSnapshotBuilder;
    use curvine_openraft::openraft_core::type_config::alias::MembershipOf;
    use curvine_openraft::snapshot::SnapshotReportHandler;
    use curvine_openraft::{LabCommand, LabNode};
    use curvine_raft::raft::RoleState;
    use curvine_rocksdb::DBConf;
    use curvine_runtime::common::{DurationUnit, Utils};
    use futures::stream;

    use super::*;
    use crate::master::fs::MasterFilesystem;
    use crate::master::journal::{
        JournalBatch, JournalEntry, JournalSystem, MkdirEntry, SnapshotEntry, UfsAppliedEntry,
    };
    use crate::master::meta::inode::InodeDir;

    fn test_conf(name: &str, ignore_reply_error: bool) -> (ClusterConf, PathBuf) {
        let root =
            std::env::temp_dir().join(format!("curvine-journal-sm-{}-{}", name, Utils::rand_id()));
        let conf = ClusterConf {
            testing: true,
            format_master: true,
            master: MasterConf {
                meta_dir: root.join("meta").to_str().unwrap().into(),
                ..Default::default()
            },
            journal: JournalConf {
                journal_dir: root.join("journal").to_str().unwrap().into(),
                io_threads: 1,
                worker_threads: 2,
                ignore_reply_error,
                ..JournalConf::with_test()
            },
            ..Default::default()
        };
        (conf, root)
    }

    struct Env {
        root: PathBuf,
        conf: ClusterConf,
        js: JournalSystem,
        fs: MasterFilesystem,
        sm: JournalStateMachine,
    }

    impl Env {
        fn new(name: &str, ignore_reply_error: bool, session: u64) -> Self {
            Self::new_with(name, ignore_reply_error, session, |_| {})
        }

        fn new_with(
            name: &str,
            ignore_reply_error: bool,
            session: u64,
            edit: impl FnOnce(&mut JournalConf),
        ) -> Self {
            let (mut conf, root) = test_conf(name, ignore_reply_error);
            edit(&mut conf.journal);
            let js = JournalSystem::from_conf(&conf).unwrap();
            let fs = js.fs();
            let sm = Self::build_sm(&conf, &js, &fs, &root, session);
            Self {
                root,
                conf,
                js,
                fs,
                sm,
            }
        }

        fn build_sm(
            conf: &ClusterConf,
            js: &JournalSystem,
            fs: &MasterFilesystem,
            root: &Path,
            session: u64,
        ) -> JournalStateMachine {
            let fsm_state = Arc::new(Mutex::new(FsmState::default()));
            let applier =
                JournalApplier::new(fs.fs_dir.clone(), js.mount_manager(), fsm_state).unwrap();
            let log_dir = root.join(format!("openraft-log-{}", Utils::rand_id()));
            std::fs::create_dir_all(&log_dir).unwrap();
            let log_storage =
                RocksLogStorage::new(DBConf::new(log_dir.to_str().unwrap()), true).unwrap();
            let client_factory = RaftClientFactory::new(
                conf.journal.create_runtime(),
                &conf.journal,
                curvine_openraft::JournalConfExt::get_group(&conf.journal).unwrap(),
            )
            .unwrap();
            JournalStateMachine::new(
                applier,
                log_storage,
                1,
                session,
                fs.master_monitor.clone(),
                &conf.journal,
                client_factory,
            )
            .unwrap()
        }

        fn shutdown(self) {
            let Self {
                root,
                conf: _,
                js,
                fs,
                sm,
            } = self;
            drop(sm);
            drop(fs);
            std::thread::spawn(move || js.shutdown()).join().unwrap();
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    fn log_id_at(index: u64, term: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 1), index)
    }

    fn log_id(index: u64) -> LogId {
        log_id_at(index, 1)
    }

    fn blank(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Blank)
    }

    fn normal_at(index: u64, term: u64, batch: &JournalBatch) -> Entry {
        <Entry as RaftEntry>::new(
            log_id_at(index, term),
            EntryPayload::Normal(LabCommand::new(batch.encode().unwrap())),
        )
    }

    fn normal(index: u64, batch: &JournalBatch) -> Entry {
        normal_at(index, 1, batch)
    }

    fn corrupt(index: u64) -> Entry {
        <Entry as RaftEntry>::new(
            log_id(index),
            EntryPayload::Normal(LabCommand::new(b"corrupt".to_vec())),
        )
    }

    fn mkdir_batch(path: &str, op_id: u64, session_id: u64) -> JournalBatch {
        let mut batch = JournalBatch::new(1);
        batch.session_id = session_id;
        batch.push(JournalEntry::Mkdir(MkdirEntry {
            op_id,
            rpc_id: 0,
            path: path.to_string(),
            dir: InodeDir::with_opts(100 + op_id as i64, 0, MkdirOptsBuilder::new().build()),
        }));
        batch
    }

    fn membership_config() -> MembershipOf<Config> {
        MembershipOf::<Config>::new(
            vec![BTreeSet::from([1])],
            BTreeMap::from([(1, LabNode::new("a", 1))]),
        )
        .unwrap()
    }

    fn membership(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Membership(membership_config()))
    }

    fn batch(entries: Vec<Entry>) -> Vec<Result<EntryResponder<Config>, io::Error>> {
        entries.into_iter().map(|entry| Ok((entry, None))).collect()
    }

    #[tokio::test]
    async fn replays_matching_session_batches_without_responder() {
        let mut env = Env::new("replay", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![
                normal(1, &mkdir_batch("/replayed", 11, 42)),
                membership(2),
                blank(3),
            ])))
            .await
            .unwrap();

        assert!(fs.exists("/replayed").unwrap());
        let (applied, stored) = env.sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(3)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        let state = env.sm.core.applier.fsm_state_snapshot().unwrap();
        assert_eq!(state.applied.index, 3);
        assert_eq!(state.applied.op_id, 11);

        env.shutdown();
    }

    #[tokio::test]
    async fn lagging_ufs_marker_does_not_regress_applied_op_id() {
        let mut env = Env::new("op-id-monotonic", false, 42);

        let mut mixed = JournalBatch::new(1);
        mixed.push(JournalEntry::Mkdir(MkdirEntry {
            op_id: 20,
            rpc_id: 7,
            path: "/newer".to_string(),
            dir: InodeDir::with_opts(200, 0, MkdirOptsBuilder::new().build()),
        }));
        mixed.push(JournalEntry::UfsApplied(UfsAppliedEntry {
            op_id: 11,
            rpc_id: 0,
            term: 1,
            index: 1,
        }));
        env.sm
            .apply(stream::iter(batch(vec![normal(1, &mixed)])))
            .await
            .unwrap();

        let state = env.sm.core.applier.fsm_state_snapshot().unwrap();
        assert_eq!(state.applied.op_id, 20);
        assert_eq!(state.applied.rpc_id, 7);
        assert_eq!(state.applied.index, 1);

        env.shutdown();
    }

    #[tokio::test]
    async fn non_consecutive_apply_fails() {
        let mut env = Env::new("consecutive", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/first", 11, 0),
            )])))
            .await
            .unwrap();

        let duplicate = env
            .sm
            .apply(stream::iter(batch(vec![normal_at(
                1,
                2,
                &mkdir_batch("/duplicate", 12, 0),
            )])))
            .await
            .unwrap_err();
        assert!(
            duplicate.to_string().contains("not the successor"),
            "unexpected error: {duplicate}"
        );
        assert!(!fs.exists("/duplicate").unwrap());

        let gap = env
            .sm
            .apply(stream::iter(batch(vec![normal(
                3,
                &mkdir_batch("/gap", 13, 0),
            )])))
            .await
            .unwrap_err();
        assert!(
            gap.to_string().contains("not the successor"),
            "unexpected error: {gap}"
        );
        assert!(!fs.exists("/gap").unwrap());
        assert_eq!(env.sm.applied_state().await.unwrap().0, Some(log_id(1)));

        env.shutdown();
    }

    #[tokio::test]
    async fn corrupt_batch_follows_ignore_reply_error() {
        let mut skip = Env::new("corrupt-skip", true, 42);
        skip.sm
            .apply(stream::iter(batch(vec![corrupt(1)])))
            .await
            .unwrap();
        assert_eq!(skip.sm.applied_state().await.unwrap().0, Some(log_id(1)));
        assert_eq!(
            skip.sm
                .core
                .applier
                .fsm_state_snapshot()
                .unwrap()
                .applied
                .index,
            1
        );
        skip.shutdown();

        let mut fail = Env::new("corrupt-fail", false, 42);
        let err = fail
            .sm
            .apply(stream::iter(batch(vec![corrupt(1)])))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to decode journal batch"),
            "unexpected error: {err}"
        );
        assert_eq!(fail.sm.applied_state().await.unwrap().0, None);
        assert_eq!(
            fail.sm
                .core
                .applier
                .fsm_state_snapshot()
                .unwrap()
                .applied
                .index,
            0
        );
        fail.shutdown();
    }

    #[tokio::test]
    async fn snapshot_round_trip_restores_metadata_and_op_watermark() {
        let mut env = Env::new("snapshot", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/keep", 11, 0),
            )])))
            .await
            .unwrap();
        let mut builder = env.sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        drop(builder);
        assert_eq!(snapshot.meta.last_log_id, Some(log_id(1)));
        assert_eq!(snapshot.snapshot.op_id, 11);

        env.sm
            .apply(stream::iter(batch(vec![normal(
                2,
                &mkdir_batch("/gone", 12, 0),
            )])))
            .await
            .unwrap();
        assert!(fs.exists("/gone").unwrap());

        RaftStateMachine::install_snapshot(&mut env.sm, &snapshot.meta, snapshot.snapshot.clone())
            .await
            .unwrap();

        assert!(fs.exists("/keep").unwrap());
        assert!(!fs.exists("/gone").unwrap());
        assert_eq!(env.sm.applied_state().await.unwrap().0, Some(log_id(1)));
        let state = env.sm.core.applier.fsm_state_snapshot().unwrap();
        assert_eq!(state.applied.index, 1);
        assert_eq!(state.applied.op_id, 11);
        let current = env.sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta.last_log_id, Some(log_id(1)));

        env.shutdown();
    }

    #[tokio::test]
    async fn snapshot_install_reserves_op_id_from_snapshot() {
        let mut env = Env::new("snapshot-op-id", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/keep", 11, 0),
            )])))
            .await
            .unwrap();
        let mut builder = env.sm.get_snapshot_builder().await;
        let mut snapshot = builder.build_snapshot().await.unwrap();
        drop(builder);
        snapshot.snapshot.op_id = 500;

        RaftStateMachine::install_snapshot(&mut env.sm, &snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();

        assert_eq!(
            env.sm
                .core
                .applier
                .fsm_state_snapshot()
                .unwrap()
                .applied
                .op_id,
            500
        );
        assert_eq!(fs.fs_dir().read().next_op_id(), 501);

        env.shutdown();
    }

    #[tokio::test]
    async fn leader_snapshot_entry_saves_snapshot_and_ignores_other_nodes() {
        let mut env = Env::new("snapshot-entry", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/snap", 11, 0),
            )])))
            .await
            .unwrap();
        let checkpoint = env.sm.core.applier.create_checkpoint(1).unwrap();

        let mut snapshot_batch = JournalBatch::new(2);
        snapshot_batch.push(JournalEntry::Snapshot(SnapshotEntry {
            op_id: 12,
            rpc_id: 0,
            node_id: 1,
            dir: checkpoint.clone(),
        }));
        env.sm
            .apply(stream::iter(batch(vec![normal(2, &snapshot_batch)])))
            .await
            .unwrap();

        let stored = env.sm.log_storage.read_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.meta.last_log_id, Some(log_id(2)));
        assert_eq!(stored.data.files_data.dir, checkpoint);
        assert_eq!(stored.data.op_id, 12);
        stored.data.files_data.check_ready().unwrap();
        assert_eq!(
            env.sm
                .core
                .applier
                .fsm_state_snapshot()
                .unwrap()
                .applied
                .op_id,
            12
        );
        assert_eq!(fs.fs_dir().read().next_op_id(), 13);
        assert!(env.sm.try_create_snapshot_builder(false).await.is_none());

        let other_checkpoint = env.sm.core.applier.create_checkpoint(2).unwrap();
        let mut other_batch = JournalBatch::new(3);
        other_batch.push(JournalEntry::Snapshot(SnapshotEntry {
            op_id: 13,
            rpc_id: 0,
            node_id: 2,
            dir: other_checkpoint,
        }));
        env.sm
            .apply(stream::iter(batch(vec![normal(3, &other_batch)])))
            .await
            .unwrap();
        let stored = env.sm.log_storage.read_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.index(), 2);
        assert_eq!(stored.data.files_data.dir, checkpoint);

        let mut trailing = JournalBatch::new(4);
        trailing.push(JournalEntry::Snapshot(SnapshotEntry {
            op_id: 14,
            rpc_id: 0,
            node_id: 1,
            dir: env.sm.core.applier.create_checkpoint(3).unwrap(),
        }));
        trailing.push(JournalEntry::Mkdir(MkdirEntry {
            op_id: 15,
            rpc_id: 0,
            path: "/after".to_string(),
            dir: InodeDir::with_opts(300, 0, MkdirOptsBuilder::new().build()),
        }));
        let err = env
            .sm
            .apply(stream::iter(batch(vec![normal(4, &trailing)])))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("snapshot should be the last entry"),
            "unexpected error: {err}"
        );
        assert!(!fs.exists("/after").unwrap());
        assert_eq!(
            env.sm
                .log_storage
                .read_snapshot()
                .await
                .unwrap()
                .unwrap()
                .index(),
            2
        );

        env.shutdown();
    }

    #[tokio::test]
    async fn automatic_snapshot_does_not_wait_for_ufs_watermark() {
        let mut env = Env::new("ufs-barrier", false, 42);

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/a", 11, 0),
            )])))
            .await
            .unwrap();
        // The UFS watermark only clamps purge; it must not hold back automatic
        // snapshots, which are gated on the applied index alone.
        assert!(env.sm.try_create_snapshot_builder(false).await.is_some());
        assert!(env.sm.try_create_snapshot_builder(true).await.is_some());

        let mut marker = JournalBatch::new(2);
        marker.push(JournalEntry::UfsApplied(UfsAppliedEntry {
            op_id: 12,
            rpc_id: 0,
            term: 1,
            index: 2,
        }));
        env.sm
            .apply(stream::iter(batch(vec![normal(2, &marker)])))
            .await
            .unwrap();

        assert!(env.sm.try_create_snapshot_builder(false).await.is_some());

        env.shutdown();
    }

    #[tokio::test]
    async fn leader_snapshot_reuses_the_stored_barrier_snapshot() {
        let mut env = Env::new("leader-reuse", false, 42);
        let fs = env.fs.clone();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/snap", 11, 0),
            )])))
            .await
            .unwrap();

        env.fs.master_monitor.set_role_for_test(RoleState::Leader);
        assert!(env.sm.try_create_snapshot_builder(false).await.is_none());

        let checkpoint = env.sm.core.applier.create_checkpoint(1).unwrap();
        let mut snapshot_batch = JournalBatch::new(2);
        snapshot_batch.push(JournalEntry::Snapshot(SnapshotEntry {
            op_id: 12,
            rpc_id: 0,
            node_id: 1,
            dir: checkpoint.clone(),
        }));
        env.sm
            .apply(stream::iter(batch(vec![normal(2, &snapshot_batch)])))
            .await
            .unwrap();

        env.sm
            .apply(stream::iter(batch(vec![normal(
                3,
                &mkdir_batch("/after", 13, 0),
            )])))
            .await
            .unwrap();
        assert!(fs.exists("/after").unwrap());

        let mut builder = env.sm.try_create_snapshot_builder(false).await.unwrap();
        let snapshot = builder.build_snapshot().await.unwrap();
        assert_eq!(snapshot.meta.last_log_id, Some(log_id(2)));
        assert_eq!(snapshot.snapshot.files_data.dir, checkpoint);
        assert_eq!(
            env.sm
                .log_storage
                .read_snapshot()
                .await
                .unwrap()
                .unwrap()
                .index(),
            2
        );

        env.shutdown();
    }

    #[tokio::test]
    async fn stale_snapshot_report_is_rejected_without_overwriting_newer_snapshot() {
        let mut env = Env::new_with("stale-report", false, 42, |conf| {
            conf.leader_create_snapshot = Some(false);
        });
        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/one", 11, 0),
            )])))
            .await
            .unwrap();

        let newer_dir = env.sm.core.applier.create_checkpoint(2).unwrap();
        let newer = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(2)),
                last_membership: env.sm.membership.clone(),
            },
            data: SnapshotData {
                node_id: 2,
                files_data: SnapshotFileList::scan(&newer_dir).unwrap(),
                ufs_applied: None,
                op_id: 12,
            },
        };
        assert!(!env.sm.handle_report_snapshot(newer.clone()).await.unwrap());
        assert!(env.sm.log_storage.read_snapshot().await.unwrap().is_none());

        env.sm
            .apply(stream::iter(batch(vec![blank(2)])))
            .await
            .unwrap();
        assert!(env.sm.handle_report_snapshot(newer.clone()).await.unwrap());

        let stale_dir = env.sm.core.applier.create_checkpoint(1).unwrap();
        let stale = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(1)),
                last_membership: env.sm.membership.clone(),
            },
            data: SnapshotData {
                node_id: 3,
                files_data: SnapshotFileList::scan(&stale_dir).unwrap(),
                ufs_applied: None,
                op_id: 11,
            },
        };
        assert!(!env.sm.handle_report_snapshot(stale).await.unwrap());

        // A rejected report hands its staging directory to the state machine,
        // which removes it unless it is the selected snapshot.
        env.sm.remove_unselected_staging_dir(&stale_dir).await;

        let current = env.sm.log_storage.read_snapshot().await.unwrap().unwrap();
        assert_eq!(current.index(), 2);
        assert_eq!(current.data.node_id, 2);
        assert_eq!(current.data_dir(), newer_dir);
        assert!(
            !std::path::Path::new(&stale_dir).exists(),
            "an unselected rejected checkpoint {} must be removed",
            stale_dir
        );

        env.sm.remove_unselected_staging_dir(&newer_dir).await;
        assert!(
            std::path::Path::new(&newer_dir).exists(),
            "the selected snapshot checkpoint {} must be kept",
            newer_dir
        );

        env.shutdown();
    }

    #[tokio::test]
    async fn rejected_report_cleanup_removes_only_confined_unselected_checkpoints() {
        let mut env = Env::new_with("report-cleanup", false, 42, |conf| {
            conf.leader_create_snapshot = Some(true);
        });

        let downloaded = env.sm.core.applier.create_checkpoint(1).unwrap();
        let reported = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(1)),
                last_membership: env.sm.membership.clone(),
            },
            data: SnapshotData {
                node_id: 2,
                files_data: SnapshotFileList::scan(&downloaded).unwrap(),
                ufs_applied: None,
                op_id: 11,
            },
        };
        assert!(!env.sm.handle_report_snapshot(reported).await.unwrap());
        env.sm.remove_unselected_staging_dir(&downloaded).await;
        assert!(
            !Path::new(&downloaded).exists(),
            "the staging checkpoint {} of a leader-rejected report must be removed",
            downloaded
        );

        let outside = env.root.join("outside-checkpoint");
        std::fs::create_dir_all(&outside).unwrap();
        let outside = outside.to_str().unwrap().to_string();
        env.sm.remove_unselected_staging_dir(&outside).await;
        assert!(
            Path::new(&outside).exists(),
            "a directory outside the checkpoint root must not be removed: {}",
            outside
        );

        env.shutdown();
    }

    #[tokio::test]
    async fn follower_requests_snapshot_after_op_threshold_and_freezes() {
        let mut env = Env::new_with("snapshot-follower", false, 42, |conf| {
            conf.snapshot_entries = 1;
            conf.snapshot_min_interval = DurationUnit::new(10 * DurationUnit::MINUTE);
        });
        env.sm.raft.set(Weak::new()).unwrap();
        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/a", 1, 0),
            )])))
            .await
            .unwrap();
        assert_eq!(env.sm.snapshot_policy.last_op_id(), 0);

        env.sm
            .apply(stream::iter(batch(vec![normal(
                2,
                &mkdir_batch("/b", 2, 0),
            )])))
            .await
            .unwrap();
        assert_eq!(env.sm.snapshot_policy.last_op_id(), 2);

        env.sm
            .apply(stream::iter(batch(vec![
                normal(3, &mkdir_batch("/c", 3, 0)),
                normal(4, &mkdir_batch("/d", 4, 0)),
            ])))
            .await
            .unwrap();
        assert_eq!(
            env.sm.snapshot_policy.last_op_id(),
            2,
            "the freeze window must hold back another request"
        );

        env.shutdown();
    }

    #[tokio::test]
    async fn leader_does_not_trigger_the_follower_snapshot_policy() {
        let mut env = Env::new_with("snapshot-leader", false, 42, |conf| {
            conf.snapshot_entries = 1;
            conf.snapshot_min_interval = DurationUnit::new(0);
        });
        env.sm.raft.set(Weak::new()).unwrap();
        env.fs.master_monitor.set_role_for_test(RoleState::Leader);

        for (index, (path, op_id)) in [("/a", 1), ("/b", 2), ("/c", 3)].into_iter().enumerate() {
            env.sm
                .apply(stream::iter(batch(vec![normal(
                    index as u64 + 1,
                    &mkdir_batch(path, op_id, 0),
                )])))
                .await
                .unwrap();
        }
        assert_eq!(env.sm.snapshot_policy.last_op_id(), 0);

        env.shutdown();
    }

    #[tokio::test]
    async fn startup_replay_does_not_consume_the_snapshot_policy() {
        let mut env = Env::new_with("snapshot-recovery", false, 42, |conf| {
            conf.snapshot_entries = 1;
            conf.snapshot_min_interval = DurationUnit::new(0);
        });

        env.sm
            .apply(stream::iter(batch(vec![
                normal(1, &mkdir_batch("/a", 1, 0)),
                normal(2, &mkdir_batch("/b", 2, 0)),
            ])))
            .await
            .unwrap();
        assert_eq!(
            env.sm.snapshot_policy.last_op_id(),
            0,
            "startup replay must not trigger or consume the snapshot policy"
        );

        env.sm.raft.set(Weak::new()).unwrap();
        env.sm
            .apply(stream::iter(batch(vec![normal(
                3,
                &mkdir_batch("/c", 3, 0),
            )])))
            .await
            .unwrap();
        assert_eq!(env.sm.snapshot_policy.last_op_id(), 3);

        env.shutdown();
    }

    #[tokio::test]
    async fn construction_discards_uncommitted_pre_applied_writes() {
        let mut env = Env::new("reset-on-construct", false, 42);
        let fs = env.fs.clone();
        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/committed", 11, 0),
            )])))
            .await
            .unwrap();
        env.sm
            .core
            .applier
            .apply_op(&JournalEntry::Mkdir(MkdirEntry {
                op_id: 12,
                rpc_id: 0,
                path: "/uncommitted".to_string(),
                dir: InodeDir::with_opts(212, 0, MkdirOptsBuilder::new().build()),
            }))
            .unwrap();
        assert!(fs.exists("/uncommitted").unwrap());

        let fresh = Env::build_sm(&env.conf, &env.js, &env.fs, &env.root, 43);
        let old = std::mem::replace(&mut env.sm, fresh);
        drop(old);
        assert!(!fs.exists("/uncommitted").unwrap());
        assert!(!fs.exists("/committed").unwrap());

        env.sm
            .apply(stream::iter(batch(vec![normal(
                1,
                &mkdir_batch("/committed", 11, 0),
            )])))
            .await
            .unwrap();
        assert!(fs.exists("/committed").unwrap());
        assert!(!fs.exists("/uncommitted").unwrap());

        env.shutdown();
    }
}
