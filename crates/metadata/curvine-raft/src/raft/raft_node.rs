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

#![allow(clippy::too_many_arguments)]

use crate::conf::{JournalConf, JournalConfExt};
use crate::proto::raft::*;
use crate::raft::raft_error::RaftError;
use crate::raft::raft_server::RetryState;
use crate::raft::recovery::{PeerSessions, Recovery, SessionEvent};
use crate::raft::storage::{AppStorage, ApplyMsg, LogStorage, PeerStorage};
use crate::raft::*;
use crate::utils::SerdeUtils;
use curvine_core_error::{err_ext, ErrorExt};
use curvine_io::DataSlice;
use curvine_net::net::InetAddr;
use curvine_rpc::client::dispatch::{Callback, Envelope};
use curvine_rpc::message::{Builder, RefMessage, ResponseStatus};
use curvine_runtime::common::{DurationUnit, LocalTime, TimeSpent, Utils};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::channel::{CallChannel, CallReceiver};
use log::{debug, error, info, warn};
use prost::Message as PMessage;
use raft::eraftpb::{ConfChange, Entry, EntryType, MessageType, Snapshot};
use raft::prelude::ConfChangeType;
use raft::{Progress, ProgressState, RawNode, Ready, SoftState, StateRole};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{interval, MissedTickBehavior};

struct ProposeApply {
    response: ProposeResponse,
    apply_done: Option<CallReceiver<RaftResult<()>>>,
}

struct PendingReady {
    ready: Ready,
    soft_state: Option<SoftState>,
    demoted: bool,
}

/// A role transition handed to the store, waiting for the store's
/// acknowledgment. The driver no longer blocks on the store (#1930):
/// `begin_role_change` defers the store call to a pump task and parks the
/// completion here; `run0` observes the head of this FIFO and publishes the
/// role only after the store acks.
struct PendingRoleChange {
    soft_state: SoftState,
    /// The raft term the transition was issued in. A promotion publishes only
    /// while this node still leads in that same term.
    term: u64,
    /// Whether the transition demoted this member. The bookkeeping that used
    /// to run behind the store call inline runs at completion instead.
    demoted: bool,
    done: oneshot::Receiver<RaftResult<()>>,
}

/// A store role change issued by the driver, plus the channel the pump task
/// answers on. The pump calls `role_change` strictly in issue order. The
/// demotion's completion-time reinstall (reset + scan) is issued separately
/// by the driver from `complete_role_change`, so it is not part of this
/// sequence.
type RoleChangeJob = (StateRole, oneshot::Sender<RaftResult<()>>);

fn is_leader_contact_message(message_type: MessageType) -> bool {
    matches!(
        message_type,
        MessageType::MsgAppend | MessageType::MsgHeartbeat | MessageType::MsgSnapshot
    )
}

fn snapshot_carries_metadata(snapshot: &Snapshot) -> bool {
    SnapshotData::decode(snapshot.get_data())
        .map(|data| data.snapshot_id != 0 || data.files_data.is_some() || data.bytes_data.is_some())
        .unwrap_or(true)
}
/// A caller callback parked in the driver, together with the raft term in
/// which the propose was accepted. The term lets `apply_committed_entries`
/// decide whether to answer a caller from local evidence ("this entry is the
/// one proposed here in this term, and it has committed") instead of the
/// node's current leadership role.
struct PendingPropose {
    sender: Callback,
    term: u64,
    /// The handler that enqueued this propose ran on this node, so the FSM
    /// already contains its mutation. Carries the metadata-restore epoch the
    /// handler sampled; apply skips the replay only while that epoch is still
    /// current, because a snapshot restore in between discards the mutation.
    /// A propose forwarded from another master keeps this `None` and must be
    /// replayed.
    proposer_epoch: Option<u64>,
}

type PendingPromises = HashMap<i64, PendingPropose>;

pub struct RaftNode<A, B>
where
    A: LogStorage,
    B: AppStorage,
{
    rt: Arc<Runtime>,

    // raft-rs node
    raw: RawNode<PeerStorage<A, B>>,

    client: RaftClient,

    session: u64,
    peer_sessions: PeerSessions,
    heartbeat_sequence: u64,
    session_sender: mpsc::UnboundedSender<SessionEvent>,
    session_receiver: mpsc::UnboundedReceiver<SessionEvent>,
    recovery: Recovery,
    pending_ready: Option<PendingReady>,
    snapshot_done: Option<tokio::sync::oneshot::Receiver<RaftResult<()>>>,
    pending_role_changes: VecDeque<PendingRoleChange>,
    role_change_pump: Option<mpsc::UnboundedSender<RoleChangeJob>>,

    storage: PeerStorage<A, B>,

    receiver: mpsc::Receiver<Envelope>,

    #[allow(unused)]
    sender: mpsc::Sender<Envelope>,

    // raft node group
    group: RaftGroup,

    role_monitor: RoleMonitor,

    tick_interval: Duration,

    max_batch_size: usize,

    snapshot_interval_ms: u64,

    snapshot_min_interval_ms: u64,

    snapshot_entries: u64,

    last_snapshot_ms: u64,

    last_snapshot_op_id: u64,

    // Dedup cache shared with the rpc handlers. Entries are inserted as
    // `RetryState::InFlight` when the request reaches the node and flipped to
    // `RetryState::Committed` once the entry is applied.
    retry_cache: RetryCache,
}

impl<A, B> RaftNode<A, B>
where
    A: LogStorage,
    B: AppStorage,
{
    // Create a leader node.
    pub async fn new_candidate(
        rt: Arc<Runtime>,
        conf: &JournalConf,
        log_store: A,
        app_store: B,
        role_monitor: RoleMonitor,
        receiver: mpsc::Receiver<Envelope>,
        sender: mpsc::Sender<Envelope>,
        retry_cache: RetryCache,
        logger: &slog::Logger,
    ) -> RaftResult<Self> {
        let group = RaftGroup::from_conf(conf);
        let id = group.get_node_id(&conf.local_addr())?;
        let recovery = Recovery::load(conf, id)?;

        let client = RaftClient::new(rt.clone(), &group, conf.new_client_conf());
        let snapshot_interval_ms = DurationUnit::from_str(&conf.snapshot_interval)
            .unwrap()
            .as_millis();
        let snapshot_entries = conf.snapshot_entries;
        let tick_interval = Duration::from_millis(conf.raft_tick_interval_ms);
        let max_batch_size = conf.raft_batch_size.max(1);

        let storage = PeerStorage::new(rt.clone(), id, log_store, app_store, client.clone(), conf);
        let storage_recovery = storage.recovery_state()?;
        recovery.validate_storage(id, storage_recovery)?;
        if recovery.active && storage_recovery != Some(id) {
            storage.set_recovery_state(Some(id))?;
        }
        let last_applied = Self::install_snapshot(&storage, group.voters()).await?;
        let last_snapshot_op_id = storage.get_fsm_state().op_id();
        let config = conf.new_raft_conf(id, last_applied);
        config.validate()?;

        let raw = RawNode::new(&config, storage.clone(), logger)?;
        let (session_sender, session_receiver) = mpsc::unbounded_channel();
        // raw.raft.become_candidate();

        let node = Self {
            rt,
            raw,
            client,
            session: Utils::rand_id(),
            peer_sessions: PeerSessions::default(),
            heartbeat_sequence: 0,
            session_sender,
            session_receiver,
            recovery,
            pending_ready: None,
            snapshot_done: None,
            pending_role_changes: VecDeque::new(),
            role_change_pump: None,
            storage,
            receiver,
            sender,
            group,
            role_monitor,
            tick_interval,
            max_batch_size,
            snapshot_interval_ms,
            snapshot_min_interval_ms: conf.snapshot_min_interval.as_millis(),
            snapshot_entries,
            last_snapshot_ms: LocalTime::mills(),
            last_snapshot_op_id,
            retry_cache,
        };

        Ok(node)
    }

    // Check whether recovery from snapshot is required.
    pub async fn install_snapshot(ps: &PeerStorage<A, B>, voters: Vec<u64>) -> RaftResult<u64> {
        info!("init raft state: {:?}", ps.log_store.initial_state()?);

        let spend = TimeSpent::new();

        crate::fault_point! {
            async,
            name: "raft.recovery.before_install",
            description: "Before startup recovery installs a snapshot or resets the store",
            context: {"node" => ps.id as i64},
        }
        match ps.log_store.latest_snapshot()? {
            None => {
                // The metadata store is a derived cache. Without a snapshot
                // there is no trusted base: the DB can contain leader-first
                // writes that never reached the committed log, and replay only
                // adds entries. Rebuild from the journal instead of preserving
                // the local DB.
                let first_index = ps.log_store.first_index().map_err(RaftError::raft)?;
                if first_index > LOG_START_INDEX + 1 {
                    return err_ext!(RaftError::other(
                        format!(
                            "journal is compacted to index {} but no snapshot is registered; \
                             the local metadata store cannot be rebuilt from the log and must \
                             not be trusted; recover this member from peers",
                            first_index
                        )
                        .into(),
                    ));
                }

                crate::fault_point! {
                    async,
                    name: "raft.recovery.no_snapshot.before_reset",
                    description: "Before the metadata store is discarded for a full journal replay",
                    context: {"node" => ps.id as i64, "first_index" => first_index as i64},
                }
                let mut snapshot = Snapshot::default();
                snapshot.mut_metadata().mut_conf_state().voters = voters;
                ps.log_store.apply_snapshot(snapshot.clone())?;
                ps.app_store.reset().await?;
                crate::fault_point! {
                    async,
                    name: "raft.recovery.no_snapshot.after_reset",
                    description: "After the metadata store was discarded for a full journal replay",
                    context: {"node" => ps.id as i64, "first_index" => first_index as i64},
                }
                info!(
                    "no snapshot: discarded the local metadata store; replaying the journal from index {}",
                    first_index
                );
            }

            Some(mut snapshot) => {
                snapshot.mut_metadata().mut_conf_state().voters = voters;
                // app store app snapshot.
                let mut data: SnapshotData = SnapshotData::decode(snapshot.get_data())?;

                info!(
                    "install snapshot start, node id: {}, node addr {}, dir: {}, fsm_state {:?}",
                    data.node_id,
                    ps.client.get_addr_string(data.node_id),
                    data.data_dir(),
                    data.fsm_state
                );

                // The persisted snapshot may reference another member's files
                // (e.g. a follower snapshot the leader only registered). Fetch it
                // locally first, then record this member as the owner so a later
                // restart does not re-download and this member can serve its own
                // copy if it becomes leader.
                let fetcher = ps.create_fetcher(data)?;
                data = fetcher.fetch().await?;
                data.node_id = ps.id;

                // log store application snapshot.
                snapshot.data = data.encode_to_vec();
                ps.log_store.apply_snapshot(snapshot.clone())?;
                // A snapshot taken while UFS side effects were still owed
                // carries that journal range in its payload. Restore it below
                // `first_index` so UFS replay can finish after this member is
                // promoted. A range that cannot be restored is reported and
                // left to the UFS replayer's gap detection: failing here would
                // keep the member from ever starting again.
                ps.restore_owed_entries(&data)?;
                crate::fault_point! {
                    async,
                    name: "raft.recovery.snapshot.before_apply",
                    description: "Before startup recovery applies a registered snapshot",
                    context: {"node" => ps.id as i64, "snapshot_id" => data.snapshot_id as i64},
                }
                ps.app_store.apply_snapshot(data).await?;
                crate::fault_point! {
                    async,
                    name: "raft.recovery.snapshot.after_apply",
                    description: "After startup recovery applied a registered snapshot",
                    context: {"node" => ps.id as i64},
                }

                info!("install snapshot end, cost {} ms", spend.used_ms());
            }
        };

        let fsm_state = ps.app_store.get_fsm_state();
        crate::fault_point! {
            async,
            name: "raft.recovery.before_scan",
            description: "Before startup recovery replays committed journal entries",
            context: {"node" => ps.id as i64, "applied" => fsm_state.applied.index as i64},
        }
        ps.app_store
            .apply(true, ApplyMsg::new_scan(fsm_state.applied))
            .await?;
        crate::fault_point! {
            async,
            name: "raft.recovery.after_scan",
            description: "After startup recovery replayed committed journal entries",
            context: {"node" => ps.id as i64},
        }
        Ok(ps.get_fsm_state().applied.index)
    }

    pub fn is_leader(&self) -> bool {
        let leader_id = self.raw.raft.leader_id;
        leader_id == self.raw.raft.id && leader_id != DEFAULT_LEADER_ID
    }

    pub fn id(&self) -> NodeId {
        self.raw.raft.id
    }

    pub fn leader(&self) -> NodeId {
        self.raw.raft.leader_id
    }

    pub fn validate_recovery_storage(&self) -> RaftResult<()> {
        let storage_recovery = self.storage.recovery_state()?;
        self.recovery.validate_storage(self.id(), storage_recovery)
    }

    pub fn start(self) -> RoleStateListener {
        let mut node = self;
        let rt = node.rt.clone();

        let listener = node.role_monitor.new_listener();
        rt.spawn(async move {
            node.run().await;
        });

        listener
    }

    pub async fn run(&mut self) {
        let mut promise = HashMap::new();
        if let Err(e) = self.run0(&mut promise).await {
            error!("raft node stop: {}", e);
        }

        Self::fail_pending_promises(&mut promise, "raft node stopped");
        self.role_monitor.advance_exit();
    }

    async fn run0(&mut self, promise: &mut PendingPromises) -> RaftResult<()> {
        let mut ticker = interval(self.tick_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        while self.role_monitor.is_running() {
            tokio::select! {
                biased;

                result = Self::wait_snapshot_completion(&mut self.snapshot_done) => {
                    self.snapshot_done = None;
                    let result = result.map_err(|_| RaftError::other(
                        "snapshot application completion sender dropped".into()
                    ))?;
                    self.complete_pending_snapshot(result, promise).await?;
                }

                result = Self::wait_role_change_completion(&mut self.pending_role_changes) => {
                    let pending = self.pending_role_changes.pop_front().ok_or_else(|| {
                        RaftError::other("role change completion without a pending transition".into())
                    })?;
                    let result = result.map_err(|_| RaftError::other(
                        "role change completion sender dropped".into()
                    ))?;
                    self.complete_role_change(result, pending, promise).await?;
                }

                _ = ticker.tick() => {
                    if self.pending_ready.is_none() && !self.recovery.active {
                        self.raw.tick();
                    }
                }

                Some(event) = self.session_receiver.recv() => {
                    if self.pending_ready.is_none() {
                        self.peer_sessions.observe(&mut self.raw, event);
                    }
                }

                result = self.receiver.recv() => {
                    let Some(env) = result else { break };
                    self.handle_available(env, promise)?;

                    for _ in 1..self.max_batch_size {
                        let Ok(env) = self.receiver.try_recv() else { break };
                        self.handle_available(env, promise)?;
                    }
                }
            }

            self.on_ready(promise).await?;
            if self.recovery.active
                && self.pending_ready.is_none()
                && !self.storage.is_snapshot_applying()
            {
                let durable_commit = self.storage.log_store.initial_state()?.hard_state.commit;
                let applied = self.storage.get_fsm_state().applied.index;
                match self.recovery.finish(&self.raw, durable_commit, applied) {
                    Ok(true) => {
                        if let Err(e) = self.storage.set_recovery_state(None) {
                            warn!(
                                "failed to clear storage recovery state for raft_id {}: {}; keeping node in quarantine",
                                self.id(),
                                e
                            );
                            self.recovery.active = true;
                        } else {
                            self.recovery.marker_cleaned_up = false;
                            info!(
                                "member recovery completed, raft_id {}, term {}, applied {}",
                                self.id(),
                                self.raw.raft.term,
                                self.storage.get_fsm_state().applied.index
                            );
                            self.role_monitor.advance_role(&SoftState {
                                leader_id: self.leader(),
                                raft_state: self.raw.raft.state,
                            });
                        }
                    }
                    Ok(false) => {}
                    Err(e) => {
                        warn!(
                            "member recovery finish check failed for raft_id {}, marker {:?}: {}; keeping node in quarantine",
                            self.id(),
                            self.recovery.marker_path(),
                            e
                        );
                    }
                }
            }

            self.refresh_follower_readiness();
            // Step-down is the only drain, but it fires on a role change and an
            // idle follower or candidate produces no Ready at all. Whatever is
            // still parked here outlived a term this node no longer leads, so no
            // later entry can apply it: answer it instead of leaking the caller.
            if !self.is_leader() && !promise.is_empty() {
                Self::fail_pending_promises(promise, "raft node is not the leader");
            }
        }

        Ok(())
    }

    async fn wait_snapshot_completion(
        receiver: &mut Option<tokio::sync::oneshot::Receiver<RaftResult<()>>>,
    ) -> Result<RaftResult<()>, tokio::sync::oneshot::error::RecvError> {
        match receiver {
            Some(receiver) => receiver.await,
            None => std::future::pending().await,
        }
    }

    async fn wait_role_change_completion(
        queue: &mut VecDeque<PendingRoleChange>,
    ) -> Result<RaftResult<()>, tokio::sync::oneshot::error::RecvError> {
        match queue.front_mut() {
            Some(pending) => (&mut pending.done).await,
            None => std::future::pending().await,
        }
    }

    async fn complete_pending_snapshot(
        &mut self,
        result: RaftResult<()>,
        promise: &mut PendingPromises,
    ) -> RaftResult<()> {
        // The pending Ready carries the snapshot and the commit/applied progress it
        // restores. Publishing it after the install failed would move this member
        // past state it never restored (including out of recovery quarantine), so
        // the node stops instead of advancing.
        if let Err(e) = result {
            error!(
                "snapshot application failed, refusing to advance Ready: {}",
                e
            );
            return Err(e);
        }
        self.anchor_snapshot_markers();
        let pending = self
            .pending_ready
            .take()
            .ok_or_else(|| RaftError::other("snapshot completed without a pending Ready".into()))?;
        self.finish_ready(pending.ready, pending.soft_state, promise, pending.demoted)
            .await?;
        Ok(())
    }

    fn handle_available(&mut self, env: Envelope, promise: &mut PendingPromises) -> RaftResult<()> {
        if self.pending_ready.is_none() {
            return self.handle(env, promise);
        }

        if RaftCode::from(env.msg.code()) == RaftCode::Ping {
            self.handle_ping(env)
        } else {
            Self::send_request_error(
                env,
                RaftError::leader_not_ready().ctx("snapshot application is in progress"),
            )
        }
    }

    fn send_not_leader(leader_id: u64, env: Envelope, group: &RaftGroup) -> RaftResult<()> {
        let error = if leader_id == DEFAULT_LEADER_ID {
            RaftError::leader_not_ready()
        } else {
            RaftError::not_leader(leader_id, group)
        };
        let msg = Ok(env.msg.error_ext(&error));
        env.send_with_log(msg);
        Ok(())
    }

    fn send_request_error(env: Envelope, error: RaftError) -> RaftResult<()> {
        warn!(
            "raft request {:?} failed: {}",
            RaftCode::from(env.msg.code()),
            error
        );
        let msg = Ok(env.msg.error_ext(&error));
        env.send_with_log(msg);
        Ok(())
    }

    fn send_malformed_request_error(env: Envelope, error: RaftError) -> RaftResult<()> {
        debug!(
            "malformed raft request {:?}: {}",
            RaftCode::from(env.msg.code()),
            error
        );
        let msg = Ok(env.msg.error_ext(&error));
        env.send_with_log(msg);
        Ok(())
    }

    fn handle_conf_change(
        &mut self,
        env: Envelope,
        promise: &mut PendingPromises,
    ) -> RaftResult<()> {
        let header: ConfChangeRequest = match env.msg.parse_header() {
            Ok(header) => header,
            Err(e) => return Self::send_malformed_request_error(env, e.into()),
        };
        let mut change: ConfChange = header.change;

        if !self.is_leader() {
            Self::send_not_leader(self.leader(), env, &self.group)?;
        } else {
            let req_id = env.msg.req_id();
            // Driver-side in-flight dedup, same rationale as handle_propose.
            if Self::is_req_id_in_flight(&self.retry_cache, promise, req_id) {
                return Self::send_request_error(
                    env,
                    RaftError::leader_not_ready().ctx(format!(
                        "request {req_id} is still in flight on this node, please retry"
                    )),
                );
            }

            if change.get_node_id() == 0 {
                change.set_node_id(self.id())
            }

            // raft-rs silently converts a conf change proposed while another
            // conf change is still pending (unapplied) into an empty normal
            // entry and still appends it, so the caller would park on a change
            // that is never applied as a conf change and end up with a phantom
            // success. Reject it up front instead.
            if self.raw.raft.has_pending_conf() {
                return Self::send_request_error(
                    env,
                    RaftError::other("another conf change is still pending, please retry".into()),
                );
            }

            let context = SerdeUtils::serialize(&env.msg.req_id())?;
            if let Err(e) = self.raw.propose_conf_change(context, change) {
                return Self::send_request_error(env, e.into());
            }
            // The conf change was appended: reserve the req_id for dedup and
            // unknown-outcome waits (same lifecycle as a propose).
            self.retry_cache
                .insert(env.msg.req_id(), RetryState::InFlight);
            promise.insert(
                env.msg.req_id(),
                PendingPropose {
                    sender: env.cb,
                    term: self.raw.raft.term,
                    proposer_epoch: None,
                },
            );
        }

        Ok(())
    }

    // Handle raft internal messages, such as elections, heartbeats, voting, etc.
    fn handle_raft(&mut self, env: Envelope) -> RaftResult<()> {
        let raft: RaftRequest = match env.msg.parse_header() {
            Ok(raft) => raft,
            Err(e) => return Self::send_malformed_request_error(env, e.into()),
        };

        let message = &raft.message;
        let message_type = message.get_msg_type();
        let message_term = message.term;
        let message_from = message.from;
        let leader_commit = raft.leader_commit;
        if message.to != self.id() || message.from == self.id() || message.from == DEFAULT_LEADER_ID
        {
            return Self::send_request_error(
                env,
                RaftError::other("invalid Raft peer identity".into()),
            );
        }
        if self.is_leader()
            && matches!(
                message.get_msg_type(),
                MessageType::MsgAppendResponse | MessageType::MsgHeartbeatResponse
            )
            && !self
                .peer_sessions
                .accepts(message.from, raft.sender_session)
        {
            return Self::send_request_error(
                env,
                RaftError::other(
                    "unverified Raft sender session; heartbeat handshake required".into(),
                ),
            );
        }
        if let Err(e) = self.recovery.step(&mut self.raw, raft, self.session) {
            return Self::send_request_error(env, e);
        }
        let accepted_leader_contact = !self.recovery.active
            && is_leader_contact_message(message_type)
            && self.raw.raft.state == StateRole::Follower
            && self.raw.raft.term == message_term
            && self.raw.raft.leader_id == message_from;
        if accepted_leader_contact {
            self.role_monitor
                .follower_readiness()
                .observe_raft_state_with_leader_contact(
                    RoleState::Follower,
                    self.raw.raft.term,
                    self.raw.raft.leader_id,
                    self.raw.raft.raft_log.committed,
                    leader_commit,
                );
        } else {
            self.refresh_follower_readiness();
        }
        if self.recovery.active && self.storage.recovery_state()? != Some(self.id()) {
            self.storage.set_recovery_state(Some(self.id()))?;
        }
        let rep_msg = Builder::success(&env.msg)
            .proto_header(RaftResponse {
                session: Some(self.session),
                term: Some(self.raw.raft.term),
                recovering: Some(self.recovery.active),
            })
            .build();
        env.send_with_log(Ok(rep_msg));
        Ok(())
    }

    fn handle_propose(&mut self, env: Envelope, promise: &mut PendingPromises) -> RaftResult<()> {
        if !self.is_leader() {
            return Self::send_not_leader(self.leader(), env, &self.group);
        }

        let req_id = env.msg.req_id();
        // Driver-side in-flight dedup. A caller may re-send the same req_id
        // while a previous attempt is still parked here (e.g. the client rpc
        // timeout expired while the driver was stalled on RocksDB compaction
        // or apply-worker backpressure). Appending a second entry for the
        // same req_id would commit it twice, and a non-idempotent apply
        // failure on the leader ends in process abort, so a duplicate must
        // never be appended. The driver is single-threaded, so this check has
        // no race with the append below.
        if Self::is_req_id_in_flight(&self.retry_cache, promise, req_id) {
            return Self::send_request_error(
                env,
                RaftError::leader_not_ready().ctx(format!(
                    "request {req_id} is still in flight on this node, please retry"
                )),
            );
        }

        let before_index = self.raw.raft.raft_log.last_index() + 1;
        let header: ProposeRequest = match env.msg.parse_header() {
            Ok(header) => header,
            Err(e) => return Self::send_malformed_request_error(env, e.into()),
        };
        // Only a propose whose handler ran on this node may skip FSM apply.
        // A batch forwarded by a former leader's SenderTask carries its own id
        // and must be replayed by this leader. The epoch is carried along, not
        // compared here: the apply worker re-checks it against the FSM at the
        // moment it would skip, so a snapshot restore between propose and
        // apply still forces a replay (#2487 review).
        let already_applied = header.proposer_id == Some(self.id());
        let proposer_epoch = if already_applied {
            header.proposer_epoch
        } else {
            None
        };
        let data_len = header.data.len() as i64;
        let _ = data_len; // read only by fault-injection contexts
        crate::fault_point! {
            sync,
            name: "raft.propose.before_append",
            description: "Before the leader appends a proposed entry",
            context: {
                "node" => self.id() as i64,
                "req_id" => req_id,
                "already_applied" => already_applied,
                "bytes" => data_len,
            },
        }
        let context = SerdeUtils::serialize(&env.msg.req_id())?;
        if let Err(e) = self.raw.propose(context, header.data) {
            return Self::send_request_error(env, e.into());
        }
        crate::fault_point! {
            sync,
            name: "raft.propose.after_append",
            description: "After the leader appended a proposed entry",
            context: {
                "node" => self.id() as i64,
                "req_id" => req_id,
                "already_applied" => already_applied,
                "bytes" => data_len,
            },
        }

        let after_index = self.raw.raft.raft_log.last_index() + 1;
        if before_index == after_index {
            let error = RaftError::other("propose execute fail".into());
            let rep_msg = env.msg.error_ext(&error);

            // Propose execution failed and notify the client service.
            env.send_with_log(Ok(rep_msg));
        } else {
            // The entry was appended: reserve the req_id so a retry either
            // dedups against the committed result or waits for the unknown
            // outcome. Only an actually appended entry may hold a marker.
            self.retry_cache
                .insert(env.msg.req_id(), RetryState::InFlight);
            // Keep callbacks from the client service side, recording the term
            // the propose was accepted in.
            promise.insert(
                env.msg.req_id(),
                PendingPropose {
                    sender: env.cb,
                    term: self.raw.raft.term,
                    proposer_epoch,
                },
            );
        }

        Ok(())
    }

    fn refresh_follower_readiness(&self) {
        let role = if self.recovery.active {
            RoleState::Init
        } else {
            match self.raw.raft.state {
                StateRole::Leader => RoleState::Leader,
                StateRole::Follower => RoleState::Follower,
                _ => RoleState::Init,
            }
        };
        self.role_monitor.follower_readiness().observe_raft_state(
            role,
            self.raw.raft.term,
            self.raw.raft.leader_id,
            self.raw.raft.raft_log.committed,
        );
    }

    fn handle_ping(&self, env: Envelope) -> RaftResult<()> {
        let header = PingResponse {
            leader_id: self.leader(),
            group: self.group.to_proto(),
        };
        let msg = Builder::success(&env.msg).proto_header(header).build();

        env.send_with_log(Ok(msg));
        Ok(())
    }

    fn handle_report_snapshot(&self, env: Envelope) -> RaftResult<()> {
        let request: ReportSnapshotRequest = match env.msg.parse_header() {
            Ok(response) => response,
            Err(e) => return Self::send_malformed_request_error(env, e.into()),
        };

        if !self.is_leader() {
            return Self::send_not_leader(self.leader(), env, &self.group);
        }

        match self
            .storage
            .register_snapshot(request.snapshot, self.min_commit())
        {
            Ok(accepted) => {
                let msg = Builder::success(&env.msg)
                    .proto_header(ReportSnapshotResponse { accepted })
                    .build();
                env.send_with_log(Ok(msg));
            }
            Err(e) => {
                warn!("report snapshot failed: {}", e);
                return Self::send_malformed_request_error(env, e);
            }
        };

        Ok(())
    }

    fn handle(&mut self, env: Envelope, promise: &mut PendingPromises) -> RaftResult<()> {
        let code = RaftCode::from(env.msg.code());
        //info!("receive: {:?} {:?}", code, env.msg);
        match code {
            RaftCode::Raft => self.handle_raft(env),

            RaftCode::ConfChange => self.handle_conf_change(env, promise),

            RaftCode::Propose => self.handle_propose(env, promise),

            RaftCode::Ping => self.handle_ping(env),

            RaftCode::ReportSnapshot => self.handle_report_snapshot(env),

            _ => {
                let ext = env
                    .msg
                    .error_ext(&RaftError::other("Unsupported request type".into()));
                env.send_with_log(Ok(ext));
                Ok(())
            }
        }
    }

    async fn on_ready(&mut self, promise: &mut PendingPromises) -> RaftResult<()> {
        if self.pending_ready.is_some() || !self.raw.has_ready() {
            return Ok(());
        }

        let ready = self.raw.ready();
        let soft_state = ready.ss().map(|ss| SoftState {
            leader_id: ss.leader_id,
            raft_state: ss.raft_state,
        });

        if *ready.snapshot() != Snapshot::default() {
            if snapshot_carries_metadata(ready.snapshot()) {
                self.role_monitor
                    .follower_readiness()
                    .set_replay_ready(false);
            }
            let demoted =
                !self.recovery.active && self.role_monitor.is_leader() && !self.is_leader();
            if demoted {
                self.role_monitor.step_down();
            }
            let snapshot_done = self
                .storage
                .gen_apply_snapshot_job(ready.snapshot().clone())?;
            self.pending_ready = Some(PendingReady {
                ready,
                soft_state,
                demoted,
            });
            self.snapshot_done = Some(snapshot_done);
            return Ok(());
        }

        self.finish_ready(ready, soft_state, promise, false).await
    }

    async fn finish_ready(
        &mut self,
        mut ready: Ready,
        soft_state: Option<SoftState>,
        promise: &mut PendingPromises,
        demoted: bool,
    ) -> RaftResult<()> {
        let to_follower = (demoted || self.role_monitor.is_leader()) && !self.is_leader();
        if to_follower && !self.recovery.active {
            self.role_monitor.step_down();
        }

        // raft-rs puts only messages that may leave before persistence in
        // `messages()`; replies that must wait go to `persisted_messages()`.
        // A leader's MsgAppend does not depend on its own log being durable
        // (Raft thesis §10.2.1): ship it first so the followers' fsync overlaps
        // the local one. Commit still cannot pass the local tail: this driver
        // steps the followers' acks only after the synchronous append below has
        // returned, and raft-rs self-acks the leader's entries only in `advance`.
        if self.is_leader() && !ready.messages().is_empty() {
            self.send_messages(ready.take_messages()).await?;
        }

        // Persist entries before the HardState that may commit them. A crash may
        // leave extra uncommitted entries, but must never leave commit past tail.
        if !ready.entries().is_empty() {
            self.storage.append(&ready.entries()[..])?;
        }

        if let Some(hs) = ready.hs() {
            let store = self.raw.mut_store();
            store.set_hard_state(hs)?;
        }

        // A follower's or candidate's messages may be sent only after their
        // Ready state is durable.
        if !ready.messages().is_empty() {
            self.send_messages(ready.take_messages()).await?;
        }

        // Get the message that the leader has fallen into the disk and send these messages to other nodes.
        if !ready.persisted_messages().is_empty() {
            // Send out the persisted messages come from the node.
            self.send_messages(ready.take_persisted_messages()).await?;
        }

        // Get the committed log entries, that is, the messages confirmed by most nodes.
        // Only the leader will run.
        self.apply_committed_entries(ready.take_committed_entries(), promise)
            .await?;

        // Execute advance to update the raft module status.
        let mut light_rd = self.raw.advance(ready);
        // advance returns a new commit index, which needs to be persisted.
        if let Some(commit) = light_rd.commit_index() {
            self.storage.set_hard_state_commit(commit)?;
        }

        // The advance interface will return a new raft msg.
        self.send_messages(light_rd.take_messages()).await?;

        // The advance interface will return a new committed entries.
        self.apply_committed_entries(light_rd.take_committed_entries(), promise)
            .await?;

        self.raw.advance_apply();

        if let Some(ss) = soft_state {
            info!(
                "raft state change, current leader address {}, node {}",
                self.group.get_addr_only_string(self.leader()),
                self.group.get_addr_string(self.id()),
            );

            self.begin_role_change(ss, to_follower);
        } else {
            // Determine whether a snapshot is needed.
            self.apply_create_snapshot()?;
        }

        Ok(())
    }

    /// Hand a role transition to the store without blocking the driver loop
    /// (#1930). The pump task calls `role_change` strictly in issue order; the
    /// completion is observed by `run0`, which keeps ticking, answering peers
    /// and applying entries in the meantime. The demotion's reset + replay
    /// runs at completion time and is issued by the driver, not by the pump.
    /// Contract: because the driver keeps applying later Readys while a
    /// transition is parked, the store must tolerate `Apply` messages
    /// arriving ahead of the pump's `RoleChange` message. Likewise the store
    /// may receive `role_change(Leader)` for a newer term before the older
    /// term's demotion (reset + scan) runs, so its demotion path must be safe
    /// to run immediately after its own promotion catch-up.
    fn begin_role_change(&mut self, ss: SoftState, demoted: bool) {
        let pump = match self.role_change_pump.as_ref() {
            Some(pump) => pump.clone(),
            None => {
                let (sender, mut receiver) = mpsc::unbounded_channel::<RoleChangeJob>();
                // The pump holds only the app store, not the whole PeerStorage:
                // a node dropped while a transition is still parked must release
                // the log store's RocksDB lock right away.
                let app_store = self.storage.app_store.clone();
                self.rt.spawn(async move {
                    while let Some((role, done)) = receiver.recv().await {
                        let _ = done.send(app_store.role_change(role).await);
                    }
                });
                self.role_change_pump = Some(sender.clone());
                sender
            }
        };

        let (done_tx, done) = oneshot::channel();
        if pump.send((ss.raft_state, done_tx)).is_err() {
            // The pump task is gone (runtime shutting down): the receiver is
            // dropped with the job, so the next run0 iteration reports the
            // fatal "role change completion sender dropped". Keep the operator
            // message pointed at the real event.
            warn!(
                "role change pump is gone; transition to {:?} will fail at completion",
                ss.raft_state
            );
        }
        self.pending_role_changes.push_back(PendingRoleChange {
            soft_state: ss,
            term: self.raw.raft.term,
            demoted,
            done,
        });
    }

    /// Finish a role transition the store has acknowledged (or refused).
    /// Publishing here — after the store acks — preserves the #1826 fencing:
    /// leadership reaches the master only once committed metadata catch-up
    /// has finished.
    async fn complete_role_change(
        &mut self,
        result: RaftResult<()>,
        pending: PendingRoleChange,
        promise: &mut PendingPromises,
    ) -> RaftResult<()> {
        // The store refused the transition: a catch-up that failed, a reset
        // that did not take. Publishing a role the store never backed is not
        // an option, so this stays exactly as fatal as it was when the driver
        // awaited the store inline.
        if let Err(e) = result {
            error!(
                "role change to {:?} failed, term {}: {}",
                pending.soft_state.raft_state, pending.term, e
            );
            return Err(e);
        }

        // Demotion bookkeeping: answer parked callers and re-anchor this
        // member's metadata, discarding leader-first writes that never
        // reached the committed log (#2482). This runs even when the node has
        // already won a newer term by then: completions are observed in issue
        // order, so the newer promotion cannot have published yet, and an
        // unpublished leadership has no leader-first writes of its own to
        // lose — the re-anchor lands between the two, exactly where the
        // rebuild belongs.
        if pending.demoted {
            Self::fail_pending_promises(promise, "raft leader stepped down");
            Self::install_snapshot(&self.storage, self.group.voters()).await?;
            self.anchor_snapshot_markers();
        }

        // A promotion publishes only while this node still holds that
        // leadership. The catch-up can outlast the term it was issued in;
        // publishing a promotion that was lost mid-flight would hand the
        // master a leadership the raft group has already taken away. The
        // demotion that follows in the queue publishes the follower state.
        if pending.soft_state.raft_state == StateRole::Leader
            && !(self.is_leader() && self.raw.raft.term == pending.term)
        {
            warn!(
                "skip promotion publication for term {}: the leadership was lost while the store caught up",
                pending.term
            );
            return Ok(());
        }

        // Deliberately evaluated at completion, not at issue: the ack is the
        // point where the store has caught up, so what publishes is the
        // node's real role at that moment.
        if !self.recovery.active {
            self.role_monitor.advance_role(&pending.soft_state);
        }

        Ok(())
    }

    /// The lowest commit index among voters that still need the log, or `None`
    /// when no peer bounds the trim (a follower, or a leader without peers).
    fn min_commit(&self) -> Option<u64> {
        let raft = &self.raw.raft;

        if !self.is_leader() {
            return None;
        }

        let (mut live, mut all) = (u64::MAX, u64::MAX);
        for (id, pr) in raft.prs().iter() {
            if *id == raft.id {
                continue;
            }
            all = all.min(pr.committed_index);
            if Self::needs_the_log(pr) {
                live = live.min(pr.committed_index);
            }
        }

        if all == u64::MAX {
            return None;
        }

        Some(if live == u64::MAX { all } else { live })
    }

    fn needs_the_log(pr: &Progress) -> bool {
        pr.recent_active || pr.state == ProgressState::Snapshot || pr.pending_snapshot > 0
    }

    async fn send_messages(&mut self, msgs: Vec<LibRaftMessage>) -> RaftResult<()> {
        for message in msgs {
            let to = message.get_to();
            let msg_type = message.get_msg_type();
            let index = message.index;
            let send_msg = Builder::new_rpc(RaftCode::Raft)
                .proto_header(RaftRequest {
                    message: message.clone(),
                    sender_session: Some(self.session),
                    receiver_session: self.peer_sessions.get(to),
                    leader_commit: self.is_leader().then_some(self.raw.raft.raft_log.committed),
                })
                .build();

            // Surface any frame that cannot fit the peer's 64 MiB limit. Normal
            // raft append is capped by raft_max_size_per_msg (~1 MiB), so this
            // only fires for genuinely oversized payloads. `debug!` on purpose:
            // a snapshot message carries the whole payload and an oversized
            // append re-sends every tick, so a warn here would flood the log
            // exactly during the failure it is meant to diagnose.
            let encoded = send_msg.total_len();
            if encoded > 8 * 1024 * 1024 {
                debug!(
                    "BIGRAFTMSG type={:?} to={} index={} bytes={} entries={}",
                    msg_type,
                    to,
                    index,
                    encoded,
                    message.entries.len()
                );
            }

            let client = self.client.clone();
            let session_sender = self.session_sender.clone();
            let term = message.term;
            self.heartbeat_sequence += 1;
            let heartbeat = self.heartbeat_sequence;
            let discover = msg_type == MessageType::MsgHeartbeat
                && self.is_leader()
                && self.peer_sessions.begin(to, term, heartbeat);
            self.rt.spawn(async move {
                // Heartbeat and voting messages do not need to be retryed.
                let res: RaftResult<RaftResponse> = if msg_type == MessageType::MsgHeartbeat
                    || msg_type == MessageType::MsgRequestPreVote
                    || msg_type == MessageType::MsgRequestVote
                {
                    client.timeout_rpc(to, send_msg).await.map_err(|x| x.1)
                } else {
                    client.retry_rpc(to, send_msg).await
                };
                if let Err(e) = &res {
                    warn!(
                        "send message error, to {}, index {}, msg_type {:?}: {}",
                        to, index, msg_type, e
                    );
                }
                if discover {
                    let _ = session_sender.send(SessionEvent {
                        peer: to,
                        term,
                        heartbeat,
                        response: res.ok(),
                    });
                }
            });
        }

        Ok(())
    }

    pub fn apply_config_change(&mut self, entry: &Entry) -> RaftResult<ConfChangeResponse> {
        let change: ConfChange = PMessage::decode(entry.get_data())?;
        let id = change.get_node_id();
        let add_addr = match change.get_change_type() {
            ConfChangeType::AddNode => {
                Some(SerdeUtils::deserialize::<InetAddr>(change.get_context())?)
            }
            ConfChangeType::RemoveNode => None,
            other => {
                return err_ext!(RaftError::other(
                    format!("unsupported conf change type: {:?}", other).into(),
                ))
            }
        };

        // Apply and persist Raft membership first. Transport and session state
        // must not claim a change succeeded when raft-rs rejected it.
        let cs = self.raw.apply_conf_change(&change)?;
        self.raw.mut_store().set_conf_state(&cs)?;

        match change.get_change_type() {
            ConfChangeType::AddNode => {
                let addr = add_addr.unwrap();
                info!(
                    "Raft adding node: {}({}), current leader: {}({:?})",
                    id,
                    addr,
                    self.leader(),
                    self.group.get_addr(&self.leader())
                );
                self.client.add_node(id, &addr)?;
                self.group.insert(id, &addr);
            }

            ConfChangeType::RemoveNode => {
                // Membership removal ends the incarnation-fencing lifetime for
                // this raft ID. A later AddNode with the same ID must negotiate
                // a fresh session instead of inheriting stale peer state.
                self.peer_sessions.remove(id);
                if id == self.id() {
                    self.role_monitor.advance_exit();
                } else {
                    self.group.remove(&id);
                }
            }

            other => {
                return err_ext!(RaftError::other(
                    format!("unsupported conf change type: {:?}", other).into(),
                ))
            }
        }

        Ok(ConfChangeResponse::default())
    }

    async fn apply_propose(
        &mut self,
        entry: Entry,
        wait_for_response: bool,
        proposer_epoch: Option<u64>,
    ) -> RaftResult<ProposeApply> {
        let applied_index = entry.index;
        let apply_done = if wait_for_response {
            let (tx, rx) = CallChannel::channel();
            let msg = ApplyMsg::new_entry_with_ack(entry, tx, proposer_epoch);
            self.storage.apply_propose(false, msg).await?;
            Some(rx)
        } else {
            self.storage
                .apply_propose(false, ApplyMsg::new_entry(entry))
                .await?;
            None
        };

        Ok(ProposeApply {
            response: ProposeResponse {
                applied_index: Some(applied_index),
            },
            apply_done,
        })
    }

    fn send_propose_response_after_apply(
        rt: &Arc<Runtime>,
        req_id: i64,
        sender: Callback,
        response: ProposeResponse,
        apply_done: CallReceiver<RaftResult<()>>,
        retry_cache: RetryCache,
    ) {
        let response_msg = Builder::new_rpc(RaftCode::Propose)
            .response(ResponseStatus::Success)
            .proto_header(response)
            .req_id(req_id)
            .build();

        rt.spawn(async move {
            let result = match apply_done.receive().await {
                Ok(Ok(())) => {
                    // Publish the committed state only after the application
                    // acknowledged success, so a retry can never be answered
                    // with a success for an entry that failed to apply.
                    retry_cache.insert(req_id, RetryState::Committed);
                    Ok(response_msg)
                }
                Ok(Err(error)) => Ok(Builder::new_rpc(RaftCode::Propose)
                    .response(ResponseStatus::Error)
                    .req_id(req_id)
                    .data(DataSlice::Buffer(error.encode()))
                    .build()),
                Err(error) => {
                    let error = RaftError::from(error);
                    Ok(Builder::new_rpc(RaftCode::Propose)
                        .response(ResponseStatus::Error)
                        .req_id(req_id)
                        .data(DataSlice::Buffer(error.encode()))
                        .build())
                }
            };
            if sender.send(result).is_err() {
                warn!("The client connection has been closed, req {}", req_id)
            }
        });
    }

    fn send_promise_error(req_id: i64, sender: Callback, error: RaftError) {
        let msg = Builder::new_rpc(RaftCode::Propose)
            .response(ResponseStatus::Error)
            .req_id(req_id)
            .data(DataSlice::Buffer(error.encode()))
            .build();

        if sender.send(Ok(msg)).is_err() {
            debug!("The client connection has been closed, req {}", req_id)
        }
    }

    /// Whether `req_id` already has an appended-but-unanswered entry parked in
    /// this driver: either a pending callback or an in-flight reservation.
    fn is_req_id_in_flight(
        retry_cache: &RetryCache,
        promise: &PendingPromises,
        req_id: i64,
    ) -> bool {
        promise.contains_key(&req_id) || retry_cache.get(&req_id) == Some(RetryState::InFlight)
    }

    fn fail_pending_promises(promise: &mut PendingPromises, reason: &str) {
        if promise.is_empty() {
            return;
        }

        let failed = promise.len();
        for (req_id, pending) in promise.drain() {
            Self::send_promise_error(
                req_id,
                pending.sender,
                RaftError::leader_not_ready().ctx(reason),
            );
        }

        info!("failed {} pending propose callbacks: {}", failed, reason);
    }

    fn anchor_snapshot_markers(&mut self) {
        self.last_snapshot_op_id = self.storage.get_fsm_state().op_id();
        self.last_snapshot_ms = LocalTime::mills();
    }

    // Whether you need to create a new snapshot.
    fn apply_create_snapshot(&mut self) -> RaftResult<()> {
        if self.is_leader() || !self.storage.can_generate_snapshot() {
            return Ok(());
        }

        if self.snapshot_entries == 0 {
            return Ok(());
        }

        let now = LocalTime::mills();
        if self.last_snapshot_op_id > 0
            && now.saturating_sub(self.last_snapshot_ms) < self.snapshot_min_interval_ms
        {
            return Ok(());
        }

        let last_op_id = self.storage.get_fsm_state().op_id();
        let diff = last_op_id.saturating_sub(self.last_snapshot_op_id);
        if (now.saturating_sub(self.last_snapshot_ms) > self.snapshot_interval_ms && diff > 0)
            || diff > self.snapshot_entries
        {
            self.storage.gen_create_snapshot_job()?;

            self.last_snapshot_ms = now;
            self.last_snapshot_op_id = last_op_id;
        }

        Ok(())
    }

    async fn apply_committed_entries(
        &mut self,
        entries: Vec<Entry>,
        client_send: &mut PendingPromises,
    ) -> RaftResult<()> {
        for entry in entries {
            if matches!(entry.get_entry_type(), EntryType::EntryConfChangeV2) {
                return err_ext!(RaftError::other(
                    format!("unsupported conf change v2 entry, index {}", entry.index).into(),
                ));
            }

            crate::fault_point! {
                sync,
                name: "raft.commit.before_apply",
                description: "Before a committed entry is applied",
                context: {
                    "node" => self.id() as i64,
                    "index" => entry.index as i64,
                    "term" => entry.term as i64,
                },
            }

            let is_conf_change = matches!(entry.get_entry_type(), EntryType::EntryConfChange);
            let (entry_index, entry_term) = (entry.index, entry.term);
            let has_caller = !entry.get_context().is_empty();
            // A context that does not decode to a req_id means the entry was
            // not proposed through handle_propose / handle_conf_change: no
            // caller waits on it and no dedup marker exists for it.
            let req_id = if has_caller {
                match SerdeUtils::deserialize::<i64>(entry.get_context()) {
                    Ok(req_id) => Some(req_id),
                    Err(e) => {
                        warn!(
                            "failed to decode raft entry context for response, index {}, term {}: {}",
                            entry.index, entry_term, e
                        );
                        None
                    }
                }
            } else {
                None
            };

            // Whether to answer the caller is decided by local evidence, not by
            // the current role (issue #1907): an entry that reached the
            // committed entries is quorum-committed, so when its caller is
            // still parked here with a propose accepted in this entry's own
            // term, the callback must be answered with the apply result — even
            // if this node steps down in the same round. Gating on
            // `is_leader()` instead reported a retryable failure for an
            // already committed write.
            let (should_respond, proposer_epoch) =
                match req_id.and_then(|req_id| client_send.get(&req_id)) {
                    Some(pending) if pending.term == entry_term => (true, pending.proposer_epoch),
                    _ => (false, None),
                };

            let rep_msg = if is_conf_change {
                let rep = self.apply_config_change(&entry)?;
                self.storage
                    .apply_propose(false, ApplyMsg::new_entry(entry))
                    .await?;
                crate::fault_point! {
                    sync,
                    name: "raft.commit.after_apply",
                    description: "After a committed entry was applied",
                    context: {
                        "node" => self.id() as i64,
                        "index" => entry_index as i64,
                        "term" => entry_term as i64,
                    },
                }
                if let Some(req_id) = req_id {
                    self.mark_retry_committed(req_id);
                }
                Builder::new_rpc(RaftCode::ConfChange)
                    .response(ResponseStatus::Success)
                    .proto_header(rep)
            } else {
                let apply = self
                    .apply_propose(entry, should_respond, proposer_epoch)
                    .await?;
                crate::fault_point! {
                    sync,
                    name: "raft.commit.after_apply",
                    description: "After a committed entry was applied",
                    context: {
                        "node" => self.id() as i64,
                        "index" => entry_index as i64,
                        "term" => entry_term as i64,
                    },
                }
                if should_respond {
                    let Some(req_id) = req_id else {
                        continue;
                    };
                    let Some(apply_done) = apply.apply_done else {
                        warn!(
                            "leader committed entry has no apply acknowledgement, index {}, term {}",
                            entry_index, entry_term
                        );
                        continue;
                    };
                    match client_send.remove(&req_id) {
                        Some(pending) => Self::send_propose_response_after_apply(
                            &self.rt,
                            req_id,
                            pending.sender,
                            apply.response,
                            apply_done,
                            self.retry_cache.clone(),
                        ),

                        None => {
                            // The original caller is gone (connection closed
                            // or already answered), so the apply ack would be
                            // dropped. Publish the committed state here: the
                            // entry is about to be applied by the app store
                            // regardless of who is listening.
                            self.mark_retry_committed(req_id);
                            debug!("Request {} was already answered", req_id);
                        }
                    };
                } else if let Some(req_id) = req_id {
                    // Follower replay has no caller waiting. The entry is
                    // already quorum-committed at this point; a follower whose
                    // apply fails aborts the node, so no false success can
                    // survive the apply. Publishing here just records that
                    // known outcome instead of waiting for an ack that would
                    // never be observed by a retry.
                    self.mark_retry_committed(req_id);
                }
                continue;
            };

            // Conf change answers right after the membership apply; there is
            // no separate FSM ack to wait for.
            if should_respond {
                let Some(req_id) = req_id else {
                    continue;
                };
                let rep_msg = rep_msg.req_id(req_id).build();
                match client_send.remove(&req_id) {
                    Some(pending) => {
                        if pending.sender.send(Ok(rep_msg)).is_err() {
                            warn!("The client connection has been closed, req {}", req_id)
                        }
                    }

                    None => debug!("Request {} was already answered", req_id),
                };
            }
        }
        Ok(())
    }

    /// Flip the dedup cache entry of `req_id` to committed after its log entry
    /// was applied successfully. Only a committed state may be acknowledged as
    /// a duplicate success to a retrying caller.
    fn mark_retry_committed(&self, req_id: i64) {
        self.retry_cache.insert(req_id, RetryState::Committed);
    }
}
#[cfg(test)]
#[path = "tests/raft_node_recovery_tests.rs"]
mod raft_node_recovery_tests;

#[cfg(test)]
#[path = "tests/raft_node_role_tests.rs"]
mod raft_node_role_tests;
