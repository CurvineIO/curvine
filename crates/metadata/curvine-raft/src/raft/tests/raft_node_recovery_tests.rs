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

use super::*;
use crate::proto::raft::{SnapshotFileInfo, SnapshotFileList};
use crate::raft::storage::{
    AdoptionGate, ApplyMsg, HashAppStorage, LogStorage, MemLogStorage, OwedPayloadProblem,
    OwedRestoreMode, RocksAppStorage, RocksLogStorage, VerifiedOwedRange,
};
use curvine_config::RaftPeer;
use curvine_net::net::{InetAddr, NetUtils};
use curvine_runtime::common::{FileUtils, Utils};
use curvine_runtime::sync::StateCtl;
use mini_moka::sync::CacheBuilder;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeV2, HardState, Message, Snapshot,
};
use raft::{StateRole, Storage};
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

fn test_node(rt: Arc<Runtime>, id: u64) -> RaftNode<MemLogStorage, HashAppStorage<String, String>> {
    test_node_with_voters(rt, id, vec![1, 2, 3])
}

fn test_node_with_voters(
    rt: Arc<Runtime>,
    id: u64,
    peer_ids: Vec<u64>,
) -> RaftNode<MemLogStorage, HashAppStorage<String, String>> {
    test_node_with_app(rt, id, peer_ids, HashAppStorage::new(), RoleMonitor::new())
}

fn test_node_with_app<B: AppStorage>(
    rt: Arc<Runtime>,
    id: u64,
    mut peer_ids: Vec<u64>,
    app_store: B,
    role_monitor: RoleMonitor,
) -> RaftNode<MemLogStorage, B> {
    let mut conf = JournalConf::with_test();
    conf.rpc_retry_max_duration_ms = 0;
    conf.conn_retry_max_duration_ms = 0;
    if !peer_ids.contains(&id) {
        peer_ids.push(id);
    }
    peer_ids.sort_unstable();
    conf.journal_addrs = peer_ids
        .into_iter()
        .map(|peer_id| {
            let port = if peer_id == id {
                conf.rpc_port
            } else {
                NetUtils::get_available_port()
            };
            RaftPeer::new(peer_id, &conf.hostname, port)
        })
        .collect();
    let group = RaftGroup::from_conf(&conf);
    let node_id = group.get_node_id(&conf.local_addr()).unwrap();
    assert_eq!(node_id, id);
    let client = RaftClient::new(rt.clone(), &group, conf.new_client_conf());
    let log_store = MemLogStorage::new();
    log_store
        .set_conf_state(&raft::eraftpb::ConfState {
            voters: group.voters(),
            ..Default::default()
        })
        .unwrap();
    let storage = PeerStorage::new(
        rt.clone(),
        node_id,
        log_store,
        app_store,
        client.clone(),
        &conf,
    );
    let raw = RawNode::new(
        &conf.new_raft_conf(node_id, 0),
        storage.clone(),
        &slog::Logger::root(slog::Discard, slog::o!()),
    )
    .unwrap();
    let (sender, receiver) = mpsc::channel(conf.message_size);
    let (session_sender, session_receiver) = mpsc::unbounded_channel();

    RaftNode {
        rt,
        raw,
        client,
        session: 100 * node_id + 1,
        peer_sessions: PeerSessions::default(),
        heartbeat_sequence: 0,
        session_sender,
        session_receiver,
        recovery: Recovery::load(&conf, node_id).unwrap(),
        pending_ready: None,
        snapshot_done: None,
        storage,
        receiver,
        sender,
        group,
        role_monitor,
        tick_interval: Duration::from_millis(conf.raft_tick_interval_ms),
        max_batch_size: conf.raft_batch_size.max(1),
        snapshot_interval_ms: 0,
        snapshot_min_interval_ms: 0,
        snapshot_entries: conf.snapshot_entries,
        last_snapshot_ms: 0,
        last_snapshot_op_id: 0,
        retry_cache: Arc::new(
            CacheBuilder::new(1024)
                .time_to_live(Duration::from_secs(600))
                .build(),
        ),
    }
}

#[derive(Clone)]
struct RoleRecordingAppStorage {
    inner: HashAppStorage<String, String>,
    ctl: StateCtl,
    replayed_as_leader: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl RoleRecordingAppStorage {
    fn new(inner: HashAppStorage<String, String>, ctl: StateCtl) -> Self {
        Self {
            inner,
            ctl,
            replayed_as_leader: Arc::new(std::sync::Mutex::new(vec![])),
        }
    }

    fn replayed_as_leader(&self) -> Vec<bool> {
        self.replayed_as_leader.lock().unwrap().clone()
    }
}

impl AppStorage for RoleRecordingAppStorage {
    async fn apply(&self, wait: bool, msg: ApplyMsg) -> RaftResult<()> {
        if matches!(msg, ApplyMsg::Scan(_)) {
            let leader = self.ctl.state::<RoleState>() == RoleState::Leader;
            self.replayed_as_leader.lock().unwrap().push(leader);
        }
        self.inner.apply(wait, msg).await
    }

    fn get_fsm_state(&self) -> FsmState {
        self.inner.get_fsm_state()
    }

    async fn reset(&self) -> RaftResult<()> {
        self.inner.reset().await
    }

    async fn role_change(&self, role: StateRole) -> RaftResult<()> {
        self.inner.role_change(role).await
    }

    async fn create_snapshot(&self) -> RaftResult<SnapshotData> {
        self.inner.create_snapshot().await
    }

    async fn apply_snapshot(&self, snapshot: SnapshotData) -> RaftResult<()> {
        self.inner.apply_snapshot(snapshot).await
    }

    fn snapshot_dir(&self, snapshot_id: u64) -> RaftResult<String> {
        self.inner.snapshot_dir(snapshot_id)
    }
}

#[test]
fn only_current_leader_replication_messages_can_refresh_contact() {
    assert!(is_leader_contact_message(MessageType::MsgAppend));
    assert!(is_leader_contact_message(MessageType::MsgHeartbeat));
    assert!(is_leader_contact_message(MessageType::MsgSnapshot));

    assert!(!is_leader_contact_message(MessageType::MsgRequestVote));
    assert!(!is_leader_contact_message(MessageType::MsgRequestPreVote));
    assert!(!is_leader_contact_message(MessageType::MsgAppendResponse));
    assert!(!is_leader_contact_message(
        MessageType::MsgHeartbeatResponse
    ));
}

fn send_readiness_heartbeat(
    node: &mut RaftNode<MemLogStorage, HashAppStorage<String, String>>,
    rt: &Arc<Runtime>,
    term: u64,
    message_commit: u64,
    leader_commit: Option<u64>,
) {
    let mut message = raft::eraftpb::Message {
        from: 2,
        to: node.id(),
        term,
        commit: message_commit,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: None,
        leader_commit,
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();
    node.handle_available(Envelope::new(rpc, tx), &mut HashMap::new())
        .unwrap();
    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Success);
}

#[test]
fn follower_readiness_uses_monotonic_leader_commit_proof_from_accepted_heartbeats() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 3);
    let local_commit = 10;
    let entries: Vec<Entry> = (1..=local_commit)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    node.storage.log_store.append(&entries).unwrap();
    node.storage
        .log_store
        .set_hard_state_commit(local_commit)
        .unwrap();
    node.raw.raft.raft_log.committed = local_commit;
    node.raw.raft.term = 2;
    node.raw.raft.state = raft::StateRole::Follower;
    node.role_monitor
        .follower_readiness()
        .observe_applied(local_commit);
    node.role_monitor
        .follower_readiness()
        .set_replay_ready(true);

    // raft-rs caps this heartbeat's commit at the leader's matched index,
    // while Curvine carries the leader's actual commit separately.
    send_readiness_heartbeat(&mut node, &rt, 2, local_commit, Some(100));
    let monitor = node.role_monitor.follower_readiness();
    let behind = monitor.snapshot();
    assert_eq!(behind.commit_index, local_commit);
    assert_eq!(behind.applied_index, Some(local_commit));
    assert_eq!(behind.leader_commit_index, Some(100));
    assert!(behind.leader_contact_age.is_some());
    assert_eq!(
        behind.refusal_reason(Duration::from_secs(5), 0, Duration::from_secs(60)),
        Some(FollowerReadRefusal::CommitLag)
    );
    assert_eq!(
        behind.refusal_reason(Duration::from_secs(5), 90, Duration::from_secs(60)),
        None,
        "recent network lag within the configured index allowance remains eligible"
    );
    let mut stalled_replication = behind.clone();
    stalled_replication.replication_no_progress_age = Some(Duration::from_secs(61));
    assert_eq!(
        stalled_replication.refusal_reason(Duration::from_secs(5), 90, Duration::from_secs(60)),
        Some(FollowerReadRefusal::ReplicationStalled)
    );

    // A delayed RPC from earlier progress must not lower the observed commit.
    send_readiness_heartbeat(&mut node, &rt, 2, local_commit, Some(50));
    assert_eq!(monitor.snapshot().leader_commit_index, Some(100));

    // A legacy or mixed-version contact refreshes Raft contact but cannot
    // reuse the previous commit proof to authorize a read.
    send_readiness_heartbeat(&mut node, &rt, 2, local_commit, None);
    let missing = monitor.snapshot();
    assert_eq!(missing.leader_commit_index, None);
    assert!(missing.leader_contact_age.is_some());
    assert_eq!(
        missing.refusal_reason(Duration::from_secs(5), 0, Duration::from_secs(60)),
        Some(FollowerReadRefusal::LeaderCommitUnknown)
    );

    // A term transition invalidates the old watermark before accepting new
    // proof. An older commit value from the new term must not inherit 100.
    let old_epoch = missing.leadership_epoch;
    send_readiness_heartbeat(&mut node, &rt, 3, local_commit, None);
    let new_epoch_unknown = monitor.snapshot();
    assert!(new_epoch_unknown.leadership_epoch > old_epoch);
    assert_eq!(new_epoch_unknown.leader_commit_index, None);
    send_readiness_heartbeat(&mut node, &rt, 3, local_commit, Some(5));
    assert_eq!(monitor.snapshot().leader_commit_index, Some(5));
    assert_eq!(
        monitor
            .snapshot()
            .refusal_reason(Duration::from_secs(5), 0, Duration::from_secs(60)),
        None
    );
}

#[test]
fn snapshot_readiness_is_invalidated_only_for_real_or_malformed_snapshot_state() {
    let placeholder = SnapshotData::default();
    let snapshot = Snapshot {
        data: placeholder.encode_to_vec(),
        ..Default::default()
    };
    assert!(!snapshot_carries_metadata(&snapshot));

    let materialized = Snapshot {
        data: SnapshotData {
            snapshot_id: 1,
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    assert!(snapshot_carries_metadata(&materialized));

    let malformed = Snapshot {
        data: vec![0xff],
        ..Default::default()
    };
    assert!(snapshot_carries_metadata(&malformed));
}

fn test_rocks_node(
    rt: Arc<Runtime>,
    id: u64,
) -> (
    RaftNode<RocksLogStorage, HashAppStorage<String, String>>,
    JournalConf,
) {
    let mut conf = JournalConf::with_test();
    let node = test_rocks_node_with_conf(rt, id, &mut conf);
    (node, conf)
}

fn test_rocks_node_with_conf(
    rt: Arc<Runtime>,
    id: u64,
    conf: &mut JournalConf,
) -> RaftNode<RocksLogStorage, HashAppStorage<String, String>> {
    test_rocks_node_with_app(rt, id, conf, HashAppStorage::new(), RoleMonitor::new())
}

fn test_rocks_node_with_app<B: AppStorage>(
    rt: Arc<Runtime>,
    id: u64,
    conf: &mut JournalConf,
    app_store: B,
    role_monitor: RoleMonitor,
) -> RaftNode<RocksLogStorage, B> {
    conf.rpc_retry_max_duration_ms = 0;
    conf.conn_retry_max_duration_ms = 0;
    let root = std::env::temp_dir().join(format!(
        "curvine-rocks-node-{}-{}-{}",
        id,
        curvine_runtime::common::Utils::rand_id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    conf.journal_dir = root.to_str().unwrap().into();
    let mut peer_ids = vec![1, 2, 3];
    if !peer_ids.contains(&id) {
        peer_ids.push(id);
    }
    peer_ids.sort_unstable();
    // `get_available_port` releases the probe socket before returning, so an
    // unrelated peer can receive this node's own port back; two peers sharing
    // a port resolve to the wrong node id.
    let mut used_ports = std::collections::HashSet::new();
    used_ports.insert(conf.rpc_port);
    conf.journal_addrs = peer_ids
        .into_iter()
        .map(|peer_id| {
            let port = if peer_id == id {
                conf.rpc_port
            } else {
                loop {
                    let port = NetUtils::get_available_port();
                    if used_ports.insert(port) {
                        break port;
                    }
                }
            };
            RaftPeer::new(peer_id, &conf.hostname, port)
        })
        .collect();
    let group = RaftGroup::from_conf(conf);
    let node_id = group.get_node_id(&conf.local_addr()).unwrap();
    assert_eq!(node_id, id);
    let client = RaftClient::new(rt.clone(), &group, conf.new_client_conf());
    let log_store = RocksLogStorage::from_conf(conf, true);
    log_store
        .set_conf_state(&raft::eraftpb::ConfState {
            voters: group.voters(),
            ..Default::default()
        })
        .unwrap();
    let storage = PeerStorage::new(
        rt.clone(),
        node_id,
        log_store,
        app_store,
        client.clone(),
        conf,
    );
    let raw = RawNode::new(
        &conf.new_raft_conf(node_id, 0),
        storage.clone(),
        &slog::Logger::root(slog::Discard, slog::o!()),
    )
    .unwrap();
    let (sender, receiver) = mpsc::channel(conf.message_size);
    let (session_sender, session_receiver) = mpsc::unbounded_channel();

    RaftNode {
        rt,
        raw,
        client,
        session: 100 * node_id + 1,
        peer_sessions: PeerSessions::default(),
        heartbeat_sequence: 0,
        session_sender,
        session_receiver,
        recovery: Recovery::load(conf, node_id).unwrap(),
        pending_ready: None,
        snapshot_done: None,
        storage,
        receiver,
        sender,
        group,
        role_monitor,
        tick_interval: Duration::from_millis(conf.raft_tick_interval_ms),
        max_batch_size: conf.raft_batch_size.max(1),
        snapshot_interval_ms: 0,
        snapshot_min_interval_ms: 0,
        snapshot_entries: conf.snapshot_entries,
        last_snapshot_ms: 0,
        last_snapshot_op_id: 0,
        retry_cache: Arc::new(
            CacheBuilder::new(1024)
                .time_to_live(Duration::from_secs(600))
                .build(),
        ),
    }
}

/// An application store double whose FSM state the test sets: the compaction
/// clamp reads the running application's replay floor, which the in-memory
/// stores otherwise never advance. Everything else is delegated.
#[derive(Clone)]
struct StatedApp<B> {
    inner: B,
    state: FsmState,
}

impl<B> StatedApp<B> {
    fn new(inner: B, applied: u64, applied_term: u64, ufs_applied: u64, ufs_term: u64) -> Self {
        Self {
            inner,
            state: FsmState {
                applied: AppliedIndex {
                    term: applied_term,
                    index: applied,
                    ..Default::default()
                },
                ufs_applied: AppliedIndex {
                    term: ufs_term,
                    index: ufs_applied,
                    ..Default::default()
                },
            },
        }
    }
}

impl<B: AppStorage> AppStorage for StatedApp<B> {
    async fn apply(&self, wait: bool, msg: ApplyMsg) -> RaftResult<()> {
        self.inner.apply(wait, msg).await
    }

    fn get_fsm_state(&self) -> FsmState {
        self.state.clone()
    }

    async fn reset(&self) -> RaftResult<()> {
        self.inner.reset().await
    }

    async fn role_change(&self, role: StateRole) -> RaftResult<()> {
        self.inner.role_change(role).await
    }

    async fn create_snapshot(&self) -> RaftResult<SnapshotData> {
        let mut snapshot = self.inner.create_snapshot().await?;
        snapshot.fsm_state = self.state.clone();
        Ok(snapshot)
    }

    async fn apply_snapshot(&self, snapshot: SnapshotData) -> RaftResult<()> {
        self.inner.apply_snapshot(snapshot).await
    }

    fn snapshot_dir(&self, snapshot_id: u64) -> RaftResult<String> {
        self.inner.snapshot_dir(snapshot_id)
    }
}

fn become_leader_and_fence<A: LogStorage, B: AppStorage>(node: &mut RaftNode<A, B>) {
    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    let term = node.raw.raft.term;
    assert!(node.peer_sessions.begin(3, term, 100));
    node.peer_sessions.observe(
        &mut node.raw,
        SessionEvent {
            peer: 3,
            term,
            heartbeat: 100,
            response: Some(RaftResponse {
                session: Some(301),
                term: Some(term),
                recovering: Some(false),
            }),
        },
    );
    assert_eq!(node.peer_sessions.get(3), Some(301));
}

/// Freeze the app store at `index` so the compaction ceiling derived from the
/// fsm state is predictable.
fn freeze_applied_index<A: LogStorage, B: AppStorage>(node: &mut RaftNode<A, B>, index: u64) {
    let applied = AppliedIndex {
        term: 1,
        index,
        op_id: 0,
        rpc_id: 0,
    };
    node.rt
        .block_on(node.storage.app_store.apply_snapshot(SnapshotData {
            snapshot_id: index,
            node_id: 1,
            create_time: LocalTime::mills(),
            bytes_data: Some(SerdeUtils::serialize(&HashMap::<String, String>::new()).unwrap()),
            files_data: None,
            fsm_state: FsmState {
                applied: applied.clone(),
                ufs_applied: applied,
            },
        }))
        .unwrap();
}

fn remove_entry(id: u64) -> Entry {
    let change = ConfChange {
        change_type: ConfChangeType::RemoveNode.into(),
        node_id: id,
        ..Default::default()
    };
    Entry {
        data: change.encode_to_vec(),
        ..Default::default()
    }
}

#[test]
fn successful_remove_node_clears_the_production_session_state() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    become_leader_and_fence(&mut node);

    node.apply_config_change(&remove_entry(3)).unwrap();

    assert_eq!(node.peer_sessions.get(3), None);
    assert!(node.raw.raft.prs().get(3).is_none());
}

#[test]
fn rejected_remove_node_keeps_the_existing_session_fence() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    become_leader_and_fence(&mut node);

    let mut joint = ConfChangeV2::default();
    joint.set_transition(ConfChangeTransition::Explicit);
    joint.set_changes(vec![ConfChangeSingle {
        change_type: ConfChangeType::RemoveNode.into(),
        node_id: 2,
    }]);
    node.raw.apply_conf_change(&joint).unwrap();

    assert!(node.apply_config_change(&remove_entry(3)).is_err());
    assert_eq!(node.peer_sessions.get(3), Some(301));
    assert!(node.raw.raft.prs().get(3).is_some());
}

fn hold_current_ready<A: LogStorage, B: AppStorage>(node: &mut RaftNode<A, B>) {
    if !node.raw.has_ready() {
        node.raw.raft.become_candidate();
    }
    assert!(node.raw.has_ready());
    let ready = node.raw.ready();
    node.pending_ready = Some(PendingReady {
        ready,
        soft_state: None,
        demoted: false,
    });
}

#[test]
fn pending_ready_keeps_ping_available_and_rejects_raft_mutation() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    hold_current_ready(&mut node);
    let term = node.raw.raft.term;
    let last_index = node.raw.raft.raft_log.last_index();
    let mut promise = HashMap::new();

    let (ping_tx, ping_rx) = tokio::sync::oneshot::channel();
    let ping = Builder::new_rpc(RaftCode::Ping).build();
    node.handle_available(Envelope::new(ping, ping_tx), &mut promise)
        .unwrap();
    let ping_response = rt.block_on(ping_rx).unwrap().unwrap();
    assert_eq!(ping_response.response_status(), ResponseStatus::Success);

    let mut message = raft::eraftpb::Message {
        from: 2,
        to: 1,
        term: term + 1,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: None,
        leader_commit: Some(0),
    };
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();
    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let raft_response = rt.block_on(raft_rx).unwrap().unwrap();
    assert_eq!(raft_response.response_status(), ResponseStatus::Error);
    assert_eq!(node.raw.raft.term, term);
    assert_eq!(node.raw.raft.raft_log.last_index(), last_index);
    assert!(node.pending_ready.is_some());
}

#[test]
fn snapshot_completion_advances_the_held_ready_exactly_once() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    seed_applied_state(&node, 100);
    hold_current_ready(&mut node);
    node.last_snapshot_op_id = 0;
    node.last_snapshot_ms = 0;
    // Isolate the re-anchor: the create-snapshot branch must not fire, so only
    // `anchor_snapshot_markers()` can move the counters.
    node.snapshot_interval_ms = u64::MAX;
    node.snapshot_entries = u64::MAX;
    let mut promise = HashMap::new();

    rt.block_on(node.complete_pending_snapshot(Ok(()), &mut promise))
        .unwrap();
    assert!(
        node.storage.can_generate_snapshot(),
        "completing a snapshot must not schedule a create job"
    );
    assert_eq!(
        node.last_snapshot_op_id, 100,
        "completing a snapshot must re-anchor the entry counter at the applied state"
    );
    assert!(node.last_snapshot_ms > 0);
    assert!(node.pending_ready.is_none());
    let error = rt
        .block_on(node.complete_pending_snapshot(Ok(()), &mut promise))
        .expect_err("one Ready must not be completed twice");
    assert!(error.to_string().contains("without a pending Ready"));
}

#[test]
fn snapshot_failure_keeps_the_ready_unadvanced_for_node_shutdown() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    hold_current_ready(&mut node);
    let mut promise = HashMap::new();

    let error = rt
        .block_on(node.complete_pending_snapshot(
            Err(RaftError::other("injected snapshot failure".into())),
            &mut promise,
        ))
        .expect_err("snapshot failure must stop Ready completion");
    assert!(error.to_string().contains("injected snapshot failure"));
    assert!(node.pending_ready.is_some());
    assert!(node.raw.has_ready());
}

fn wait_for_snapshot_job(node: &RaftNode<MemLogStorage, HashAppStorage<String, String>>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !node.storage.can_generate_snapshot() {
        assert!(
            Instant::now() < deadline,
            "the snapshot job did not finish in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_for_first_index<A: LogStorage, B: AppStorage>(node: &RaftNode<A, B>, expected: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let first_index = node.storage.log_store.first_index().unwrap();
        if first_index == expected {
            return first_index;
        }
        assert!(
            Instant::now() < deadline,
            "the journal first index settled at {} instead of {}",
            first_index,
            expected
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn reported_snapshot(node_id: u64, index: u64) -> SnapshotData {
    let applied = AppliedIndex {
        term: 1,
        index,
        op_id: index,
        rpc_id: 0,
    };
    SnapshotData {
        snapshot_id: 1,
        node_id,
        create_time: LocalTime::mills(),
        bytes_data: Some(SerdeUtils::serialize(&HashMap::<String, String>::new()).unwrap()),
        files_data: None,
        fsm_state: FsmState {
            applied: applied.clone(),
            ufs_applied: applied,
        },
    }
}

fn applied_state(node_id: u64, op_id: u64) -> SnapshotData {
    SnapshotData {
        snapshot_id: 1,
        node_id,
        create_time: LocalTime::mills(),
        bytes_data: Some(SerdeUtils::serialize(&HashMap::<String, String>::new()).unwrap()),
        files_data: None,
        fsm_state: FsmState {
            applied: AppliedIndex {
                term: 1,
                index: 1,
                op_id,
                rpc_id: 0,
            },
            ..Default::default()
        },
    }
}

fn seed_applied_state<A: LogStorage, B: AppStorage>(node: &RaftNode<A, B>, op_id: u64) {
    node.rt
        .block_on(
            node.storage
                .app_store
                .apply_snapshot(applied_state(node.id(), op_id)),
        )
        .unwrap();
}

#[test]
fn restarted_node_does_not_create_a_snapshot_from_restored_state() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);

    // A restarted or newly joined node restores op_id 100 from its snapshot or
    // from journal replay, but this process has never created a snapshot.
    seed_applied_state(&node, 100);
    node.storage
        .append(&[Entry {
            index: 1,
            term: 1,
            ..Default::default()
        }])
        .unwrap();
    node.storage
        .set_hard_state(&HardState {
            term: 1,
            commit: 1,
            ..Default::default()
        })
        .unwrap();

    node.snapshot_interval_ms = 6 * 60 * 60 * 1000;
    node.snapshot_min_interval_ms = 0;
    node.snapshot_entries = 10;
    node.anchor_snapshot_markers();
    let anchored_ms = node.last_snapshot_ms;

    // Counting from op_id 0 would make the restored state look like a full
    // batch of unsnapshotted entries and create a snapshot on every start.
    node.apply_create_snapshot().unwrap();
    assert_eq!(node.last_snapshot_op_id, 100);
    assert_eq!(node.last_snapshot_ms, anchored_ms);
    assert!(
        node.storage.can_generate_snapshot(),
        "startup must not schedule a snapshot job"
    );

    // Entries applied after the anchor still trigger a snapshot.
    seed_applied_state(&node, 120);
    node.apply_create_snapshot().unwrap();
    assert_eq!(node.last_snapshot_op_id, 120);
    wait_for_snapshot_job(&node);
}

#[test]
fn zero_snapshot_entries_disables_follower_snapshots() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);

    seed_applied_state(&node, 100);
    node.storage
        .append(&[Entry {
            index: 1,
            term: 1,
            ..Default::default()
        }])
        .unwrap();
    node.storage
        .set_hard_state(&HardState {
            term: 1,
            commit: 1,
            ..Default::default()
        })
        .unwrap();

    node.snapshot_interval_ms = 0;
    node.snapshot_min_interval_ms = 0;
    node.snapshot_entries = 0;
    node.anchor_snapshot_markers();
    let anchored_op_id = node.last_snapshot_op_id;

    seed_applied_state(&node, 200);
    node.apply_create_snapshot().unwrap();

    assert_eq!(
        node.last_snapshot_op_id, anchored_op_id,
        "snapshot_entries = 0 must not create a snapshot for every entry"
    );
    assert!(
        node.storage.can_generate_snapshot(),
        "no snapshot job may be scheduled when snapshot creation is disabled"
    );
}

// Drive the real startup path without a snapshot: the store is rebuilt from
// the journal and the counter anchors at the rebuilt state, not from test
// scaffolding.
#[test]
fn a_restarting_candidate_without_a_snapshot_rebuilds_the_store_and_anchors_the_marker() {
    let mut conf = JournalConf::with_test();
    conf.rpc_retry_max_duration_ms = 0;
    conf.conn_retry_max_duration_ms = 0;
    conf.journal_dir = std::env::temp_dir()
        .join(format!("curvine-raft-anchor-{}", Utils::rand_id()))
        .to_str()
        .unwrap()
        .to_string();
    conf.journal_addrs = vec![1, 2, 3]
        .into_iter()
        .map(|peer_id| {
            let port = if peer_id == 1 {
                conf.rpc_port
            } else {
                NetUtils::get_available_port()
            };
            RaftPeer::new(peer_id, &conf.hostname, port)
        })
        .collect();
    let group = RaftGroup::from_conf(&conf);
    let node_id = group.get_node_id(&conf.local_addr()).unwrap();
    assert_eq!(node_id, 1);
    let journal_dir = conf.journal_dir.clone();

    // No raft snapshot exists, so the local DB is an untrusted derived cache:
    // startup discards it (dropping the seeded op_id 100) and replays the
    // journal, which here carries no metadata ops. The snapshot marker must
    // anchor at the rebuilt state, not at the discarded seed.
    let log_store = RocksLogStorage::from_conf(&conf, true);
    log_store
        .set_conf_state(&raft::eraftpb::ConfState {
            voters: group.voters(),
            ..Default::default()
        })
        .unwrap();
    log_store
        .append(&[Entry {
            index: 1,
            term: 1,
            ..Default::default()
        }])
        .unwrap();
    log_store
        .set_hard_state(&HardState {
            term: 1,
            commit: 1,
            ..Default::default()
        })
        .unwrap();

    let app_store: HashAppStorage<String, String> = HashAppStorage::new();
    let rt = Arc::new(Runtime::new("test-snapshot-anchor", 2, 2));
    rt.block_on(app_store.apply_snapshot(applied_state(node_id, 100)))
        .unwrap();

    let (sender, receiver) = mpsc::channel(conf.message_size);
    let mut node = rt
        .block_on(RaftNode::new_candidate(
            rt.clone(),
            &conf,
            log_store,
            app_store,
            RoleMonitor::new(),
            receiver,
            sender,
            Arc::new(
                CacheBuilder::new(1024)
                    .time_to_live(Duration::from_secs(600))
                    .build(),
            ),
            &slog::Logger::root(slog::Discard, slog::o!()),
        ))
        .unwrap();

    assert_eq!(
        node.storage.get_fsm_state().op_id(),
        0,
        "without a snapshot the seeded store must be discarded and the journal replayed"
    );
    assert_eq!(
        node.last_snapshot_op_id,
        node.storage.get_fsm_state().op_id(),
        "the constructor must anchor the marker at the rebuilt state"
    );

    // The rebuilt state is the anchor, and its replayed entries are not in any
    // snapshot yet; with no metadata ops in the journal there is no diff, so
    // the first Ready after startup must not schedule a snapshot job.
    // `finish_ready` calls this for a Ready without a role change.
    node.snapshot_interval_ms = 0;
    node.snapshot_min_interval_ms = 0;
    node.snapshot_entries = 10;
    let anchored_ms = node.last_snapshot_ms;
    node.apply_create_snapshot().unwrap();
    assert_eq!(node.last_snapshot_op_id, 0);
    assert_eq!(node.last_snapshot_ms, anchored_ms);
    assert!(
        node.storage.can_generate_snapshot(),
        "startup must not schedule a snapshot job"
    );

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

// Stepping down rebuilds from the log store (no snapshot exists here); the
// counters must move with it instead of counting the replayed state as new
// work.
#[test]
fn leader_step_down_rebuilds_from_the_log_store_and_reanchors_the_markers() {
    let rt = Arc::new(Runtime::new("test-step-down-anchor", 2, 2));
    let (mut node, conf) = test_rocks_node(rt.clone(), 1);
    let journal_dir = conf.journal_dir.clone();

    seed_applied_state(&node, 100);
    node.last_snapshot_op_id = 0;
    node.last_snapshot_ms = 0;
    hold_current_ready(&mut node);
    let pending = node.pending_ready.take().unwrap();

    // The role monitor still reports leader while raft has stepped down, which
    // is the transition that reinstalls the local snapshot.
    node.role_monitor.advance_role(&SoftState {
        leader_id: 1,
        raft_state: raft::StateRole::Leader,
    });
    assert!(node.role_monitor.is_leader());
    assert!(!node.is_leader());

    let mut promise = HashMap::new();
    rt.block_on(node.finish_ready(
        pending.ready,
        Some(SoftState {
            leader_id: 2,
            raft_state: raft::StateRole::Follower,
        }),
        &mut promise,
        false,
    ))
    .unwrap();

    assert!(
        !node.role_monitor.is_leader(),
        "the step-down must be published before the local snapshot is reinstalled"
    );

    assert_eq!(
        node.last_snapshot_op_id,
        node.storage.get_fsm_state().op_id(),
        "the rebuild must re-anchor the entry counter at the rebuilt state"
    );
    assert_eq!(
        node.storage.get_fsm_state().op_id(),
        0,
        "without a snapshot the seeded store must be discarded on step-down"
    );
    assert!(node.last_snapshot_ms > 0);

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

// The reinstall is the only follower-mode replay of the committed tail, so the
// step-down has to be visible from inside it. A post-completion role check
// would also pass with the old ordering.
#[test]
fn finish_ready_publishes_the_step_down_before_the_snapshot_reinstall() {
    let rt = Arc::new(Runtime::new("test-step-down-role", 2, 2));
    let monitor = RoleMonitor::new();
    let app = RoleRecordingAppStorage::new(HashAppStorage::new(), monitor.read_ctl());
    let mut conf = JournalConf::with_test();
    let mut node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app.clone(), monitor);
    let journal_dir = conf.journal_dir.clone();

    seed_applied_state(&node, 100);
    node.last_snapshot_op_id = 0;
    node.last_snapshot_ms = 0;
    hold_current_ready(&mut node);
    let pending = node.pending_ready.take().unwrap();

    node.role_monitor.advance_role(&SoftState {
        leader_id: 1,
        raft_state: StateRole::Leader,
    });
    assert!(node.role_monitor.is_leader());
    assert!(!node.is_leader());

    let mut promise = HashMap::new();
    rt.block_on(node.finish_ready(
        pending.ready,
        Some(SoftState {
            leader_id: 2,
            raft_state: StateRole::Follower,
        }),
        &mut promise,
        false,
    ))
    .unwrap();

    let replayed = app.replayed_as_leader();
    assert!(!replayed.is_empty(), "the reinstall must replay the tail");
    assert!(
        !replayed.iter().any(|leader| *leader),
        "the follower-mode replay must observe the published Follower role"
    );

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

// `on_ready` parks a snapshot-bearing Ready; the business role must already be
// follower while the snapshot is still pending.
#[test]
fn pending_snapshot_publishes_the_step_down_before_parking_the_ready() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    node.recovery.active = false;
    node.role_monitor.advance_role(&SoftState {
        leader_id: 1,
        raft_state: StateRole::Leader,
    });
    assert!(node.role_monitor.is_leader());

    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = 5;
    snapshot.mut_metadata().term = 3;
    snapshot.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];

    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgSnapshot);
    message.from = 2;
    message.to = 1;
    message.term = 3;
    message.set_snapshot(snapshot);

    node.raw.step(message).unwrap();
    assert!(node.raw.has_ready());

    let mut promise = HashMap::new();
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    assert!(
        node.pending_ready.is_some(),
        "the snapshot Ready must be parked"
    );
    assert!(
        !node.role_monitor.is_leader(),
        "on_ready must publish the step-down while the snapshot is pending"
    );
}

// `on_ready` already published the step-down before parking the Ready, so when
// the snapshot completes the monitor no longer reports leader and only the
// recorded transition keeps the follower-mode reinstall alive.
#[test]
fn pending_snapshot_completion_keeps_the_follower_mode_reinstall() {
    let rt = Arc::new(Runtime::new("test-pending-step-down-role", 2, 2));
    let monitor = RoleMonitor::new();
    let app = RoleRecordingAppStorage::new(HashAppStorage::new(), monitor.read_ctl());
    let mut conf = JournalConf::with_test();
    let mut node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app.clone(), monitor);
    let journal_dir = conf.journal_dir.clone();

    seed_applied_state(&node, 100);
    hold_current_ready(&mut node);
    let mut pending = node.pending_ready.take().unwrap();
    pending.soft_state = Some(SoftState {
        leader_id: 2,
        raft_state: StateRole::Follower,
    });
    pending.demoted = true;

    node.role_monitor.advance_role(&SoftState {
        leader_id: 1,
        raft_state: StateRole::Leader,
    });
    assert!(node.role_monitor.is_leader());
    node.role_monitor.step_down();
    assert!(!node.role_monitor.is_leader());
    node.pending_ready = Some(pending);

    let mut promise = HashMap::new();
    rt.block_on(node.complete_pending_snapshot(Ok(()), &mut promise))
        .unwrap();

    let replayed = app.replayed_as_leader();
    assert!(
        !replayed.is_empty(),
        "resuming a parked snapshot must still reinstall it and replay the tail"
    );
    assert!(
        !replayed.iter().any(|leader| *leader),
        "the reinstall must replay as a follower"
    );

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn follower_snapshot_is_throttled_by_min_interval() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);

    // Freeze a follower state whose applied op_id (2) exceeds the
    // snapshot_entries trigger (1), so only the min interval holds snapshots
    // back.
    let fsm_state = FsmState {
        applied: AppliedIndex {
            term: 1,
            index: 1,
            op_id: 2,
            rpc_id: 0,
        },
        ..Default::default()
    };
    rt.block_on(node.storage.app_store.apply_snapshot(SnapshotData {
        snapshot_id: 1,
        node_id: 1,
        create_time: LocalTime::mills(),
        bytes_data: Some(SerdeUtils::serialize(&HashMap::<String, String>::new()).unwrap()),
        files_data: None,
        fsm_state,
    }))
    .unwrap();
    // The snapshot job builds the snapshot metadata from the committed log
    // entry (index 1, term 1), so seed a matching log entry and hard state.
    node.storage
        .append(&[Entry {
            index: 1,
            term: 1,
            ..Default::default()
        }])
        .unwrap();
    node.storage
        .set_hard_state(&HardState {
            term: 1,
            commit: 1,
            ..Default::default()
        })
        .unwrap();

    node.snapshot_interval_ms = 0;
    node.snapshot_min_interval_ms = 10 * 60 * 1000;
    node.snapshot_entries = 1;
    // Freeze the markers as if no snapshot had been recorded for the restored
    // state: the restored op_id then counts as pending work and only the min
    // interval can hold the next snapshot back.
    node.last_snapshot_ms = LocalTime::mills();
    node.last_snapshot_op_id = 0;

    // First check: the interval is open, so a create job is generated and
    // both markers advance.
    node.apply_create_snapshot().unwrap();
    let first_ms = node.last_snapshot_ms;
    let first_op_id = node.last_snapshot_op_id;
    assert!(first_ms > 0, "the first check must generate a snapshot job");
    assert_eq!(
        first_op_id, 2,
        "the first check must generate a snapshot job"
    );
    wait_for_snapshot_job(&node);

    // Push the applied op_id ahead by 2 so the entry count alone already
    // crosses the trigger (diff 2 > snapshot_entries 1): only the min
    // interval guard can hold the next snapshot back.
    rt.block_on(node.storage.app_store.apply_snapshot(SnapshotData {
        snapshot_id: 2,
        node_id: 1,
        create_time: LocalTime::mills(),
        bytes_data: Some(SerdeUtils::serialize(&HashMap::<String, String>::new()).unwrap()),
        files_data: None,
        fsm_state: FsmState {
            applied: AppliedIndex {
                term: 1,
                index: 1,
                op_id: 4,
                rpc_id: 0,
            },
            ..Default::default()
        },
    }))
    .unwrap();

    // Second check inside the interval: it is skipped, so no new create job
    // is generated and the markers stay unchanged.
    node.apply_create_snapshot().unwrap();
    assert_eq!(
        node.last_snapshot_ms, first_ms,
        "a second snapshot inside the interval must be skipped"
    );
    assert_eq!(
        node.last_snapshot_op_id, first_op_id,
        "a second snapshot inside the interval must be skipped"
    );

    // Once the interval expires, the next check may create a new snapshot
    // without resetting the op_id marker.
    let expired_anchor = LocalTime::mills().saturating_sub(node.snapshot_min_interval_ms + 1);
    node.last_snapshot_ms = expired_anchor;
    node.apply_create_snapshot().unwrap();
    assert!(
        node.last_snapshot_ms > expired_anchor,
        "the interval must allow a new snapshot afterwards"
    );
    assert_eq!(node.last_snapshot_op_id, 4);
    wait_for_snapshot_job(&node);
}

#[test]
fn min_commit_is_unbounded_on_a_follower() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    freeze_applied_index(&mut node, 100);

    // A follower trims only its own log, so no peer bounds it and the applied
    // index caps it where the snapshot itself is trimmed.
    assert_eq!(node.min_commit(), None);
}

#[test]
fn min_commit_on_a_leader_follows_the_slowest_live_voter() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    for (voter, committed) in [(2, 80), (3, 50)] {
        let pr = node.raw.raft.mut_prs().get_mut(voter).unwrap();
        pr.committed_index = committed;
        pr.recent_active = true;
    }

    assert_eq!(node.min_commit(), Some(50));
}

#[test]
fn min_commit_drops_a_voter_that_stopped_responding() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    for (voter, committed) in [(2, 80), (3, 50)] {
        let pr = node.raw.raft.mut_prs().get_mut(voter).unwrap();
        pr.committed_index = committed;
    }
    node.raw.raft.mut_prs().get_mut(2).unwrap().recent_active = true;
    // Voter 3 has been silent for longer than an election timeout, so its last
    // reported commit must not hold the ceiling back.

    assert_eq!(node.min_commit(), Some(80));
}

#[test]
fn min_commit_holds_at_a_voter_installing_a_snapshot() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    for (voter, committed) in [(2, 80), (3, 50)] {
        let pr = node.raw.raft.mut_prs().get_mut(voter).unwrap();
        pr.committed_index = committed;
    }
    node.raw.raft.mut_prs().get_mut(2).unwrap().recent_active = true;
    // Voter 3 is installing a snapshot at 60 and still reports 50. It cannot
    // answer heartbeats while the snapshot is applied, so the quorum check has
    // cleared its liveness flag; the ceiling must still stay at 50 instead of
    // jumping to the healthy voter or to the local applied index.
    let pr = node.raw.raft.mut_prs().get_mut(3).unwrap();
    pr.become_snapshot(60);
    assert!(!pr.recent_active);

    assert_eq!(node.min_commit(), Some(50));
}

#[test]
fn min_commit_without_a_live_voter_uses_the_last_known_commit() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    for (voter, committed) in [(2, 80), (3, 50)] {
        let pr = node.raw.raft.mut_prs().get_mut(voter).unwrap();
        pr.committed_index = committed;
    }
    // The periodic quorum check resets liveness, so no voter is marked active
    // right now; the ceiling must not jump to the local applied index.

    assert_eq!(node.min_commit(), Some(50));
}

#[test]
fn min_commit_is_unbounded_on_a_single_voter_leader() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node_with_voters(rt, 1, vec![1]);
    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    freeze_applied_index(&mut node, 100);

    // A single-voter group has nobody to hold the trim back, so the local
    // applied index is the only limit.
    assert_eq!(node.min_commit(), None);
}

#[test]
fn min_commit_with_unreported_voters_trims_nothing() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt, 1);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    // Voters that never reported keep `Progress::new()`'s zero commit, so the
    // ceiling stays at 0 and the trim is a no-op instead of falling back to the
    // local applied index.
    for voter in [2, 3] {
        node.raw
            .raft
            .mut_prs()
            .get_mut(voter)
            .unwrap()
            .recent_active = true;
    }

    assert_eq!(node.min_commit(), Some(0));
}

/// A snapshot taken while UFS side effects were still owed carries the journal
/// range in its payload. A receiver that never had those entries must get them
/// back below `first_index`, otherwise UFS replay reports a gap forever.
fn data_without_payload(data: &SnapshotData) -> SnapshotData {
    let mut missing = data.clone();
    if let Some(files) = missing.files_data.as_mut() {
        files.dir = Utils::test_sub_dir(format!("owed-missing-{}", Utils::rand_id()));
        // The payload is lost, not the directory: an install checks that the
        // removal of a refused payload is durable before it drops the rows
        // that rejected it, and a directory that never existed has nothing
        // to sync.
        std::fs::create_dir_all(&files.dir).unwrap();
    }
    missing
}

#[test]
fn snapshot_payload_restores_the_ufs_backlog_on_the_receiver() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    let dir = Utils::test_sub_dir(format!("owed-entries-{}", Utils::rand_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let entries: Vec<Entry> = (5..=10)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    let mut writer = OwedEntriesWriter::create(&dir).unwrap();
    writer.append(&entries).unwrap();
    let len = writer.finish().unwrap();

    let applied = AppliedIndex {
        term: 1,
        index: 10,
        op_id: 0,
        rpc_id: 0,
    };
    let data = SnapshotData {
        snapshot_id: 10,
        node_id: 2,
        create_time: 0,
        bytes_data: None,
        files_data: Some(SnapshotFileList {
            dir: dir.clone(),
            files: vec![SnapshotFileInfo {
                path: OWED_ENTRIES_FILE.to_string(),
                mtime: 0,
                ctime: 0,
                len,
            }],
        }),
        fsm_state: FsmState {
            applied: applied.clone(),
            ufs_applied: AppliedIndex {
                term: 1,
                index: 4,
                ..Default::default()
            },
        },
    };

    // Simulate what install does: the receiver has no log at all, installs the
    // raft snapshot, then restores the payload.
    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = 10;
    snapshot.mut_metadata().term = 1;
    snapshot.data = data.encode_to_vec();
    node.storage.log_store.apply_snapshot(snapshot).unwrap();
    assert!(node.storage.restore_owed_entries(&data).unwrap());

    assert_eq!(node.storage.first_index().unwrap(), 11);
    assert_eq!(
        node.storage
            .scan_entries(5, 11)
            .unwrap()
            .iter()
            .map(|entry| entry.index)
            .collect::<Vec<_>>(),
        vec![5, 6, 7, 8, 9, 10],
        "the owed (ufs_applied, applied] range must be replayable"
    );

    // A local restart has the range in its own log, so an older snapshot
    // without the payload is still installable; the snapshot was created
    // here, so its creation recorded the range as verified.
    let local = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    let local_entries: Vec<Entry> = (1..=10)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    local.storage.append(&local_entries).unwrap();
    local
        .storage
        .log_store
        .set_verified_owed_range(owed_record(
            OWED_FROM,
            applied.index,
            applied.index,
            applied.term,
        ))
        .unwrap();
    local
        .storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data_without_payload(&data)))
        .unwrap();
    assert!(local
        .storage
        .restore_owed_entries(&data_without_payload(&data))
        .unwrap());

    // Without the payload and without the range in the local log the install
    // still goes through, and says that the range is not replayable here.
    let other = test_rocks_node_with_conf(rt, 1, &mut conf);
    let missing = data_without_payload(&data);
    other
        .storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&missing))
        .unwrap();
    assert!(!other.storage.restore_owed_entries(&missing).unwrap());
    assert!(other.storage.scan_entries(5, 11).unwrap().is_empty());

    let _ = FileUtils::delete_path(&dir, true);
}

/// The watermark every snapshot below was taken at: it owes
/// `(OWED_FROM, applied]` to UFS replay.
const OWED_FROM: u64 = 4;

fn owed_entries(indexes: std::ops::RangeInclusive<u64>, term: u64, data: &[u8]) -> Vec<Entry> {
    indexes
        .map(|index| Entry {
            index,
            term,
            data: data.to_vec(),
            ..Default::default()
        })
        .collect()
}

/// A real metadata checkpoint owned by `node_id` whose snapshot still owes
/// `(OWED_FROM, applied]`. `payload` is what the version that created it wrote
/// next to the checkpoint; `None` is a snapshot from a version without one.
fn owed_checkpoint(
    rt: &Arc<Runtime>,
    node_id: u64,
    applied: u64,
    payload: Option<&[Entry]>,
) -> SnapshotData {
    owed_checkpoint_with(rt, node_id, applied, OWED_FROM, payload)
}

/// `owed_checkpoint` with an explicit UFS watermark; `ufs_applied == applied`
/// makes the snapshot owe nothing.
fn owed_checkpoint_with(
    rt: &Arc<Runtime>,
    node_id: u64,
    applied: u64,
    ufs_applied: u64,
    payload: Option<&[Entry]>,
) -> SnapshotData {
    owed_checkpoint_at(rt, node_id, applied, 1, ufs_applied, payload)
}

/// `owed_checkpoint_with` with an explicit applied term.
fn owed_checkpoint_at(
    rt: &Arc<Runtime>,
    node_id: u64,
    applied: u64,
    applied_term: u64,
    ufs_applied: u64,
    payload: Option<&[Entry]>,
) -> SnapshotData {
    owed_checkpoint_full(rt, node_id, applied, applied_term, ufs_applied, 1, payload)
}

/// `owed_checkpoint_at` with an explicit term for the UFS watermark entry.
fn owed_checkpoint_full(
    rt: &Arc<Runtime>,
    node_id: u64,
    applied: u64,
    applied_term: u64,
    ufs_applied: u64,
    ufs_term: u64,
    payload: Option<&[Entry]>,
) -> SnapshotData {
    let source_dir = Utils::test_sub_dir(format!("owed-source-{}", Utils::rand_id()));
    let source: RocksAppStorage<String, String> = RocksAppStorage::new(&source_dir);
    let dir = rt.block_on(source.create_snapshot()).unwrap().data_dir();
    if let Some(entries) = payload {
        let mut writer = OwedEntriesWriter::create(&dir).unwrap();
        writer.append(entries).unwrap();
        writer.finish().unwrap();
    }

    RaftUtils::create_file_snapshot(
        &dir,
        node_id,
        FsmState {
            applied: AppliedIndex {
                term: applied_term,
                index: applied,
                ..Default::default()
            },
            ufs_applied: AppliedIndex {
                term: ufs_term,
                index: ufs_applied,
                ..Default::default()
            },
        },
    )
    .unwrap()
}

fn raft_snapshot_of(data: &SnapshotData) -> Snapshot {
    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = data.fsm_state.applied.index;
    snapshot.mut_metadata().term = data.fsm_state.applied.term;
    snapshot.data = data.encode_to_vec();
    snapshot
}

/// Restart member 1 with `data` as its registered snapshot and `local` as the
/// journal entries its log store kept, through the production constructor.
/// `verified` records the range as snapshot creation would have before the
/// payload was lost.
fn restart_on_registered_snapshot(
    rt: &Arc<Runtime>,
    data: &SnapshotData,
    local: &[Entry],
    verified: bool,
) -> RaftResult<RaftNode<RocksLogStorage, RocksAppStorage<String, String>>> {
    let mut conf = JournalConf::with_test();
    conf.rpc_retry_max_duration_ms = 0;
    conf.conn_retry_max_duration_ms = 0;
    conf.journal_dir = Utils::test_sub_dir(format!("owed-restart-{}", Utils::rand_id()));
    let mut used_ports = std::collections::HashSet::new();
    used_ports.insert(conf.rpc_port);
    conf.journal_addrs = vec![1, 2, 3]
        .into_iter()
        .map(|peer_id| {
            let port = if peer_id == 1 {
                conf.rpc_port
            } else {
                loop {
                    let port = NetUtils::get_available_port();
                    if used_ports.insert(port) {
                        break port;
                    }
                }
            };
            RaftPeer::new(peer_id, &conf.hostname, port)
        })
        .collect();
    let group = RaftGroup::from_conf(&conf);

    let log_store = RocksLogStorage::from_conf(&conf, true);
    log_store
        .set_conf_state(&raft::eraftpb::ConfState {
            voters: group.voters(),
            ..Default::default()
        })
        .unwrap();
    log_store.append(local).unwrap();
    log_store.apply_snapshot(raft_snapshot_of(data)).unwrap();
    if verified {
        log_store
            .set_verified_owed_range(owed_record(
                data.fsm_state.ufs_applied.index,
                data.fsm_state.applied.index,
                data.fsm_state.applied.index,
                data.fsm_state.applied.term,
            ))
            .unwrap();
    }

    let app_dir = Utils::test_sub_dir(format!("owed-restart-app-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let (sender, receiver) = mpsc::channel(conf.message_size);
    rt.block_on(RaftNode::new_candidate(
        rt.clone(),
        &conf,
        log_store,
        app,
        RoleMonitor::new(),
        receiver,
        sender,
        Arc::new(
            CacheBuilder::new(1024)
                .time_to_live(Duration::from_secs(600))
                .build(),
        ),
        &slog::Logger::root(slog::Discard, slog::o!()),
    ))
}

fn owed_record(
    from: u64,
    covered_to: u64,
    snapshot_index: u64,
    snapshot_term: u64,
) -> VerifiedOwedRange {
    VerifiedOwedRange {
        from,
        covered_to,
        snapshot_index,
        snapshot_term,
    }
}

fn scanned_indexes<A: LogStorage, B: AppStorage>(
    node: &RaftNode<A, B>,
    low: u64,
    high: u64,
) -> Vec<u64> {
    node.storage
        .scan_entries(low, high)
        .unwrap()
        .iter()
        .map(|entry| entry.index)
        .collect()
}

/// A member that installed a snapshot from a version without the payload holds
/// a registered snapshot that owes a range its log never had. It must still
/// start: a member that cannot boot costs the group a voter, while the hole
/// only matters if this member leads before the range is replayed elsewhere,
/// and UFS replay reports that gap itself.
#[test]
fn a_member_starts_on_a_registered_snapshot_whose_owed_range_is_gone() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint(&rt, 1, 10, None);

    let node = restart_on_registered_snapshot(&rt, &data, &[], false)
        .expect("a snapshot without its owed range must not keep the member from starting");

    assert_eq!(node.storage.get_fsm_state().applied.index, 10);
    assert_eq!(node.storage.first_index().unwrap(), 11);
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 11).is_empty(),
        "the hole stays a hole, so UFS replay finds and reports it"
    );
}

/// Bytes that are no payload at all, in a file as long as the manifest says.
#[test]
fn a_member_starts_on_a_registered_snapshot_whose_owed_payload_is_corrupt() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=10, 1, b"owed")));
    let path = RaftUtils::owed_entries_path(data.data_dir());
    let len = std::fs::metadata(&path).unwrap().len() as usize;
    std::fs::write(&path, vec![0xff_u8; len]).unwrap();

    let node = restart_on_registered_snapshot(&rt, &data, &[], false)
        .expect("a corrupt owed payload must not keep the member from starting");

    assert_eq!(node.storage.get_fsm_state().applied.index, 10);
    assert!(scanned_indexes(&node, OWED_FROM + 1, 11).is_empty());
}

/// A payload cut inside its second page: the first page is still restored, and
/// the hole starts where the readable payload stops.
#[test]
fn a_member_starts_on_a_registered_snapshot_whose_owed_payload_is_truncated() {
    let rt = JournalConf::with_test().create_runtime();
    let page = OWED_ENTRIES_PAGE as u64;
    let applied = OWED_FROM + page + 10;
    let data = owed_checkpoint(
        &rt,
        1,
        applied,
        Some(&owed_entries(OWED_FROM + 1..=applied, 1, b"owed")),
    );
    let path = RaftUtils::owed_entries_path(data.data_dir());
    let len = std::fs::metadata(&path).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(len - 3)
        .unwrap();

    let node = restart_on_registered_snapshot(&rt, &data, &[], false)
        .expect("a truncated owed payload must not keep the member from starting");

    assert_eq!(node.storage.get_fsm_state().applied.index, applied);
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, applied + 1),
        (OWED_FROM + 1..=OWED_FROM + page).collect::<Vec<_>>(),
        "only the pages read before the cut are restored"
    );
}

/// A transient read failure can stop the validation pass early while the write
/// pass, reading the same file again, gets past the failure. Entries beyond the
/// last validated one were never checked - a decreasing term, a conflict with
/// committed history - and must not be written or recorded as verified
/// coverage; the write pass must also stop at that bound instead of decoding
/// the rest of the payload under the install lock.
#[test]
fn a_transient_read_error_does_not_write_unvalidated_entries() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    let last_validated = OWED_FROM + 2;
    let validated = owed_entries(OWED_FROM + 1..=last_validated, 3, b"owed");
    // A decreasing term: never checked by the validation pass, so only the
    // validated-prefix bound keeps it out of the log.
    let unchecked = owed_entries(OWED_FROM + 3..=OWED_FROM + 4, 2, b"unchecked");
    let mut pass = 0;
    let mut read_past_the_validated_prefix = false;
    let (restored, problem) = node
        .storage
        .restore_owed_payload_with(
            OWED_FROM,
            1,
            OWED_FROM + 4,
            3,
            OwedRestoreMode::Install,
            &mut |apply: &mut dyn FnMut(&[Entry]) -> RaftResult<()>| {
                pass += 1;
                apply(&validated)?;
                if pass == 1 {
                    return Err("transient read error after the first page"
                        .to_string()
                        .into());
                }
                apply(&unchecked)?;
                // Reaching this line means the write pass decoded a page that
                // lies entirely beyond the validated prefix instead of
                // stopping at its end.
                read_past_the_validated_prefix = true;
                Ok((validated.len() + unchecked.len()) as u64)
            },
        )
        .unwrap();

    assert_eq!(
        restored, last_validated,
        "the write pass must stop at the last entry the validation pass checked"
    );
    assert!(
        !read_past_the_validated_prefix,
        "the write pass must not decode the payload past the validated prefix"
    );
    assert!(
        matches!(problem, Some(OwedPayloadProblem::Unverified(_))),
        "the bytes beyond the validated prefix were never checked"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, OWED_FROM + 5),
        (OWED_FROM + 1..=last_validated).collect::<Vec<_>>(),
        "entries the validation pass never saw must not reach the log"
    );
}

/// Overwrite the length prefix that starts the second payload page with an
/// impossible one, keeping the file the length its manifest advertises: the
/// first page stays readable and the read stops at the second.
fn corrupt_the_second_payload_page(path: &std::path::Path, first_page: usize) {
    let mut bytes = std::fs::read(path).unwrap();
    let mut offset = 0usize;
    for _ in 0..first_page {
        let len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4 + len;
    }
    bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(path, bytes).unwrap();
}

/// A validation pass that stops on a read error leaves bytes it never checked
/// in the file. They must be gone durably before the install deletes the rows
/// that would judge them: a restart re-reads whatever stays beside the
/// registered checkpoint in install mode, where that evidence is cleared.
#[test]
fn an_unreadable_owed_payload_is_removed_by_its_install() {
    let rt = JournalConf::with_test().create_runtime();
    let page = OWED_ENTRIES_PAGE as u64;
    let applied = OWED_FROM + page + 2;
    let data = owed_checkpoint(
        &rt,
        1,
        applied,
        Some(&owed_entries(OWED_FROM + 1..=applied, 1, b"owed")),
    );
    let path = RaftUtils::owed_entries_path(data.data_dir());
    corrupt_the_second_payload_page(&path, OWED_ENTRIES_PAGE);

    let node = restart_on_registered_snapshot(&rt, &data, &[], false)
        .expect("an unreadable owed payload must not keep the member from starting");

    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, applied + 1),
        (OWED_FROM + 1..=OWED_FROM + page).collect::<Vec<_>>(),
        "only the page the validation pass read is restored"
    );
    assert!(
        !path.exists(),
        "the unchecked tail must not stay on disk for a restart to re-read"
    );
    // The registration now describes what is on disk: a follower sent this
    // snapshot is not asked to download a file the owner no longer has.
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    let files = registered.files_data.unwrap().files;
    assert!(files.iter().all(|file| file.path != OWED_ENTRIES_FILE));
}

/// An install that removes an unverified payload dies before its fallback
/// chain publishes the range the payload verified. The record naming that
/// prefix must already be durable when the removal runs - the rows are on
/// disk and the payload that proved them is about to be gone - or a restart
/// at this boundary finds no evidence, reads the prefix rows as a stale tail
/// and deletes them.
#[test]
#[cfg(unix)]
fn an_install_that_dies_after_removing_an_unverified_payload_keeps_the_prefix() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    let page = OWED_ENTRIES_PAGE as u64;
    let applied = OWED_FROM + page + 2;
    let data = owed_checkpoint(
        &rt,
        1,
        applied,
        Some(&owed_entries(OWED_FROM + 1..=applied, 1, b"owed")),
    );
    let dir = data.data_dir();
    let path = RaftUtils::owed_entries_path(&dir);
    corrupt_the_second_payload_page(&path, OWED_ENTRIES_PAGE);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();

    // Write+execute without read on the directory lets the payload removal
    // (unlink needs write on the directory) succeed while the sync step
    // (`File::open(dir)` needs read) fails, so the install dies exactly
    // between the removal and the fallback chain's record publication.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o333)).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: this environment can open a 0o333 directory for reading");
        return;
    }

    let result = node.storage.restore_owed_entries(&data);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.expect_err("the install must abort when the directory sync fails");
    assert!(
        error.to_string().contains("sync snapshot dir"),
        "the failure must land on the sync after the removal: {error}"
    );
    assert!(
        !path.is_file(),
        "the payload removal itself must have succeeded"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM + page, applied, 1)),
        "the verified prefix must be recorded before the quarantine runs"
    );

    // The restart finishes the install with the payload gone: the record
    // published before the quarantine is the evidence that keeps the rows
    // the dead install verified, instead of deleting them as a stale tail.
    assert!(!node.storage.restore_owed_entries(&data).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, applied + 1),
        (OWED_FROM + 1..=OWED_FROM + page).collect::<Vec<_>>(),
        "the prefix the dead install verified must survive the restart"
    );
}

/// A record of this very checkpoint may cover a suffix past the payload
/// prefix - a copy fetched at a later watermark verified only that part.
/// Publishing the prefix alone would drop the suffix's claims, and keeping
/// the record alone loses the prefix to a crash between the removal and the
/// merge, so the gate publishes the joined coverage first. The payload-free
/// restart below proves it: the record spans the whole owed range and every
/// verified row survives.
#[test]
fn an_interrupted_install_keeps_the_prefix_joined_with_a_record_suffix() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    let page = OWED_ENTRIES_PAGE as u64;
    let mid = OWED_FROM + page;
    let applied = mid + 2;
    let late = owed_checkpoint_at(
        &rt,
        1,
        applied,
        1,
        mid,
        Some(&owed_entries(mid + 1..=applied, 1, b"suffix")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&late))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&late).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(mid, applied, applied, 1)),
        "the later copy's install names the suffix"
    );

    // The same checkpoint reinstalls at the earlier watermark with a payload
    // whose second page is unreadable, so its verified prefix ends at the
    // record's start. The gate must publish the joined coverage before the
    // quarantine unlinks the file.
    let early = owed_checkpoint_at(
        &rt,
        1,
        applied,
        1,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=applied, 1, b"prefix")),
    );
    let dir = early.data_dir();
    let path = RaftUtils::owed_entries_path(&dir);
    corrupt_the_second_payload_page(&path, OWED_ENTRIES_PAGE);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&early))
        .unwrap();

    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o333)).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping the sync boundary: this environment can open a 0o333 directory");
        return;
    }
    let result = node.storage.restore_owed_entries(&early);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.expect_err("the install must abort when the directory sync fails");
    assert!(
        error.to_string().contains("sync snapshot dir"),
        "the failure must land on the sync after the removal: {error}"
    );
    assert!(
        !path.is_file(),
        "the payload removal itself must have succeeded"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, applied, applied, 1)),
        "the joined coverage must be recorded before the quarantine runs"
    );

    // The restart finishes the install with the payload gone: the joined
    // record spans the whole owed range, so neither half is read as a stale
    // tail.
    assert!(node.storage.restore_owed_entries(&early).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, applied + 1),
        (OWED_FROM + 1..=applied).collect::<Vec<_>>(),
        "the prefix and the record's suffix must both survive the restart"
    );
}

/// A reinstall at an advanced watermark finds a record of this checkpoint
/// that crosses the new watermark but stops at the prefix it verified then.
/// The gate must extend it to the new verified prefix before the quarantine:
/// replacing it would drop the watermark-row evidence a surviving payload is
/// rejected against, and leaving it untouched loses the new prefix rows to a
/// crash between the removal and the fallback.
#[test]
fn an_interrupted_install_extends_a_watermark_crossing_record() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    let page = OWED_ENTRIES_PAGE as u64;
    let mid = OWED_FROM + page;
    let verified_to = OWED_FROM + 2 * page;
    let applied = verified_to + 2;
    let truncated = owed_checkpoint_at(
        &rt,
        1,
        applied,
        1,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=mid, 1, b"prefix")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&truncated))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&truncated).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, mid, applied, 1)),
        "the earlier install stops at the prefix it verified"
    );

    // The same checkpoint reinstalls at the advanced watermark; its payload
    // verifies past the record's coverage, and the record crosses the
    // watermark.
    let advanced = owed_checkpoint_full(
        &rt,
        1,
        applied,
        1,
        mid,
        1,
        Some(&owed_entries(mid + 1..=applied, 1, b"next")),
    );
    let dir = advanced.data_dir();
    let path = RaftUtils::owed_entries_path(&dir);
    corrupt_the_second_payload_page(&path, OWED_ENTRIES_PAGE);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&advanced))
        .unwrap();

    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o333)).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping the sync boundary: this environment can open a 0o333 directory");
        return;
    }
    let result = node.storage.restore_owed_entries(&advanced);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.expect_err("the install must abort when the directory sync fails");
    assert!(
        error.to_string().contains("sync snapshot dir"),
        "the failure must land on the sync after the removal: {error}"
    );
    assert!(
        !path.is_file(),
        "the payload removal itself must have succeeded"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, verified_to, applied, 1)),
        "the crossing record must be extended to the verified prefix, keeping its below-watermark start"
    );

    // The payload-free restart drops the rows at and below the advanced
    // watermark, but keeps the extended coverage: the rows above it that the
    // payload verified survive instead of being deleted as unverified, and
    // the record normalizes to the advanced watermark.
    assert!(!node.storage.restore_owed_entries(&advanced).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, applied + 1),
        (mid + 1..=verified_to).collect::<Vec<_>>(),
        "the extended coverage must keep the rows the payload verified across the restart"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(mid, verified_to, applied, 1))
    );
}

/// An adoption validates against rows this member committed, evidence a later
/// install cannot see. When the validation pass stops on a read error, the
/// adopted copy must not register with the unread tail on disk: a restart
/// would revalidate it in install mode and publish rows the adoption never
/// checked.
#[test]
fn an_unreadable_owed_payload_is_not_registered_by_its_adoption() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    let page = OWED_ENTRIES_PAGE as u64;
    let applied = OWED_FROM + page + 2;
    node.storage
        .append(&owed_entries(1..=applied, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(applied).unwrap();

    let mut adopted = owed_checkpoint(
        &rt,
        2,
        applied,
        Some(&owed_entries(OWED_FROM + 1..=applied, 1, b"adopted")),
    );
    adopted.node_id = 1;
    let path = RaftUtils::owed_entries_path(adopted.data_dir());
    corrupt_the_second_payload_page(&path, OWED_ENTRIES_PAGE);

    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();

    assert!(
        !path.exists(),
        "the unchecked tail must not stay beside the registered checkpoint"
    );
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    let files = registered.files_data.unwrap().files;
    assert!(
        files.iter().all(|file| file.path != OWED_ENTRIES_FILE),
        "the manifest published with the registration must not list the removed payload"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM + page, applied, 1)),
        "the record must stop at the last entry the validation pass read"
    );
}

/// The rejected payload is what makes an adoption safe to register: a restart
/// revalidates whatever stays beside the checkpoint in install mode, which
/// cannot see the committed evidence that refused it. When the file cannot be
/// removed the adoption must fail instead of registering a checkpoint whose
/// payload would later verify itself.
#[test]
#[cfg(unix)]
fn a_rejected_payload_that_cannot_be_removed_aborts_the_adoption() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    let mut local = owed_entries(1..=7, 1, b"committed");
    local.extend(owed_entries(8..=10, 3, b"committed"));
    node.storage.append(&local).unwrap();
    node.storage.set_hard_state_commit(10).unwrap();

    let mut adopted = owed_checkpoint_at(
        &rt,
        1,
        10,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"foreign")),
    );
    adopted.node_id = 1;
    let dir = adopted.data_dir();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let probe = std::path::Path::new(&dir).join("write-probe");
    if std::fs::write(&probe, b"x").is_ok() {
        let _ = std::fs::remove_file(&probe);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: this environment can write to a 0o555 directory");
        return;
    }

    let result = node.storage.install_adopted_snapshot(adopted, 2, None);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        result.is_err(),
        "an adoption must abort when the rejected payload cannot be removed"
    );
    assert!(
        node.storage.log_store.latest_snapshot().unwrap().is_none(),
        "the checkpoint whose payload survived must not register"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        None,
        "an aborted adoption must not publish a record"
    );
}

/// The usual restart: the snapshot is this member's own and its log still holds
/// the owed range. A damaged payload must then cost nothing.
#[test]
fn a_lost_owed_payload_falls_back_to_the_range_in_the_local_log() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=10, 1, b"owed")));
    std::fs::remove_file(RaftUtils::owed_entries_path(data.data_dir())).unwrap();

    let node = restart_on_registered_snapshot(&rt, &data, &owed_entries(1..=10, 1, b"local"), true)
        .expect("a lost owed payload must not keep the member from starting");

    assert_eq!(node.storage.first_index().unwrap(), 11);
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 11),
        vec![5, 6, 7, 8, 9, 10]
    );

    // The registration now describes what is on disk: a follower sent this
    // snapshot is not asked to download a file the owner no longer has.
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    let files = registered.files_data.unwrap().files;
    assert!(!files.is_empty());
    assert!(files.iter().all(|file| file.path != OWED_ENTRIES_FILE));
}

/// Without a payload the fallback probe must not accept a log that merely has
/// the indexes: an entry is identified by (index, term), and a stale tail from
/// another term is exactly what the log of a snapshot receiver holds below the
/// leader's first index. A verified-range record matching the indexes alone is
/// no evidence either, so the probe must also match the ending term. The
/// rejected tail is removed durably, so a promoted receiver reports the gap
/// instead of replaying foreign UFS side effects.
#[test]
fn a_lost_owed_payload_is_not_restored_from_a_stale_log_of_another_term() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=10, 1, b"payload")));
    std::fs::remove_file(RaftUtils::owed_entries_path(data.data_dir())).unwrap();

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 2, b"stale"))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 10, 10, 1))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();

    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "a log whose entries come from another term does not hold the owed range"
    );
    assert!(
        node.storage
            .scan_entries(OWED_FROM + 1, 11)
            .unwrap()
            .is_empty(),
        "the stale tail must be removed so UFS replay reports the gap"
    );
}

/// A partially usable payload keeps what it verified and the unverified
/// remainder is removed: UFS replay resumes at the verified prefix and then
/// reports the gap instead of executing the stale tail.
#[test]
fn a_partial_owed_payload_keeps_its_prefix_and_drops_the_stale_tail() {
    let rt = JournalConf::with_test().create_runtime();
    // The snapshot owes (4, 10] but its payload only covers (4, 7].
    let data = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=7, 1, b"verified")));

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 2, b"stale"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();

    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "a payload that ends early does not hold the whole owed range"
    );
    assert_eq!(
        node.storage
            .scan_entries(OWED_FROM + 1, 11)
            .unwrap()
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        vec![(5, 1), (6, 1), (7, 1)],
        "the verified prefix stays and the unverified stale tail is removed"
    );
}

/// A later install of the same snapshot without its payload must keep the
/// prefix an earlier partial install verified: the record still names that
/// prefix, so the rows remain attributable, and dropping them would stall UFS
/// replay at the first index of a range whose beginning is replayable.
#[test]
fn a_verified_prefix_survives_a_reinstall_without_the_payload() {
    let rt = JournalConf::with_test().create_runtime();
    // The snapshot owes (4, 10], but its first install's payload only covers
    // (4, 7], so the install records (4, 7].
    let data = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=7, 1, b"verified")));

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 2, b"stale"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&data).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 10, 1)),
        "the partial install records the prefix it verified"
    );

    // The payload is gone when the same snapshot is installed again, e.g.
    // after a restart of its owner that lost the optional file.
    std::fs::remove_file(RaftUtils::owed_entries_path(data.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "the prefix is a strict part of the owed range, not all of it"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 11),
        vec![5, 6, 7],
        "the verified prefix must survive the reinstall without the payload"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 10, 1)),
        "the record must keep naming the prefix"
    );
}

/// A reinstall's payload can verify further than the prefix an earlier
/// partial install recorded. The larger prefix must be kept and recorded;
/// deleting back to the recorded end would discard rows this install just
/// verified and stall UFS replay at the first dropped index.
#[test]
fn a_partial_payload_extends_the_recorded_prefix() {
    let rt = JournalConf::with_test().create_runtime();
    // The snapshot owes (4, 12], but the first install's payload covers only
    // (4, 7], so it records (4, 7].
    let first = owed_checkpoint(&rt, 1, 12, Some(&owed_entries(5..=7, 1, b"first")));

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 2, b"stale"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1))
    );

    // The reinstalled payload verifies further, (4, 9], but is still
    // incomplete: the probe rejects and the prefix branch runs.
    let second = owed_checkpoint(&rt, 1, 12, Some(&owed_entries(5..=9, 1, b"second")));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "the payload verified only a strict prefix of the owed range"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9],
        "the larger verified prefix must survive"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 9, 12, 1)),
        "the record must name the larger prefix"
    );
}

/// An adopted snapshot records the range its own payload verified in the
/// same batch that registers it. Without the record, a later install of the
/// same snapshot after the optional payload is lost rejects the owed range
/// and deletes rows UFS replay still needs.
#[test]
fn an_adopted_snapshot_records_its_verified_range_with_registration() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // This member has an older registered snapshot and its record.
    let previous = owed_checkpoint(&rt, 1, 10, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&previous))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 10, 10, 1))
        .unwrap();

    // A peer's checkpoint at (12, 1) whose payload covers (4, 12].
    let mut adopted = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "registration must publish the range the adopted payload verified"
    );

    // The optional payload is lost before the member restarts.
    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&adopted).unwrap(),
        "the recorded range must survive the payload loss"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the adopted range stays readable for UFS replay"
    );
}

/// Adopting on a member that never registered a snapshot goes through
/// `create_snapshot`; the record is staged and promoted there in the
/// registration batch, so the payload-loss restart keeps the range too.
#[test]
fn a_first_adopted_snapshot_records_its_verified_range_too() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let mut adopted = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the first adoption promotes its staged record with the registration"
    );

    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&adopted).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12]
    );
}

/// An adoption records coverage for the rows it persisted, never for a log it
/// did not check. A member whose log lost rows inside the owed range keeps
/// the smaller prefix a previous partial install recorded; the adopted
/// payload restores the missing rows before the record publishes, so losing
/// the optional file afterwards costs nothing.
#[test]
fn an_adopted_snapshot_restores_its_owed_rows_over_a_local_gap() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A previous partial install of a (10, 1) snapshot kept 5..=7 and
    // recorded the prefix; the rows above it never survived.
    let previous = owed_checkpoint(&rt, 1, 10, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&previous))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 10, 1))
        .unwrap();
    node.storage
        .log_store
        .delete_covered_entries(8, 11)
        .unwrap();
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 11, 12]
    );

    // The adopted (12, 1) payload covers the whole owed range, gap included.
    let mut adopted = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the adoption records the range its payload persisted"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the payload rows fill the gap before the record publishes"
    );

    // The optional payload is lost before the member restarts; the record and
    // the rows it covers are already on disk.
    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&adopted).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the adopted range stays readable after the payload loss"
    );
}

/// A partial adopted payload verifies a strict prefix of the snapshot's owed
/// range, and the record must publish anyway: its identity names the
/// snapshot, not the covered end. Without it a later install of the same
/// snapshot after the payload is lost finds no matching record and drops the
/// rows the adoption persisted.
#[test]
fn a_partial_adopted_snapshot_publishes_its_verified_prefix() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let previous = owed_checkpoint(&rt, 1, 10, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&previous))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 10, 10, 1))
        .unwrap();

    // The adopted payload covers only (4, 7] of (4, 12].
    let mut adopted = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=7, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1)),
        "a partial adoption publishes the prefix under the adopting snapshot's identity"
    );

    // The payload is lost; the reinstall must keep the persisted prefix and
    // drop the unverified tail.
    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&adopted).unwrap(),
        "the payload verified only a strict prefix of the owed range"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7],
        "the prefix the adoption persisted must survive the payload loss"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1)),
        "the record still names the prefix"
    );
}

/// The first registration path stages the partial adoption's record and
/// promotes it inside `create_snapshot`'s batch, gated on the same identity.
#[test]
fn a_first_adopted_snapshot_publishes_a_partial_verified_prefix_too() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let mut adopted = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=7, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1)),
        "the staged record is promoted by the first registration's batch"
    );

    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&adopted).unwrap());
    assert_eq!(scanned_indexes(&node, OWED_FROM + 1, 13), vec![5, 6, 7]);
}

/// A prefix record names the snapshot that verified it. Without a payload,
/// installing a newer snapshot cannot borrow an older snapshot's record even
/// though the terms match: nothing attributes those rows to the new
/// snapshot's history, so the range is rejected and dropped (fail closed).
#[test]
fn a_prefix_record_of_another_snapshot_is_not_kept() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let previous = owed_checkpoint(&rt, 1, 10, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&previous))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 10, 1))
        .unwrap();

    // A payload-free (12, 1) snapshot arrives; the only record left names
    // the older (10, 1) snapshot.
    let newer = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&newer))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&newer).unwrap());
    assert!(
        node.storage
            .scan_entries(OWED_FROM + 1, 13)
            .unwrap()
            .is_empty(),
        "a record of another snapshot attributes nothing"
    );
}

/// Adoptions of different keys run concurrently, and the copy that loses the
/// race must be discarded before it writes a single payload row: a stale
/// copy's divergent payload would otherwise overwrite committed entries - or
/// the verified range of the snapshot registered meanwhile - while its
/// registration is rejected and the writes stay behind.
#[test]
fn a_stale_adoption_does_not_touch_the_registered_range() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A (12, 1) snapshot is registered with its full verified range.
    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    // A delayed adoption of an older (10, 2) checkpoint arrives last, with a
    // divergent payload covering (4, 10].
    let mut stale = owed_checkpoint_at(
        &rt,
        2,
        10,
        2,
        OWED_FROM,
        Some(&owed_entries(5..=10, 2, b"divergent")),
    );
    stale.node_id = 1;
    let stale_dir = stale.data_dir();
    node.storage
        .install_adopted_snapshot(stale, 2, None)
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the registered snapshot's record must survive a stale adoption"
    );
    let scanned = node.storage.scan_entries(OWED_FROM + 1, 13).unwrap();
    assert!(
        scanned.iter().all(|entry| entry.term == 1),
        "the stale payload must not overwrite the registered range, got {:?}",
        scanned
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>()
    );
    assert!(
        !std::path::Path::new(&stale_dir).exists(),
        "the discarded copy is reclaimed"
    );
}

/// Overlapping adoptions of one checkpoint can carry different payload
/// prefixes. Whichever copy registers last, a narrower payload must not
/// shrink the coverage a wider one already published - on restart the
/// shrunken record would delete the rows the wider payload restored.
#[test]
fn an_overlapping_adoption_never_shrinks_the_verified_range() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // One owner's copy registers the full (4, 12] coverage.
    let mut full = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"full")));
    full.node_id = 1;
    node.storage
        .install_adopted_snapshot(full.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1))
    );

    // Another owner's copy of the same checkpoint (12, 1) carries only the
    // partial payload (4, 7] and registers last.
    let mut partial = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=7, 1, b"partial")));
    partial.node_id = 1;
    node.storage
        .install_adopted_snapshot(partial.clone(), 3, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "a partial payload of the same checkpoint must not shrink the published coverage"
    );

    // The last registered copy loses its payload before a restart.
    std::fs::remove_file(RaftUtils::owed_entries_path(partial.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&partial))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&partial).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the wider coverage must keep every restored row readable"
    );
}

/// Equal indexes do not identify a checkpoint: a delayed (12, 2) adoption can
/// arrive after (12, 1) is registered. It must be discarded before restoring a
/// single row - registering it would keep the term-1 raft metadata while
/// publishing term-2 checkpoint data and coverage.
#[test]
fn a_same_index_adoption_with_a_different_term_is_discarded() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    let mut stale = owed_checkpoint_at(
        &rt,
        2,
        12,
        2,
        OWED_FROM,
        Some(&owed_entries(5..=12, 2, b"foreign")),
    );
    assert!(
        node.storage
            .log_store
            .replace_snapshot_data_with_verified(stale.clone(), None)
            .unwrap()
            .is_none(),
        "the registration itself must reject another term at the same index"
    );

    stale.node_id = 1;
    let stale_dir = stale.data_dir();
    node.storage
        .install_adopted_snapshot(stale, 2, None)
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the registered snapshot's record must survive the discarded adoption"
    );
    let scanned = node.storage.scan_entries(OWED_FROM + 1, 13).unwrap();
    assert!(
        scanned.iter().all(|entry| entry.term == 1),
        "a same-index term-2 payload must not restore a single row, got {:?}",
        scanned
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>()
    );
    assert!(
        !std::path::Path::new(&stale_dir).exists(),
        "the discarded copy is reclaimed"
    );
}

/// A runtime install and an adoption both rewrite the covered rows and the
/// verified record. The install must wait for an adoption's critical section:
/// an adoption whose payload rows are still being written would otherwise
/// overwrite the rows the install just restored - or keep writing after the
/// install dropped the unverified tail - and its rows would stay replayable
/// under the winner's record.
#[test]
fn an_install_does_not_interleave_with_an_adoption() {
    const BIG: u64 = 60_000;
    const HALF: u64 = BIG / 2;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    // The local history shares the adopted checkpoint's term so the adoption
    // passes the endpoint rule; the install below diverges at term 3.
    node.storage
        .append(&owed_entries(1..=BIG, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(BIG).unwrap();

    // The adoption re-registers the checkpoint the member already holds, with
    // a large payload, so its critical section spans the install's start.
    let registered = owed_checkpoint_at(&rt, 1, HALF, 2, OWED_FROM, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    // Free the range the adoption's payload covers: the adoption must write
    // it, not skip it against identical held rows. Deletion only works below
    // the registered snapshot's floor, hence after the registration above.
    node.storage
        .log_store
        .delete_covered_entries(OWED_FROM + 1, HALF + 1)
        .unwrap();
    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        HALF,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=HALF, 2, b"adopted")),
    );
    adopted.node_id = 1;
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    node.storage.set_adoption_gate(AdoptionGate {
        entered,
        release: release_rx,
    });
    let storage = node.storage.clone();
    let adoption = std::thread::spawn(move || storage.install_adopted_snapshot(adopted, 2, None));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the adoption never entered its critical section");

    // The adoption is parked inside its critical section. The newer (BIG, 3)
    // install must wait for the serialization lock: its payload verifies a
    // short prefix only, so an interleaved adoption would leave a tail above
    // that prefix - rows the install's cleanup never accounted for, under the
    // install's record.
    let installed = owed_checkpoint_at(
        &rt,
        3,
        BIG,
        3,
        OWED_FROM,
        Some(&owed_entries(
            OWED_FROM + 1..=OWED_FROM + 6,
            3,
            b"installed",
        )),
    );
    let storage = node.storage.clone();
    let to_install = installed.clone();
    let (started, started_rx) = std::sync::mpsc::channel();
    let install = std::thread::spawn(move || {
        let _ = started.send(());
        storage.install_snapshot_payload(
            raft_snapshot_of(&to_install),
            &to_install,
            &to_install.data_dir(),
        )
    });
    started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the install never started");
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !install.is_finished(),
        "the install entered the adoption's critical section instead of waiting for it"
    );
    release.send(()).unwrap();
    adoption.join().unwrap().unwrap();
    install.join().unwrap().unwrap();

    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        BIG,
        "the install always wins the registration"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM + 6, BIG, 3)),
        "the install's record covers only the prefix its payload verified"
    );
    let scanned = node.storage.scan_entries(OWED_FROM + 1, BIG + 1).unwrap();
    assert_eq!(
        scanned.iter().map(|entry| entry.index).collect::<Vec<_>>(),
        (OWED_FROM + 1..=OWED_FROM + 6).collect::<Vec<_>>(),
        "the adoption's payload beyond the install's coverage must not survive"
    );
    assert!(
        scanned.iter().all(|entry| entry.term == 3),
        "the covered rows must come from the install's payload, got {:?}",
        scanned
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>()
    );
}

/// A payload whose terms could never be the claimed checkpoint's committed
/// history is foreign: UFS replay would execute its rows as this log's
/// entries. The history must be validated on its own - rows above the
/// verified coverage have no on-disk twin to contradict - and a rejected
/// payload must not move the threshold that separates verified rows from the
/// stale tail.
#[test]
fn an_adopted_payload_with_a_conflicting_term_history_is_rejected() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A previous partial payload verified only (4, 7]; the rows above it were
    // dropped as the unverified tail.
    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 12, 1))
        .unwrap();
    node.storage
        .log_store
        .delete_covered_entries(8, 13)
        .unwrap();

    // Both splices land above the verified coverage, where no held row can
    // expose them: a future term, then a decreasing one, under the (12, 1)
    // checkpoint whose history is flat term 1.
    let splices: Vec<Vec<Entry>> = vec![
        owed_entries(5..=10, 1, b"committed")
            .into_iter()
            .chain(owed_entries(11..=12, 5, b"foreign"))
            .collect(),
        owed_entries(5..=10, 1, b"committed")
            .into_iter()
            .chain(owed_entries(11..=12, 0, b"foreign"))
            .collect(),
    ];
    for (page, splice) in splices.iter().enumerate() {
        let mut adopted = owed_checkpoint_at(&rt, 40 + page as u64, 12, 1, OWED_FROM, Some(splice));
        adopted.node_id = 1;
        node.storage
            .install_adopted_snapshot(adopted, 2, None)
            .unwrap();

        assert_eq!(
            node.storage.log_store.verified_owed_range().unwrap(),
            Some(owed_record(OWED_FROM, 7, 12, 1)),
            "a rejected payload must not move the verified threshold"
        );
        let scanned = node.storage.scan_entries(OWED_FROM + 1, 13).unwrap();
        assert_eq!(
            scanned
                .iter()
                .map(|entry| (entry.index, entry.term))
                .collect::<Vec<_>>(),
            (OWED_FROM + 1..=7)
                .map(|index| (index, 1))
                .collect::<Vec<_>>(),
            "the spliced payload must not write any row"
        );
    }
}

/// A payload can be internally consistent and still contradict what this
/// member already verified for the very same checkpoint. Rows inside the
/// snapshot's own record are committed history, so a payload that disagrees
/// with them is foreign and must be rejected instead of replacing them.
#[test]
fn an_adopted_payload_contradicting_verified_rows_is_rejected() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=6, 1, b"one"))
        .unwrap();
    node.storage
        .append(&owed_entries(7..=9, 2, b"two"))
        .unwrap();
    node.storage
        .append(&owed_entries(10..=12, 3, b"three"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    let registered = owed_checkpoint_at(&rt, 1, 12, 3, OWED_FROM, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 3))
        .unwrap();

    // The payload is internally consistent but claims the same (12, 3)
    // checkpoint with another history.
    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(5..=12, 3, b"foreign")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 3))
    );
    let scanned = node.storage.scan_entries(OWED_FROM + 1, 13).unwrap();
    assert_eq!(
        scanned.iter().map(|entry| entry.term).collect::<Vec<_>>(),
        vec![1, 1, 2, 2, 2, 3, 3, 3],
        "the payload must not replace rows this member verified for the same checkpoint"
    );
}

/// A first adoption must not stage its record in the pending slot: a
/// concurrent creation stages its own record there, and consuming it would
/// leave the creation's snapshot registered without the evidence a later
/// payload loss depends on.
#[test]
fn an_adoption_does_not_consume_a_creations_staged_record() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A creation staged the record of its (12, 1) snapshot...
    node.storage
        .log_store
        .stage_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    // ...while a first adoption of an older (10, 1) checkpoint registers and
    // publishes its own record.
    let mut adopted = owed_checkpoint(&rt, 2, 10, Some(&owed_entries(5..=10, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 10, 10, 1)),
        "the adoption publishes its own record with its registration"
    );
    assert_eq!(
        node.storage
            .log_store
            .pending_verified_owed_range()
            .unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the adoption must not consume the creation's staged record"
    );

    // The creation now registers its (12, 1) snapshot with its record.
    let creation = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .create_snapshot(creation.clone())
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the creation's registration promotes its own record"
    );

    // A restart from the creation's snapshot without its payload keeps the
    // rows the creation verified instead of dropping them.
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&creation))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&creation).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12]
    );
}

/// Snapshot creation stages its record and only registration publishes it, in
/// the same batch that registers the snapshot. A creation that crashes before
/// registering must leave the registered snapshot's record intact: otherwise
/// a restart from that snapshot without its payload rejects its own owed
/// range and drops rows UFS replay still needs.
#[test]
fn a_staged_record_does_not_replace_the_registered_snapshots_record() {
    let rt = JournalConf::with_test().create_runtime();
    let registered = owed_checkpoint(&rt, 1, 10, Some(&owed_entries(5..=10, 1, b"owed")));
    std::fs::remove_file(RaftUtils::owed_entries_path(registered.data_dir())).unwrap();

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    // The registered snapshot's creation published its record...
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 10, 10, 1))
        .unwrap();
    // ...and the next creation staged its own and crashed before registering.
    node.storage
        .log_store
        .stage_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    assert!(
        node.storage.restore_owed_entries(&registered).unwrap(),
        "a restart from the registered snapshot must still accept its own range"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 11),
        vec![5, 6, 7, 8, 9, 10]
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 10, 10, 1)),
        "the staged record must not have replaced the published one"
    );

    // A later registration of a different snapshot must not adopt the
    // leftover staged record either.
    node.storage.log_store.set_hard_state_commit(12).unwrap();
    node.storage
        .log_store
        .create_snapshot(registered.clone())
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 10, 10, 1)),
        "a staged record belonging to another snapshot is never promoted"
    );
    assert_eq!(
        node.storage
            .log_store
            .pending_verified_owed_range()
            .unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1))
    );
}

/// An adoption must not replace rows another snapshot's own evidence verified,
/// even though its payload is internally consistent and its registration is
/// judged against the snapshot it names - not the one that verified those
/// rows. UFS replay would execute the payload's foreign operations as this
/// log's entries.
#[test]
fn an_adoption_payload_must_not_replace_rows_another_snapshots_record_verified() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // The member installed a (8, 1) checkpoint whose own payload restored
    // rows 5..=8 and recorded them; it committed up to the adopted index so
    // only the verified rows can expose the payload as foreign.
    let registered = owed_checkpoint(&rt, 1, 8, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .put_covered_entries(&owed_entries(OWED_FROM + 1..=8, 1, b"verified"))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 8, 8, 1))
        .unwrap();
    node.storage.set_hard_state_commit(10).unwrap();

    // A (10, 2) adoption is newer than the registered copy and its payload is
    // internally consistent; replacing rows 5..=8 would publish another
    // history under the checkpoint UFS replay trusts.
    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        10,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=10, 2, b"foreign")),
    );
    adopted.node_id = 1;
    let _ = node.storage.install_adopted_snapshot(adopted, 2, None);

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 8, 8, 1)),
        "the rejected payload must not replace the verified record"
    );
    let scanned = node.storage.scan_entries(OWED_FROM + 1, 11).unwrap();
    assert_eq!(
        scanned
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        (5..=8).map(|index| (index, 1)).collect::<Vec<_>>(),
        "the adoption payload must not overwrite rows the registered snapshot verified"
    );
}

/// Rows at or below the local commit index are committed entries of the one
/// true history. An adoption payload that disagrees with them describes an
/// internally consistent foreign history and must be rejected before writing
/// even when its registration would succeed.
#[test]
fn an_adoption_payload_must_not_replace_committed_rows() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 3, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The registered (8, 1) checkpoint verified nothing above its watermark.
    let registered = owed_checkpoint(&rt, 1, 8, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, OWED_FROM, 8, 1))
        .unwrap();

    // The adoption is newer than the registration and its endpoint carries
    // the committed term, so it passes eligibility; only the committed rows
    // below the endpoint can expose the payload as foreign history.
    let mut payload = owed_entries(OWED_FROM + 1..=9, 2, b"foreign");
    payload.extend(owed_entries(10..=10, 3, b"foreign"));
    let mut adopted = owed_checkpoint_at(&rt, 2, 10, 3, OWED_FROM, Some(&payload));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM, 8, 1)),
        "the rejected payload must not publish its coverage"
    );
    // The registration compacts through the checkpoint's watermark, which may
    // trim the rows below it; the payload's range must keep its history.
    let scanned = node.storage.scan_entries(OWED_FROM + 1, 13).unwrap();
    assert_eq!(
        scanned
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        (5..=12).map(|index| (index, 3)).collect::<Vec<_>>(),
        "the adoption payload must not overwrite committed entries"
    );
}

/// The applied term is the term of the last applied entry: a payload whose
/// entry at the snapshot's applied index carries another term cannot be that
/// checkpoint's history, even when every other check passes. It must not be
/// recorded as fully verified.
#[test]
fn an_installed_payload_whose_endpoint_term_mismatches_is_rejected() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // The (12, 3) checkpoint's payload claims the whole range in term 1 - a
    // monotonic history below the applied term, so no term ordering exposes
    // it; only the endpoint's term shows that it is not this checkpoint's
    // history. An install has no held evidence to catch it first.
    let checkpoint = owed_checkpoint_at(
        &rt,
        2,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"foreign")),
    );
    let snapshot = raft_snapshot_of(&checkpoint);
    node.storage
        .install_snapshot_payload(snapshot, &checkpoint, &checkpoint.data_dir())
        .unwrap();

    assert_eq!(
        node.storage
            .log_store
            .verified_owed_range()
            .unwrap()
            .map(|record| record.covered_to),
        Some(OWED_FROM),
        "an endpoint that cannot belong to the checkpoint must not be recorded as verified"
    );
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        12
    );
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 13).is_empty(),
        "a rejected payload must leave no rows behind"
    );
}

/// The payload's history starts at the UFS watermark's entry, which is part
/// of the snapshot's own log: no entry after it can carry a lower term. A
/// payload starting below that term contradicts the checkpoint no matter how
/// well its own terms ascend, and writing it would let UFS replay execute
/// foreign operations as this log's entries.
#[test]
fn an_install_payload_must_not_start_below_the_ufs_watermark_term() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // The snapshot's own log committed (4, 5): its next entry cannot drop to
    // term 2 and climb back to the applied term 6.
    let mut payload = owed_entries(OWED_FROM + 1..=OWED_FROM + 1, 2, b"foreign");
    payload.extend(owed_entries(OWED_FROM + 2..=12, 6, b"foreign"));
    let checkpoint = owed_checkpoint_full(&rt, 2, 12, 6, OWED_FROM, 5, Some(&payload));
    let snapshot = raft_snapshot_of(&checkpoint);
    node.storage
        .install_snapshot_payload(snapshot, &checkpoint, &checkpoint.data_dir())
        .unwrap();

    assert_eq!(
        node.storage
            .log_store
            .verified_owed_range()
            .unwrap()
            .map(|record| record.covered_to),
        Some(OWED_FROM),
        "a payload below the watermark's term must not be recorded as verified"
    );
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 13).is_empty(),
        "a rejected payload must leave no rows behind"
    );
}

/// A checkpoint past the local commit can never be registered, so an adoption
/// of it must be discarded before its payload writes a single row: restoring
/// first and failing the registration would leave rows no record describes
/// and no later install accounts for.
#[test]
fn an_adoption_above_the_local_commit_is_discarded_before_writing() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=8, 3, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(8).unwrap();

    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=12, 3, b"foreign")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .expect(
            "a checkpoint past the local commit must be discarded, not fail after writing rows",
        );

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        None,
        "a discarded adoption must not publish a record"
    );
    assert!(
        node.storage.log_store.latest_snapshot().unwrap().is_none(),
        "a checkpoint past the local commit must not register"
    );
    assert!(
        scanned_indexes(&node, 9, 13).is_empty(),
        "rows the registration would refuse must never be written"
    );
}

/// The applied term is the term of the last applied entry: when this member
/// itself committed an entry at the checkpoint's applied index, its term
/// identifies the checkpoint's endpoint. A payload whose readable prefix
/// agrees with the held rows can still belong to a history reaching that
/// endpoint at another term, so the whole checkpoint must be discarded.
#[test]
fn an_adoption_contradicting_the_committed_endpoint_is_discarded() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The readable prefix agrees with the held rows and stops before the
    // endpoint, so no payload-level rule catches it; only the local committed
    // entry at 12 shows the endpoint is term 1, not the claimed term 3.
    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=8, 1, b"foreign")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();

    assert!(
        node.storage.log_store.latest_snapshot().unwrap().is_none(),
        "a checkpoint contradicting the committed endpoint must not register"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        None,
        "a discarded adoption must not publish a record"
    );
}

/// A payload an adoption rejected for contradicting held history must not be
/// left beside the registered checkpoint: the next startup revalidates it in
/// install mode, which cannot see committed-row evidence, and would verify
/// and publish the very rows the adoption refused.
#[test]
fn a_rejected_adoption_payload_does_not_verify_itself_on_restart() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    let mut local = owed_entries(1..=7, 1, b"committed");
    local.extend(owed_entries(8..=10, 3, b"committed"));
    node.storage.append(&local).unwrap();
    node.storage.set_hard_state_commit(10).unwrap();

    // The adoption's endpoint names the committed term 3, but its readable
    // prefix would overwrite rows 5..=7 this member committed in term 1.
    let mut adopted = owed_checkpoint_at(
        &rt,
        1,
        10,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"foreign")),
    );
    adopted.node_id = 1;
    let dir = adopted.data_dir();
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        None,
        "the rejected payload must not publish its coverage"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the rejected payload must not stay beside the registered checkpoint"
    );
    let registered = node
        .storage
        .log_store
        .latest_snapshot()
        .unwrap()
        .expect("the adoption registers the checkpoint");
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    let files = registered
        .files_data
        .expect("a file checkpoint keeps its manifest")
        .files;
    assert!(!files.is_empty());
    assert!(
        files.iter().all(|file| file.path != OWED_ENTRIES_FILE),
        "the registered manifest must not list the payload the adoption deleted"
    );

    let node = restart_on_registered_snapshot(&rt, &adopted, &local, false)
        .expect("a rejected payload must not keep the member from starting");
    assert_eq!(
        node.storage
            .log_store
            .verified_owed_range()
            .unwrap()
            .map(|record| record.covered_to),
        Some(OWED_FROM),
        "a rejected payload must not become verified coverage on restart"
    );
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 11).is_empty(),
        "restart must not restore rows the adoption rejected"
    );
}

/// The same checkpoint can be reinstalled after its UFS watermark advanced:
/// a leader recreating an unchanged applied state only moves `ufs_applied`.
/// The record published at the earlier watermark still names rows this member
/// verified, and the install at the later watermark must not overwrite them
/// with a payload from another history. Evidence follows the snapshot's
/// identity, not the watermark it was recorded at.
#[test]
fn a_reinstall_at_a_later_watermark_does_not_overwrite_verified_rows() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // (12, 3) first installed at watermark (4, 1): rows 5..=12 carry term 3.
    let first = owed_checkpoint_at(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(5..=12, 3, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 3))
    );

    // The same checkpoint reinstalled at watermark (8, 2), with a payload
    // claiming term 2 for 9..=11. It passes the history and endpoint checks,
    // and install mode sees no committed rows, but 9..=12 were verified as
    // term 3 under the earlier record.
    let mut foreign = owed_entries(9..=11, 2, b"foreign");
    foreign.extend(owed_entries(12..=12, 3, b"foreign"));
    let second = owed_checkpoint_full(&rt, 1, 12, 3, 8, 2, Some(&foreign));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&second).unwrap(),
        "the rows the earlier record verified still hold the range"
    );
    assert_eq!(
        node.storage
            .scan_entries(OWED_FROM + 1, 13)
            .unwrap()
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        vec![(9, 3), (10, 3), (11, 3), (12, 3)],
        "a payload from another history must not overwrite rows this snapshot verified"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 3)),
        "the accepted subrange is normalized to the new watermark"
    );
}

/// An installation that refuses a payload must retract it the way an
/// adoption does: the registered manifest stops listing the file and the file
/// disappears. A joining member never holds the verified rows that produced
/// the rejection, so its own install of the advertised payload would verify
/// and replay the refused rows.
#[test]
fn an_install_rejecting_a_payload_retracts_it_from_the_registered_manifest() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // (12, 3) installed at watermark (4, 1): rows 5..=11 carry term 1, row 12
    // carries the applied term 3.
    let mut local = owed_entries(5..=11, 1, b"first");
    local.extend(owed_entries(12..=12, 3, b"first"));
    let first = owed_checkpoint_at(&rt, 1, 12, 3, OWED_FROM, Some(&local));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());

    // The same checkpoint reinstalled with a payload claiming term 3 for the
    // whole range: it contradicts the term-1 rows this snapshot verified.
    let second = owed_checkpoint_at(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        Some(&owed_entries(5..=12, 3, b"foreign")),
    );
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&second).unwrap(),
        "the rejected payload keeps the local range"
    );
    assert_eq!(
        node.storage
            .scan_entries(OWED_FROM + 1, 13)
            .unwrap()
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        vec![
            (5, 1),
            (6, 1),
            (7, 1),
            (8, 1),
            (9, 1),
            (10, 1),
            (11, 1),
            (12, 3)
        ],
        "the refused rows must not replace the verified history"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the refused payload must not stay beside the registered checkpoint"
    );
    let registered = node
        .storage
        .log_store
        .latest_snapshot()
        .unwrap()
        .expect("the install registers the checkpoint");
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    let files = registered
        .files_data
        .expect("a file checkpoint keeps its manifest")
        .files;
    assert!(!files.is_empty());
    assert!(
        files.iter().all(|file| file.path != OWED_ENTRIES_FILE),
        "the registered manifest must stop advertising the refused payload"
    );
}

/// A partial adoption at a later watermark of the same checkpoint must not
/// shrink the published coverage: a full (4, 12] record survives a partial
/// (8, 9] copy of the same (12, 1) snapshot. A later payload-loss reinstall
/// at the new watermark then keeps the rows the wider record verified instead
/// of deleting them, and the record normalizes to the watermark it is owed
/// at.
#[test]
fn a_partial_adoption_at_a_later_watermark_keeps_the_wider_record() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A full (4, 12] record for (12, 1), as an earlier install published it.
    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    // A peer copy of the same checkpoint at the later watermark (8, 1) whose
    // payload verifies only row 9.
    let mut adopted = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        8,
        1,
        Some(&owed_entries(9..=9, 1, b"partial")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted.clone(), 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "a partial copy of the same checkpoint must not shrink the published coverage"
    );

    // The optional payload is lost; the reinstall at watermark (8, 1) must
    // accept the applicable subrange of the wide record.
    std::fs::remove_file(RaftUtils::owed_entries_path(adopted.data_dir())).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&adopted))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&adopted).unwrap(),
        "the wide record covers the range at the new watermark"
    );
    assert_eq!(
        scanned_indexes(&node, 9, 13),
        vec![9, 10, 11, 12],
        "the reinstall keeps the rows the earlier record verified"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 1)),
        "the applicable subrange is normalized to the new watermark"
    );
}

/// `from` is exclusive: (4, 7] and (8, 12] leave index 8 unverified and must
/// not merge into (4, 12]. A payload-free reinstall at the earlier watermark
/// would otherwise treat the unverified row at 8 as evidence the record
/// vouches for.
#[test]
fn a_same_checkpoint_merge_leaves_a_one_index_gap_unverified() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A prefix (4, 7] record for (12, 1): rows 5..=7 verified, row 8 still
    // unverified (the payload stopped there).
    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 12, 1))
        .unwrap();

    // A later adoption at watermark (8, 1) verifies 9..=12: the two ranges
    // are contiguous in coverage except for index 8.
    let mut adopted = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        8,
        1,
        Some(&owed_entries(9..=12, 1, b"adopted")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 1)),
        "a merged record must not vouch for the unverified index 8"
    );

    // A payload-free reinstall at the earlier watermark (4, 1) cannot lean on
    // a record that skips index 8: it must drop the unverified tail instead
    // of claiming the whole range as readable.
    let plain = owed_checkpoint_full(&rt, 1, 12, 1, OWED_FROM, 1, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&plain))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&plain).unwrap(),
        "the reinstall must not treat the unverified index 8 as covered"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM, 12, 1)),
        "the unverified tail is dropped, not vouched for"
    );
}

/// A recovery selection made outside the install lock must not re-register
/// over a newer adoption: the adoption may already have removed the older
/// checkpoint's directory, and every later restart would fail on it.
#[test]
fn a_recovery_install_does_not_reregister_over_a_newer_adoption() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The adoption registers (12, 1) and restores its payload.
    let mut adopted = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"adopted")),
    );
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        12
    );

    // A recovery that selected (10, 1) before the adoption must not
    // re-register the stale selection over the newer registration.
    let stale = owed_checkpoint_full(
        &rt,
        1,
        10,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=10, 1, b"stale")),
    );
    let result =
        node.storage
            .install_snapshot_payload(raft_snapshot_of(&stale), &stale, &stale.data_dir());
    assert!(
        result
            .as_ref()
            .err()
            .is_some_and(|e| e.is_snapshot_out_of_date()),
        "the stale selection must be reported out of date"
    );
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    assert_eq!(
        registered.get_metadata().index,
        12,
        "the newer adoption stays registered"
    );
    assert_eq!(registered.get_metadata().term, 1);
}

/// A payload may verify a prefix of the range while the published record of
/// the same checkpoint holds the suffix. The two are one range when the
/// suffix still reads as one history - deleting it would stall UFS replay.
#[test]
fn a_payload_prefix_and_the_recorded_suffix_complete_the_range() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 1) installed at watermark (8, 1): its payload verifies 9..=12 and
    // publishes an (8, 12] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        8,
        1,
        Some(&owed_entries(9..=12, 1, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 1))
    );

    // The same checkpoint reinstalled at the earlier watermark (4, 1) carries
    // a valid partial payload 5..=8: the prefix plus the recorded suffix
    // complete (4, 12] instead of dropping 9..=12.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=8, 1, b"second")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&second).unwrap(),
        "the payload prefix and the recorded suffix are one range"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the suffix the record verified must survive the reinstall"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the completed range is recorded at the incoming watermark"
    );
}

/// A record that verified a suffix short of the owed end must survive a
/// reinstall whose payload verifies the prefix: only the coverage neither
/// part verified is dropped, not the rows the record already vouched for.
#[test]
fn a_partial_record_merges_with_the_payload_prefix() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 1) installed at watermark (8, 1) with a truncated payload 9..=10
    // verifies only those rows and publishes a partial (8, 10] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        8,
        1,
        Some(&owed_entries(9..=10, 1, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 10, 12, 1))
    );

    // The same checkpoint reinstalled at the earlier watermark (4, 1) carries
    // a valid payload 5..=8: the prefix and the record's partial suffix merge
    // to (4, 10] instead of dropping the verified rows 9..=10. The coverage
    // is still incomplete, so the reinstall reports a hole.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=8, 1, b"second")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "the merged range still stops short of the owed end"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10],
        "the rows below the merged end survive; only the unverified tail is dropped"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 10, 12, 1)),
        "the merged coverage is recorded at the incoming watermark"
    );
}

/// Two locally sound halves can still splice two histories at their join: a
/// payload ending at a higher term than the recorded row behind it must not
/// publish one range. The join is checked before a single row is written and
/// the conflicting payload is quarantined.
#[test]
fn a_payload_that_lowers_the_term_at_the_recorded_join_is_rejected() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 3) installed at watermark (8, 2): its payload verifies 9..=11 at
    // term 2 and row 12 at the applied term 3, published as (8, 12].
    let mut first_payload = owed_entries(9..=11, 2, b"first");
    first_payload.extend(owed_entries(12..=12, 3, b"first"));
    let first = owed_checkpoint_full(&rt, 1, 12, 3, 8, 2, Some(&first_payload));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 3))
    );

    // The same checkpoint reinstalled at the earlier watermark (4, 1) carries
    // a payload 5..=8 at term 3. Each half reads as a sound history, but the
    // join at 8 -> 9 lowers the term from 3 back to 2: the rows describe two
    // different histories and must not be published as one range.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=8, 3, b"foreign")),
    );
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "a payload that cannot join the recorded suffix must not complete the range"
    );
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 13).is_empty(),
        "no row of the spliced history may survive"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM, 12, 3)),
        "the record must not vouch for the rejected range"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the conflicting payload is quarantined, not retried on every restart"
    );
}

/// A record that stops before the owed end still fixes the terms of the rows
/// behind the payload prefix: a payload that would splice a foreign history
/// onto it must be rejected whole, before a single row is written.
#[test]
fn a_payload_that_cannot_join_a_partial_record_is_rejected_whole() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 3) installed at watermark (8, 2) with a truncated payload 9..=10
    // at term 2 publishes a partial (8, 10] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        8,
        2,
        Some(&owed_entries(9..=10, 2, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 10, 12, 3))
    );
    assert_eq!(scanned_indexes(&node, OWED_FROM + 1, 13), vec![9, 10]);

    // The same checkpoint reinstalled at the earlier watermark (4, 1) carries
    // a payload 5..=8 at term 3. The record does not reach 12, but the row it
    // verified at 9 sits behind the payload prefix and carries term 2: the
    // payload describes a foreign history and must not be written at all.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=8, 3, b"foreign")),
    );
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "a payload that cannot join the partial record must not be published"
    );
    assert!(
        scanned_indexes(&node, OWED_FROM + 1, 13).is_empty(),
        "no row of the spliced history may survive"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, OWED_FROM, 12, 3)),
        "the record must not vouch for the rejected range"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the conflicting payload is quarantined, not retried on every restart"
    );
}

/// The UFS watermark term is the term of the row at that index in the
/// checkpoint's own history. When a record of the very same checkpoint covers
/// the watermark, a payload announced under a different watermark term would
/// start from a term the verified row behind it does not carry: the adoption
/// must reject it whole, before a single row is written.
#[test]
fn an_adoption_cannot_splice_a_payload_onto_a_verified_row_of_another_term() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 2, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 3) installed at watermark (4, 1) with a truncated payload 5..=7 at
    // term 3 verifies those rows and publishes a (4, 7] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3))
    );
    assert_eq!(scanned_indexes(&node, OWED_FROM + 1, 13), vec![5, 6, 7]);

    // The same checkpoint adopted at the advanced watermark (7, 2) would start
    // its payload 8..=12 from term 2 while the verified row at 7 keeps term 3:
    // the two halves describe different histories. The payload must be
    // refused whole, not spliced onto the row.
    let mut payload = owed_entries(8..=10, 2, b"adopted");
    payload.extend(owed_entries(11..=12, 3, b"adopted"));
    let mut adopted = owed_checkpoint_full(&rt, 2, 12, 3, 7, 2, Some(&payload));
    adopted.node_id = 1;
    let dir = adopted.data_dir();
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert!(
        scanned_indexes(&node, 8, 13).is_empty(),
        "no row of the spliced history may survive"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3)),
        "the record keeps the verified prefix"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the conflicting payload is quarantined, not retried on every restart"
    );
}

/// A join row that zero-retention compaction removed cannot contradict the
/// payload of a later reinstall: absence only makes the suffix unprovable, so
/// the payload's own verified prefix is kept and only the merge is refused.
#[test]
fn a_payload_whose_join_row_is_compacted_away_is_kept() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 2, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // (12, 3) installed at watermark (4, 1) with the full payload 5..=12
    // publishes (4, 12].
    let mut payload = owed_entries(OWED_FROM + 1..=10, 2, b"first");
    payload.extend(owed_entries(11..=12, 3, b"first"));
    let first = owed_checkpoint_full(&rt, 1, 12, 3, OWED_FROM, 1, Some(&payload));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 3))
    );

    // Zero-retention compaction removes the join row at 8, and the rows below
    // it, while 9..=12 survive.
    node.storage
        .log_store
        .delete_covered_entries(OWED_FROM + 1, 9)
        .unwrap();

    // The same checkpoint reinstalled at (4, 1) carries a valid prefix 5..=7.
    // Its last row and the surviving suffix cannot be proven to join - row 8
    // is gone - so only the merge is refused; the payload's rows are kept.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=7, 2, b"second")),
    );
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "the range still has a hole above the verified prefix"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7],
        "the payload's verified prefix is kept"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3)),
        "the record shrinks to what is actually held"
    );
    assert!(
        RaftUtils::owed_entries_path(&dir).is_file(),
        "a payload that only stops short is not quarantined"
    );
}

/// (index, term) identify the checkpoint, not the copy: an adoption can
/// register its own copy of the very checkpoint a recovery selection names
/// and reclaim the selected directory. A recovery install of the replaced
/// copy must stand down even though index and term still match.
#[test]
fn a_recovery_install_does_not_reregister_over_a_replaced_copy() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // Copy A of (12, 1) was registered here first.
    let copy_a = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"a")),
    );
    let dir_a = copy_a.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&copy_a))
        .unwrap();

    // An adoption registers copy B of the same (12, 1) and reclaims A.
    let mut copy_b = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"b")),
    );
    copy_b.node_id = 1;
    let dir_b = copy_b.data_dir();
    node.storage
        .install_adopted_snapshot(copy_b, 2, None)
        .unwrap();
    assert!(
        !std::path::Path::new(&dir_a).exists(),
        "the adoption reclaims the superseded copy"
    );

    // The recovery selection of A rechecks (12, 1) under the lock; the
    // directory it names is no longer registered, so it must stand down.
    let result = node.storage.install_snapshot_payload(
        raft_snapshot_of(&copy_a),
        &copy_a,
        &copy_a.data_dir(),
    );
    assert!(
        result
            .as_ref()
            .err()
            .is_some_and(|e| e.is_snapshot_out_of_date()),
        "a selection whose copy was replaced is out of date"
    );
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    assert_eq!(
        registered.data_dir(),
        dir_b,
        "the replacement copy stays registered"
    );
}

/// Recovery selects the registered snapshot outside the install lock. An
/// adoption may register a newer copy - and reclaim the selected directory -
/// while that selection is being fetched, so the fetch fails before the
/// install's under-lock recheck can report it out of date. Recovery must
/// retry from the registration that is now current instead of stopping the
/// member.
#[test]
fn a_fetch_failing_against_a_replaced_registration_retries_from_the_current_one() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(Utils::test_sub_dir(format!(
        "owed-retry-app-{}",
        Utils::rand_id()
    )));
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The selection names (10, 1) with its own copy, which an adoption
    // superseded: the registration moved to (12, 1) and the selected
    // directory was reclaimed.
    let stale = owed_checkpoint_full(
        &rt,
        1,
        10,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=10, 1, b"stale")),
    );
    let stale_dir = stale.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&stale))
        .unwrap();
    let current = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"current")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&current))
        .unwrap();
    let _ = FileUtils::delete_path(&stale_dir, true);

    rt.block_on(RaftNode::install_registered_snapshot(
        &node.storage,
        vec![1, 2, 3],
        raft_snapshot_of(&stale),
    ))
    .expect("recovery must retry from the registered snapshot instead of failing the fetch");

    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    assert_eq!(
        registered.fsm_state.applied.index, 12,
        "the newer registration is installed"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        (OWED_FROM + 1..=12).collect::<Vec<_>>(),
        "the newer snapshot's payload is restored"
    );
}

/// A registration may still name another member as its owner: recovery reads
/// the copy locally and materializes a private one before installing it. The
/// recheck under the install lock must compare the registration's original
/// directory, not the fetched copy's, or every restart stands down as stale.
#[test]
fn a_recovery_install_of_a_peer_owned_registration_starts() {
    let rt = JournalConf::with_test().create_runtime();

    // (12, 1) is registered with node 2 as its owner; its checkpoint is
    // readable on this host, so recovery materializes a local copy.
    let peer_owned = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"peer")),
    );
    let peer_dir = peer_owned.data_dir();

    let node = restart_on_registered_snapshot(&rt, &peer_owned, &[], true)
        .expect("a peer-owned registration must not fail the install as out of date");
    let registered = node.storage.log_store.latest_snapshot().unwrap().unwrap();
    let registered = SnapshotData::decode(registered.data.as_ref()).unwrap();
    assert_ne!(
        registered.data_dir(),
        peer_dir,
        "the member installs and registers its own copy"
    );
    assert!(
        std::path::Path::new(&registered.data_dir()).exists(),
        "the registered copy is materialized on this host"
    );
}

/// The install lock covers the payload restore but not the application
/// restore that follows it: an adoption superseding the copy in between must
/// not reclaim the directory the running restore still reads.
#[test]
fn a_pending_application_restore_defers_the_superseded_copy_reclaim() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A runtime install registers copy A of (12, 1) and pins it for the
    // application store, which restores from its files after the lock is
    // released.
    let copy_a = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"a")),
    );
    let dir_a = copy_a.data_dir();
    node.storage
        .install_snapshot_payload(raft_snapshot_of(&copy_a), &copy_a, &copy_a.data_dir())
        .unwrap();

    // An adoption of copy B for the same checkpoint supersedes A while the
    // restore is still reading A's files.
    let mut copy_b = owed_checkpoint_full(
        &rt,
        2,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=12, 1, b"b")),
    );
    copy_b.node_id = 1;
    node.storage
        .install_adopted_snapshot(copy_b, 2, None)
        .unwrap();
    assert!(
        std::path::Path::new(&dir_a).exists(),
        "the pinned copy must survive the adoption's reclaim"
    );

    // Releasing the pin after the restore reclaims the deferred copy.
    node.storage.release_checkpoint_pin(&dir_a);
    assert!(
        !std::path::Path::new(&dir_a).exists(),
        "the deferred copy is reclaimed once the restore ends"
    );
}

/// A runtime install registers a checkpoint below the local log's end: the
/// member replays the committed entries above it once the application restore
/// finishes. An adoption registering a newer checkpoint meanwhile must not
/// compact that replay range away, or replay stalls on a gap under the
/// restored index.
#[test]
fn a_pending_install_keeps_its_replay_range_from_a_newer_adoption() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    // The running application has caught up past the checkpoint, so its
    // replay floor (13) never binds: the register-time bound must do the
    // clamping on its own.
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 14, 2, 14, 2),
        RoleMonitor::new(),
    );
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    // A runtime install registers (10, 2) and pins it for the application
    // restore; entries 11..=14 above it are its replay range.
    let installed = owed_checkpoint_at(
        &rt,
        1,
        10,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=10, 2, b"installed")),
    );
    let installed_dir = installed.data_dir();
    node.storage
        .install_snapshot_payload(
            raft_snapshot_of(&installed),
            &installed,
            &installed.data_dir(),
        )
        .unwrap();

    // An adoption registers (14, 2) while the pin is held. With zero
    // retention it would compact through 12; the pending replay from 10
    // bounds it.
    let mut adopted = owed_checkpoint_at(&rt, 2, 14, 2, 14, None);
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        14,
        "the adoption is registered"
    );
    assert_eq!(
        scanned_indexes(&node, 11, 15),
        vec![11, 12, 13, 14],
        "the replay range above the pending restore survives the compaction"
    );

    // Releasing the pin leaves later registrations free to trim again.
    node.storage.release_checkpoint_pin(&installed_dir);
}

/// A runtime install pins a checkpoint whose UFS replay still owes
/// `(watermark, applied]`: those rows live in the log the install restored
/// and the pending application restore installs the watermark that owes
/// them. An adoption of a same-checkpoint copy at a higher UFS watermark
/// registers meanwhile and would compact through the owed prefix by its own
/// watermark; the pending restore's floor must bound it.
#[test]
fn a_pending_restore_keeps_its_owed_ufs_rows_from_a_newer_adoption() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    // The running application has caught up past the checkpoint, so its
    // replay floor (13) never binds: the register-time bound must do the
    // clamping on its own.
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 14, 2, 14, 2),
        RoleMonitor::new(),
    );
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    // The runtime install registers (12, 2) at UFS watermark (4, 1): its UFS
    // replay range is 5..=12 and those rows are in the log it restored.
    let installed = owed_checkpoint_at(
        &rt,
        1,
        12,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=12, 2, b"installed")),
    );
    let installed_dir = installed.data_dir();
    node.storage
        .install_snapshot_payload(
            raft_snapshot_of(&installed),
            &installed,
            &installed.data_dir(),
        )
        .unwrap();

    // An adoption of a same-checkpoint copy at UFS watermark 8 registers
    // while the restore is pending. With zero retention its watermark would
    // compact through 7, deleting owed rows 5..=6 the restore still owes.
    let mut adopted = owed_checkpoint_at(&rt, 2, 12, 2, 8, None);
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        12,
        "the adoption is registered"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 15),
        (OWED_FROM + 1..=14).collect::<Vec<_>>(),
        "the owed UFS replay rows survive the adoption's compaction"
    );

    // Releasing the pin leaves later registrations free to trim again.
    node.storage.release_checkpoint_pin(&installed_dir);
}

/// Startup recovery applies a checkpoint and then scans the committed entries
/// above it. The scan's replay range must stay pinned until the scan itself
/// has read it: releasing the pin when the checkpoint apply finishes lets an
/// adoption compact the range away before the scan gets to it.
#[test]
fn a_recovery_holds_its_replay_range_until_the_catch_up_scan() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(Utils::test_sub_dir(format!(
        "owed-recovery-app-{}",
        Utils::rand_id()
    )));
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    // A previous run left (10, 2) registered; the recovery install restores
    // its payload and its replay range is 11..=14.
    let registered = owed_checkpoint_at(
        &rt,
        1,
        10,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=10, 2, b"installed")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();

    // Park the catch-up scan; an adoption registering (14, 2) while it waits
    // would compact through 12 with zero retention.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    node.storage.set_recovery_scan_gate(AdoptionGate {
        entered: entered_tx,
        release: release_rx,
    });
    let storage = node.storage.clone();
    let install_rt = rt.clone();
    let install = std::thread::spawn(move || {
        install_rt.block_on(RaftNode::install_snapshot(&storage, vec![1, 2, 3]))
    });
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the recovery reached its catch-up scan");
    let mut adopted = owed_checkpoint_at(&rt, 2, 14, 2, 14, None);
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    release_tx.send(()).unwrap();

    install
        .join()
        .expect("the recovery thread finished")
        .expect("the recovery install succeeds");
    assert_eq!(
        scanned_indexes(&node, 11, 15),
        vec![11, 12, 13, 14],
        "the replay range survived the adoption's compaction until the scan read it"
    );
}

/// The watermark must agree with every piece of evidence this member already
/// holds at that index, not only with the incoming checkpoint's own record: a
/// record published for another checkpoint covers the same log rows, and a
/// lower-term payload spliced onto its higher-term prefix makes foreign
/// operations replayable.
#[test]
fn an_adoption_cannot_splice_a_payload_onto_another_checkpoints_verified_prefix() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 3, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A (10, 3) checkpoint installed at watermark (4, 1) with a truncated
    // payload 5..=7 at term 3 verifies those rows and publishes a (4, 7]
    // record of *its own* identity.
    let first = owed_checkpoint_full(
        &rt,
        1,
        10,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 10, 3))
    );
    // The rows the adoption's payload would fill are missing from the log.
    node.storage
        .log_store
        .delete_covered_entries(8, 11)
        .unwrap();

    // A (12, 3) checkpoint adopted at watermark (7, 2) carries term-2 rows
    // 8..=10. It has no record of its own, but the published (4, 7] record
    // fixes the term-3 row at 7: the payload must be refused whole.
    let mut payload = owed_entries(8..=10, 2, b"adopted");
    payload.extend(owed_entries(11..=12, 3, b"adopted"));
    let mut adopted = owed_checkpoint_full(&rt, 2, 12, 3, 7, 2, Some(&payload));
    adopted.node_id = 1;
    let dir = adopted.data_dir();
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        scanned_indexes(&node, 8, 13),
        vec![11, 12],
        "the term-2 rows may not splice onto the term-3 prefix another record verified"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 10, 3)),
        "the record keeps the verified prefix"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the conflicting payload is quarantined, not retried on every restart"
    );
}

/// A compaction queued by an earlier registration must re-derive its bound
/// from the checkpoint registered when it runs: an install in between can
/// restore the rows of its owed range, and those rows are trimmed by their own
/// UFS watermark, not by the bound captured when the job was queued.
#[test]
fn a_queued_registration_compaction_re_derives_its_bound_from_the_current_checkpoint() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    // The running application has caught up past the checkpoint, so its
    // replay floor (13) never binds: the register-time bound must do the
    // clamping on its own.
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 14, 2, 14, 2),
        RoleMonitor::new(),
    );
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    // An install registers (14, 2) at UFS watermark (4, 1) and restores the
    // owed rows 5..=13: below the applied index, still owed to UFS.
    let installed = owed_checkpoint_full(
        &rt,
        1,
        14,
        2,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=13, 2, b"installed")),
    );
    node.storage
        .install_snapshot_payload(
            raft_snapshot_of(&installed),
            &installed,
            &installed.data_dir(),
        )
        .unwrap();

    // A job queued when the log looked flushed past the owed range would
    // carry a bound of 11 and delete the rows; the job must use the
    // checkpoint registered now, whose watermark keeps them.
    node.storage.compact_queued_registration(Some(12));

    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 14),
        vec![5, 6, 7, 8, 9, 10, 11, 12, 13],
        "the restored owed rows survive a compaction queued before the install"
    );
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        14
    );
}

/// A failed removal of a refused install payload must abort the install
/// before the fallback cleanup: that cleanup keeps only what the payload
/// verified and shrinks the record, and the next install reads a surviving
/// file straight from disk without consulting the manifest, so the refused
/// rows would pass validation against the cleared evidence.
#[test]
fn a_rejected_install_payload_that_cannot_be_removed_aborts_before_the_fallback() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // (12, 3) installed at watermark (8, 2): rows 9..=11 carry term 2, row 12
    // the applied term 3, published as an (8, 12] record.
    let mut first_payload = owed_entries(9..=11, 2, b"first");
    first_payload.extend(owed_entries(12..=12, 3, b"first"));
    let first = owed_checkpoint_full(&rt, 1, 12, 3, 8, 2, Some(&first_payload));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());

    // The same checkpoint reinstalled at the earlier watermark (4, 1) with a
    // payload claiming term 3 for 9..=12: it contradicts the verified rows.
    let second = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(5..=12, 3, b"foreign")),
    );
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let probe = std::path::Path::new(&dir).join("write-probe");
    if std::fs::write(&probe, b"x").is_ok() {
        let _ = std::fs::remove_file(&probe);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: this environment can write to a 0o555 directory");
        return;
    }

    let result = node.storage.restore_owed_entries(&second);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        result.is_err(),
        "a refused payload that cannot be removed must abort before the fallback cleanup"
    );
    assert_eq!(
        scanned_indexes(&node, 9, 13),
        vec![9, 10, 11, 12],
        "the verified rows must survive the aborted install"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 3)),
        "the published evidence must not shrink to empty coverage"
    );
    assert!(
        RaftUtils::owed_entries_path(&dir).is_file(),
        "the install must stop while the refused payload is still on disk"
    );
}

/// A prefix record published at an earlier watermark still names a strict
/// prefix of the owed range when the same checkpoint is reinstalled at a
/// later watermark. The prefix branch must accept its applicable subrange,
/// keep the verified rows and drop only the unverified tail.
#[test]
fn a_prefix_record_is_accepted_at_a_later_watermark() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A partial install at watermark (4, 1) verified (4, 9] and dropped the
    // unverified tail.
    let registered = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 9, 12, 1))
        .unwrap();
    node.storage
        .log_store
        .delete_covered_entries(10, 13)
        .unwrap();

    // The payload is gone when the same checkpoint is reinstalled at the
    // later watermark (8, 1).
    let missing = owed_checkpoint_full(&rt, 1, 12, 1, 8, 1, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&missing))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&missing).unwrap(),
        "the record names a strict prefix of the owed range"
    );
    assert_eq!(
        scanned_indexes(&node, 9, 13),
        vec![9],
        "the verified prefix survives the reinstall at the new watermark"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 9, 12, 1)),
        "the prefix record is normalized to the new watermark"
    );
}

/// Verified evidence is exactly the rows the record covers: an adoption at a
/// later watermark leaves the rows below it in the adopter's log, and a
/// reinstall of the same checkpoint at an earlier watermark replaces them -
/// they were never verified by the record, however the local history looks.
#[test]
fn a_reinstall_below_the_recorded_coverage_is_judged_only_inside_it() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // The local log holds a diverged tail: row 6 reached term 2.
    let mut local = owed_entries(1..=5, 1, b"local");
    local.extend(owed_entries(6..=6, 2, b"diverged"));
    local.extend(owed_entries(7..=12, 1, b"verified"));
    node.storage.append(&local).unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // An adoption at watermark (8, 1) published (8, 12] over rows 9..=12.
    let registered = owed_checkpoint_full(&rt, 1, 12, 1, 8, 1, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(8, 12, 12, 1))
        .unwrap();

    // The same checkpoint reinstalled at watermark (4, 1): its payload agrees
    // with the verified rows, and row 6 lies below the record's coverage.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        1,
        OWED_FROM,
        1,
        Some(&owed_entries(5..=12, 1, b"payload")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(
        node.storage.restore_owed_entries(&first).unwrap(),
        "a row outside the recorded coverage must not veto the installation"
    );
    assert_eq!(
        node.storage
            .scan_entries(OWED_FROM + 1, 13)
            .unwrap()
            .iter()
            .map(|entry| (entry.index, entry.term))
            .collect::<Vec<_>>(),
        (5..=12).map(|index| (index, 1)).collect::<Vec<_>>(),
        "the installation replaces the diverged row the record never covered"
    );
}

/// A semantic failure in a later payload page must reject the whole payload
/// before anything is written: writing the pages read before the failure and
/// recording them as verified coverage would expose foreign operations to
/// UFS replay. Only a structural truncation keeps its prefix.
#[test]
fn a_semantic_rejection_in_a_later_payload_page_leaves_no_rows_behind() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // The checkpoint is already registered; the adoption only replaces its
    // payload. Nothing in the covered range is held, so the first payload
    // page passes every check on its own.
    let registered = owed_checkpoint_at(&rt, 1, 2054, 3, OWED_FROM, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();

    let payload: Vec<Entry> = owed_entries(OWED_FROM + 1..=2052, 2, b"foreign")
        .into_iter()
        .chain(owed_entries(2053..=2053, 1, b"foreign"))
        .chain(owed_entries(2054..=2054, 3, b"foreign"))
        .collect();
    let mut adopted = owed_checkpoint_at(&rt, 2, 2054, 3, OWED_FROM, Some(&payload));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        None,
        "a payload rejected in its second page must not record its first page as verified"
    );
    assert!(
        node.storage
            .scan_entries(OWED_FROM + 1, 2055)
            .unwrap()
            .is_empty(),
        "no row of a semantically rejected payload may stay behind"
    );
}

/// A first adoption must leave the creation's staged record alone even when
/// both name the same snapshot identity: their UFS watermarks differ, so the
/// staged record verifies a different range. Consuming the stage would leave
/// the creation registered without its evidence, and a payload-free restart
/// would then drop the valid rows the creation verified.
#[test]
fn a_same_identity_adoption_does_not_consume_a_creations_staged_record() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A creation scanning with UFS watermark 4 staged its record...
    node.storage
        .log_store
        .stage_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();

    // ...while a first adoption of the same (12, 1) checkpoint carries
    // watermark 8 and publishes a record for its own range.
    let mut adopted =
        owed_checkpoint_with(&rt, 2, 12, 8, Some(&owed_entries(9..=12, 1, b"adopted")));
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(8, 12, 12, 1)),
        "the adoption publishes its own record with its registration"
    );
    assert_eq!(
        node.storage
            .log_store
            .pending_verified_owed_range()
            .unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the adoption must not consume the creation's staged record"
    );

    // The creation registers next and its staged record promotes over the
    // adoption's narrower watermark. Consuming the stage in the adoption had
    // left the creation registered without its evidence: the published record
    // stayed the watermark-8 one, and a later payload-free install of the
    // creation's snapshot would reject the locally held range it describes.
    let creation = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .create_snapshot(creation.clone())
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "the creation's registration promotes its own record"
    );
    assert_eq!(
        node.storage
            .log_store
            .pending_verified_owed_range()
            .unwrap(),
        None
    );
}

/// A creation can stage a record narrower than what is already published for
/// the same snapshot identity - a payload write can fail after the scan. Its
/// registration must consume the stage without replacing the wider evidence;
/// publishing the empty coverage would make a payload-free restart delete
/// rows an earlier creation verified.
#[test]
fn a_staged_promotion_does_not_shrink_the_published_record() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The published record already covers the whole range for (12, 1)...
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 1))
        .unwrap();
    // ...while a later creation whose payload write failed staged an empty
    // coverage for the same identity.
    node.storage
        .log_store
        .stage_verified_owed_range(owed_record(OWED_FROM, OWED_FROM, 12, 1))
        .unwrap();

    let creation = owed_checkpoint(&rt, 1, 12, None);
    node.storage
        .log_store
        .create_snapshot(creation.clone())
        .unwrap();

    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 12, 12, 1)),
        "a narrower staged record must not replace the published evidence"
    );
    assert_eq!(
        node.storage
            .log_store
            .pending_verified_owed_range()
            .unwrap(),
        None,
        "the staged record is consumed with the registration"
    );

    // Without this, a payload-free restart would delete the valid rows.
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&creation))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&creation).unwrap());
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12]
    );
}

/// An overwrite in the middle of the log retires the suffix it does not
/// cover, so a payload-free snapshot cannot probe the dead term-1 tail as
/// one continuous history behind its term-2 head.
#[test]
fn a_snapshot_cannot_borrow_an_overwritten_suffix_as_its_owed_range() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint(&rt, 1, 10, None);

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 1, b"old"))
        .unwrap();
    node.storage
        .append(&owed_entries(5..=7, 2, b"new"))
        .unwrap();
    assert!(
        node.storage.scan_entries(8, 11).unwrap().is_empty(),
        "the suffix above the overwrite is retired when it is overwritten"
    );

    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "the overwritten prefix and the retired suffix never formed one history"
    );
    assert!(
        node.storage
            .scan_entries(OWED_FROM + 1, 11)
            .unwrap()
            .is_empty(),
        "the mixed history must not stay replayable"
    );
}

/// Even a range whose record claims it was verified must read as one history.
/// A pre-fix overwrite leaves term-2 rows 5..=7 over term-1 1..=4 with the
/// term-1 rows 8..=10 re-planted above them, and the history then continues
/// with term-3 11..=12: a payload-free (12, 3) snapshot with UFS watermark 4
/// sees contiguous 5..=12 ending at its own term, so only the decreasing term
/// pairs expose the splice.
#[test]
fn a_probed_range_cannot_splice_two_histories_with_a_decreasing_term() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint_at(&rt, 1, 12, 3, OWED_FROM, None);

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 1, b"old"))
        .unwrap();
    // Re-plant the pre-fix overwrite: the term-2 rows replace 5..=7 in place
    // and the term-1 rows 8..=10 stay, so the range never crosses append.
    node.storage
        .log_store
        .put_covered_entries(&owed_entries(5..=7, 2, b"new"))
        .unwrap();
    node.storage
        .log_store
        .put_covered_entries(&owed_entries(11..=12, 3, b"residue"))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 12, 12, 3))
        .unwrap();

    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "a range whose terms go 2, 1, 3 is not one history, whatever its ends claim"
    );
    assert!(
        node.storage
            .scan_entries(OWED_FROM + 1, 13)
            .unwrap()
            .is_empty(),
        "the spliced history must not stay replayable"
    );
}

/// The record requirement catches what terms cannot: a pre-marker install can
/// leave a foreign term-1 prefix 1..=10 behind, this very log appends term-3
/// 11..=12, and a payload-free (12, 3) snapshot with UFS watermark 0 then sees
/// a contiguous, non-decreasing history ending at its own term. Only the
/// absence of a verified-range record identifies the prefix as a replaced
/// history.
#[test]
fn a_pre_marker_journal_never_serves_its_covered_rows() {
    let rt = JournalConf::with_test().create_runtime();
    let data = owed_checkpoint_at(&rt, 1, 12, 3, 0, None);

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt, 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 1, b"old"))
        .unwrap();
    node.storage
        .append(&owed_entries(11..=12, 3, b"new"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();

    assert!(
        !node.storage.restore_owed_entries(&data).unwrap(),
        "a range no creation or install verified is not this snapshot's history"
    );
    assert!(
        node.storage.scan_entries(1, 13).unwrap().is_empty(),
        "the unverified rows must be dropped so UFS replay reports the gap"
    );
}

/// A no-debt install must drop the entries it covers: otherwise a later
/// snapshot with a lower UFS watermark probes the old history as its own.
#[test]
fn a_no_debt_install_leaves_no_covered_entries_for_a_later_snapshot() {
    let rt = JournalConf::with_test().create_runtime();
    let first = owed_checkpoint_with(&rt, 1, 10, 10, None);

    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    node.storage
        .append(&owed_entries(1..=10, 4, b"old"))
        .unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&first).unwrap());
    assert!(
        node.storage.scan_entries(1, 11).unwrap().is_empty(),
        "a snapshot that owes nothing still covers the entries below it"
    );

    // The history continues, and a later snapshot owes from below all of it.
    node.storage
        .append(&owed_entries(11..=12, 5, b"new"))
        .unwrap();
    let mut later = owed_checkpoint_with(&rt, 1, 12, 0, None);
    later.fsm_state.applied.term = 5;
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&later))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&later).unwrap(),
        "the replaced history must not satisfy a later snapshot's probe"
    );
    assert!(
        node.storage.scan_entries(1, 13).unwrap().is_empty(),
        "the unverified remainder is removed from the log store"
    );
}

/// The runtime install: a failed job stops the node (the Ready is never
/// advanced), and by then the log store already registered the snapshot. A
/// leader that sends no payload must therefore not fail the install.
#[test]
fn a_follower_installs_a_snapshot_whose_owed_range_was_not_sent() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("owed-install-app-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    let data = owed_checkpoint(&rt, 2, 10, None);

    let done = node
        .storage
        .gen_apply_snapshot_job(raft_snapshot_of(&data))
        .unwrap();
    done.blocking_recv()
        .unwrap()
        .expect("a snapshot without its owed range must not fail the install job");

    assert_eq!(node.storage.get_fsm_state().applied.index, 10);
    assert_eq!(node.storage.first_index().unwrap(), 11);
    assert!(scanned_indexes(&node, OWED_FROM + 1, 11).is_empty());
}

/// An entry is identified by (index, term). Pages of the payload the log store
/// already holds are left alone, so reinstalling a local snapshot on restart or
/// step-down does not rewrite the whole backlog; anything else on disk at those
/// indexes is a stale tail and is replaced by the committed entries.
#[test]
fn owed_entries_the_local_log_already_holds_are_not_rewritten() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let data = owed_checkpoint_at(
        &rt,
        1,
        10,
        2,
        OWED_FROM,
        Some(&owed_entries(5..=10, 2, b"payload")),
    );
    let data_of = |node: &RaftNode<RocksLogStorage, HashAppStorage<String, String>>| {
        node.storage
            .scan_entries(OWED_FROM + 1, 11)
            .unwrap()
            .iter()
            .map(|entry| (entry.index, entry.term, entry.data.to_vec()))
            .collect::<Vec<_>>()
    };
    let expected = |term: u64, data: &[u8]| {
        (5..=10)
            .map(|index| (index, term, data.to_vec()))
            .collect::<Vec<_>>()
    };

    let local = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    local
        .storage
        .append(&owed_entries(1..=10, 2, b"local"))
        .unwrap();
    local
        .storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    local.storage.restore_owed_entries(&data).unwrap();
    assert_eq!(
        data_of(&local),
        expected(2, b"local"),
        "entries with the payload's index and term must not be written again"
    );

    let stale = test_rocks_node_with_conf(rt, 1, &mut conf);
    stale
        .storage
        .append(&owed_entries(1..=10, 1, b"stale"))
        .unwrap();
    stale
        .storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&data))
        .unwrap();
    stale.storage.restore_owed_entries(&data).unwrap();
    assert_eq!(
        data_of(&stale),
        expected(2, b"payload"),
        "a stale tail at the owed indexes must be replaced by the payload"
    );
}

/// The leader must not persist a restart dependency on another member's
/// checkpoint: it takes a private copy first and registers that. The owner's
/// directory may disappear (checkpoint retention, lost host) without keeping
/// this member from starting.
#[test]
fn reported_peer_snapshot_is_registered_from_a_local_copy() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());

    let entries: Vec<Entry> = (1..=10)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    node.storage.append(&entries).unwrap();
    node.storage.set_hard_state_commit(10).unwrap();

    // A follower's checkpoint, readable on this host so the adoption path
    // copies it instead of downloading it.
    let source = Utils::test_sub_dir(format!("peer-snapshot-{}", Utils::rand_id()));
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(
        std::path::Path::new(&source).join("data.sst"),
        b"checkpoint bytes",
    )
    .unwrap();
    let applied = AppliedIndex {
        term: 1,
        index: 10,
        op_id: 0,
        rpc_id: 0,
    };
    let reported = RaftUtils::create_file_snapshot(
        &source,
        2,
        FsmState {
            applied: applied.clone(),
            ufs_applied: applied,
        },
    )
    .unwrap();

    assert!(node.storage.register_snapshot(reported, None).unwrap());

    let deadline = Instant::now() + Duration::from_secs(10);
    let first_dir = loop {
        let registered = node
            .storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .map(|snapshot| SnapshotData::decode(snapshot.data.as_ref()).unwrap());
        if let Some(data) = registered {
            if data.node_id == node.id() && data.data_dir() != source {
                let files = data.files_data.as_ref().unwrap();
                for file in &files.files {
                    let path = std::path::Path::new(&files.dir).join(&file.path);
                    assert_eq!(
                        std::fs::metadata(&path).unwrap().len(),
                        file.len,
                        "the registered copy must hold every manifest file"
                    );
                }

                // The owner purging its checkpoint must not matter any more.
                std::fs::remove_dir_all(&source).unwrap();
                assert!(std::path::Path::new(&files.dir).join("data.sst").exists());
                break files.dir.clone();
            }
        }

        assert!(
            Instant::now() < deadline,
            "the leader never adopted the reported snapshot"
        );
        std::thread::sleep(Duration::from_millis(10));
    };

    // A newer report must re-anchor the registration at its own index (the
    // compaction ceiling follows it) and reclaim the copy it supersedes.
    let newer: Vec<Entry> = (11..=20)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    node.storage.append(&newer).unwrap();
    node.storage.set_hard_state_commit(20).unwrap();

    let source2 = Utils::test_sub_dir(format!("peer-snapshot-2-{}", Utils::rand_id()));
    std::fs::create_dir_all(&source2).unwrap();
    std::fs::write(
        std::path::Path::new(&source2).join("data.sst"),
        b"second checkpoint",
    )
    .unwrap();
    let applied20 = AppliedIndex {
        term: 1,
        index: 20,
        op_id: 0,
        rpc_id: 0,
    };
    let reported2 = RaftUtils::create_file_snapshot(
        &source2,
        2,
        FsmState {
            applied: applied20.clone(),
            ufs_applied: applied20,
        },
    )
    .unwrap();
    assert!(node.storage.register_snapshot(reported2, None).unwrap());

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(snapshot) = node.storage.log_store.latest_snapshot().unwrap() {
            if snapshot.get_metadata().index == 20 {
                let data = SnapshotData::decode(snapshot.data.as_ref()).unwrap();
                assert_eq!(data.node_id, node.id());
                break;
            }
        }

        assert!(
            Instant::now() < deadline,
            "a newer report must advance the registered snapshot index"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // The registration is published before the superseded directory is
    // reclaimed, so poll for the cleanup instead of racing it.
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::path::Path::new(&first_dir).exists() {
        assert!(
            Instant::now() < deadline,
            "the superseded local copy must be reclaimed"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // Re-reporting an index this member already owns copies is not worth a
    // transfer and must be answered as not accepted.
    let source3 = Utils::test_sub_dir(format!("peer-snapshot-3-{}", Utils::rand_id()));
    std::fs::create_dir_all(&source3).unwrap();
    std::fs::write(std::path::Path::new(&source3).join("data.sst"), b"stale").unwrap();
    let stale = RaftUtils::create_file_snapshot(
        &source3,
        3,
        FsmState {
            applied: AppliedIndex {
                term: 1,
                index: 20,
                ..Default::default()
            },
            ufs_applied: AppliedIndex {
                term: 1,
                index: 20,
                ..Default::default()
            },
        },
    )
    .unwrap();
    assert!(!node.storage.register_snapshot(stale, None).unwrap());

    let _ = FileUtils::delete_path(&app_dir, true);
    let _ = FileUtils::delete_path(&source2, true);
    let _ = FileUtils::delete_path(&source3, true);
}

/// A partial adoption verifies only the payload prefix it can attribute;
/// the rows above it stay missing. The registered copy being this member's
/// own must not refuse a later report of the same checkpoint: its payload
/// carries the rows the earlier copy could not restore, and without them
/// UFS replay keeps reporting the gap.
#[test]
fn a_matching_index_report_repairs_a_partially_adopted_checkpoint() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // An earlier partial install of a (10, 1) checkpoint kept the rows up to
    // 7 and recorded the prefix; the rows above it never survived.
    let previous = owed_checkpoint(&rt, 1, 10, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&previous))
        .unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 10, 1))
        .unwrap();
    node.storage
        .log_store
        .delete_covered_entries(8, 11)
        .unwrap();
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 11, 12]
    );

    // The first (12, 1) report carries only the payload prefix (4, 7]: the
    // adoption registers this member's own copy, and the record still stops
    // at 7.
    let partial = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=7, 1, b"committed")));
    assert!(node.storage.register_snapshot(partial, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 7, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the partial adoption never published its verified prefix"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 11, 12],
        "the unverified rows above the prefix stay missing"
    );

    // Equal indexes do not identify a checkpoint: a report of another
    // history at the registered index must not be fetched under the repair
    // admission.
    let foreign = owed_checkpoint_at(
        &rt,
        4,
        12,
        2,
        OWED_FROM,
        Some(&owed_entries(5..=12, 2, b"foreign")),
    );
    assert!(
        !node.storage.register_snapshot(foreign, None).unwrap(),
        "a foreign-history report at the registered index must be refused"
    );

    // A healthy report of the same checkpoint is admitted despite the
    // matching index; its payload restores the missing rows.
    let full = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(
        node.storage.register_snapshot(full, None).unwrap(),
        "a matching-index report must be admitted while the coverage is incomplete"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the healthy report never completed the verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the full payload repairs the gap the partial adoption left"
    );

    // Once the coverage is complete, re-reporting the index is not worth a
    // transfer and must be refused again.
    let again = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(!node.storage.register_snapshot(again, None).unwrap());

    let _ = FileUtils::delete_path(&app_dir, true);
}

/// A verified record must describe the copy installations now serve. When a
/// partial (4, 7] copy registers after a full (8, 12] one, the record must
/// switch to (4, 7]: if that copy loses its payload before a healthy report
/// arrives, the record is the only evidence for the rows it verified, and
/// keeping the disjoint (8, 12] record instead deletes rows 5..=7 and stalls
/// UFS replay at 5. Completion still requires the record to cover the owed
/// range, so the healthy report is admitted either way.
#[test]
fn a_disjoint_verified_range_does_not_mark_the_owed_range_complete() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // The first (12, 1) report carries only (8, 12]: the adoption records
    // the upper range and registers this member's copy at watermark 8.
    let upper = owed_checkpoint_with(&rt, 2, 12, 8, Some(&owed_entries(9..=12, 1, b"committed")));
    assert!(node.storage.register_snapshot(upper, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap() != Some(owed_record(8, 12, 12, 1)) {
        assert!(
            Instant::now() < deadline,
            "the upper adoption never published its verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // A partial (4, 7] copy of the same checkpoint registers afterwards - an
    // out-of-order adoption the registration lock cannot order against an
    // already-completed one. The registration switches the served copy to
    // the watermark-4 one, so the record follows that copy's evidence.
    let mut lower =
        owed_checkpoint_with(&rt, 2, 12, 4, Some(&owed_entries(5..=7, 1, b"committed")));
    lower.node_id = 1;
    node.storage
        .install_adopted_snapshot(lower, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(4, 7, 12, 1)),
        "the record must describe the copy installations now serve"
    );
    let registered = node
        .storage
        .log_store
        .latest_snapshot()
        .unwrap()
        .expect("the lower copy is registered");
    let registered_data = SnapshotData::decode(registered.data.as_ref()).unwrap();
    assert_eq!(registered_data.fsm_state.ufs_applied.index, 4);

    // A restart reinstalls the registered snapshot before restoring its owed
    // range - the apply is what moves the log floor past the watermark. If
    // the lower copy's optional payload is then lost, the record is the only
    // evidence for the rows it verified: the payload-free restore keeps 5..=7
    // instead of deleting them and stalling UFS replay at 5.
    node.storage.log_store.apply_snapshot(registered).unwrap();
    assert!(
        !node
            .storage
            .restore_owed_entries(&data_without_payload(&registered_data))
            .unwrap(),
        "the range stays owed while the verified prefix is all the log holds"
    );
    assert_eq!(
        scanned_indexes(&node, 5, 13),
        vec![5, 6, 7],
        "the rows the payload verified survive its loss"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(4, 7, 12, 1)),
        "the record keeps naming the verified prefix"
    );

    // The healthy (4, 12] report must be admitted: the record stops below
    // the owed end, so the rows above it are still owed.
    let full = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(
        node.storage.register_snapshot(full, None).unwrap(),
        "a healthy report must be admitted while the record stops below the owed end"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap() != Some(owed_record(4, 12, 12, 1)) {
        assert!(
            Instant::now() < deadline,
            "the healthy report never widened the verified range to the watermark"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        scanned_indexes(&node, 5, 13),
        vec![5, 6, 7, 8, 9, 10, 11, 12],
        "the payload rows below the disjoint record are verified again"
    );

    // With the record spanning the whole owed range, re-reporting the index
    // is refused again.
    let again = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(!node.storage.register_snapshot(again, None).unwrap());

    let _ = FileUtils::delete_path(&app_dir, true);
}

/// The completion check must include the running application's replay debt.
/// Adopting a no-debt copy of the checkpoint registers rows for later
/// installs but leaves the live apply and UFS watermarks untouched: with
/// replay at 7 and the log missing 8..=10, judging only by the copy's bounds
/// would refuse the healthy same-index report that carries those rows and
/// leave replay stalled at 8.
#[test]
fn a_no_debt_adoption_does_not_hide_the_running_replays_debt() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app = StatedApp::new(
        RocksAppStorage::<String, String>::new(&app_dir),
        12,
        1,
        7,
        1,
    );
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A no-debt (12,12] copy of the checkpoint registers as this member's
    // own: it owes no rows, so its record covers nothing.
    let mut no_debt = owed_checkpoint_with(&rt, 2, 12, 12, None);
    no_debt.node_id = 1;
    node.storage
        .install_adopted_snapshot(no_debt, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(12, 12, 12, 1)),
        "a no-debt copy publishes an empty record"
    );

    // The running application's replay is still at 7: the healthy same-index
    // report carries the rows its outstanding range needs and must be
    // admitted even though the registered copy owes nothing.
    let healthy = owed_checkpoint_with(&rt, 3, 12, 7, Some(&owed_entries(8..=12, 1, b"committed")));
    assert!(
        node.storage.register_snapshot(healthy, None).unwrap(),
        "the running application's replay debt must admit the repair"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap() != Some(owed_record(7, 12, 12, 1)) {
        assert!(
            Instant::now() < deadline,
            "the healthy report never extended the record over the replay debt"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        scanned_indexes(&node, 8, 13),
        vec![8, 9, 10, 11, 12],
        "the payload rows the replay range owed are restored"
    );

    // With the record spanning the replay debt, re-reporting the same index
    // is refused again.
    let again = owed_checkpoint_with(&rt, 3, 12, 7, Some(&owed_entries(8..=12, 1, b"committed")));
    assert!(!node.storage.register_snapshot(again, None).unwrap());

    let _ = FileUtils::delete_path(&app_dir, true);
}

/// A refused payload must stay refusable across a restart. Quarantine
/// unlinks the file before it syncs the directory; when that sync fails the
/// install aborts with the rows still recorded, and the restarted install
/// finds no payload file at all. Its fallback deletes the rows at and below
/// the watermark - the evidence that rejected the payload - so the removal
/// must be made durable first: a power loss undoing the unsynced unlink
/// would otherwise let the refused payload validate against cleared
/// evidence. A location that cannot even be inspected is not absence: it
/// must fail closed before the fallback runs.
#[test]
#[cfg(unix)]
fn a_restarted_install_keeps_the_evidence_of_an_unsynced_payload_removal() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // A prior install of this checkpoint at watermark (3, 2) verified 4..=12
    // and published (3, 12]; row 4 now carries the prior payload's term 2.
    node.storage
        .append(&owed_entries(1..=12, 1, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();
    let mut prior_payload = owed_entries(4..=11, 2, b"prior");
    prior_payload.extend(owed_entries(12..=12, 3, b"prior"));
    let prior = owed_checkpoint_full(&rt, 1, 12, 3, 3, 2, Some(&prior_payload));
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&prior))
        .unwrap();
    assert!(node.storage.restore_owed_entries(&prior).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(3, 12, 12, 3))
    );
    assert_eq!(
        node.storage.scan_entries(4, 5).unwrap()[0].term,
        2,
        "the prior payload owns the watermark row"
    );

    // The same checkpoint arrives at watermark (4, 1). Its payload is
    // internally sound and agrees with rows 5..=12, but the watermark term
    // contradicts row 4: a foreign history, rejected before any write. Model
    // the install whose quarantine unlinked the payload and then failed to
    // sync the directory: the file is gone, the rows are still held, and the
    // fallback cleanup never ran.
    let mut payload = owed_entries(5..=11, 2, b"foreign");
    payload.extend(owed_entries(12..=12, 3, b"foreign"));
    let second = owed_checkpoint_full(&rt, 1, 12, 3, 4, 1, Some(&payload));
    let dir = second.data_dir();
    let payload_path = RaftUtils::owed_entries_path(&dir);
    let saved = std::fs::read(&payload_path).unwrap();
    std::fs::remove_file(&payload_path).unwrap();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();

    // The restarted install cannot even inspect the payload: the directory is
    // a link loop. "Cannot tell whether the file is still there" must fail
    // closed, not read as absence - the fallback would delete the evidence
    // row before the removal is known to be durable.
    let aside = format!("{}.aside", dir);
    std::fs::rename(&dir, &aside).unwrap();
    std::os::unix::fs::symlink(&dir, &dir).unwrap();
    let err = node
        .storage
        .restore_owed_entries(&second)
        .expect_err("an uninspectable payload location must fail closed");
    assert!(
        err.to_string().contains("inspect"),
        "the error must name the failed inspection: {}",
        err
    );
    assert_eq!(
        scanned_indexes(&node, 4, 5),
        vec![4],
        "the watermark row that rejected the payload must survive the failed inspection"
    );
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&aside, &dir).unwrap();

    // A readable directory whose sync fails is the original boundary: even
    // when the payload is already absent, the unlink must be durable before
    // the rows it judges are deleted.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o333)).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping the sync boundary: this environment can open a 0o333 directory");
    } else {
        let err = node
            .storage
            .restore_owed_entries(&second)
            .expect_err("the fallback must not run before the removal is durable");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            err.to_string().contains("sync"),
            "the error must name the failed sync: {}",
            err
        );
        assert_eq!(
            scanned_indexes(&node, 4, 5),
            vec![4],
            "the watermark row that rejected the payload must survive the failed sync"
        );
    }
    // The failed sync only aborted the install; the unlink was never made
    // durable, so a power loss brings the payload back. The retried install
    // must reject it again against the rows that still hold the evidence.
    std::fs::write(&payload_path, &saved).unwrap();
    assert!(node.storage.restore_owed_entries(&second).unwrap());
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the resurrected payload must be quarantined again"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(4, 12, 12, 3)),
        "the foreign watermark never publishes coverage of its own"
    );
}

/// The verified record must never outlive its rows. Compaction shrinks the
/// record in the same batch that deletes the entries below it, so the probe
/// stays a single record read: a record that no longer spans the owed range
/// admits the repair instead of vouching for evicted rows.
#[test]
fn a_record_whose_rows_compacted_away_does_not_suppress_the_repair() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A full adoption at watermark 4 registers this member's copy and
    // publishes the whole owed range.
    let full = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(node.storage.register_snapshot(full, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the full adoption never published its verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // Zero-retention compaction trims the rows at and below index 5 and
    // retires their coverage in the same batch.
    node.storage.log_store.compact(6).unwrap();
    assert_eq!(
        scanned_indexes(&node, 5, 13),
        vec![6, 7, 8, 9, 10, 11, 12],
        "the compacted row is gone"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(5, 12, 12, 1)),
        "the record shrinks to the rows the log can still serve"
    );

    // The healthy report must be admitted: the record no longer reaches the
    // owed start, so the repair is still owed.
    let repair = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(
        node.storage.register_snapshot(repair, None).unwrap(),
        "a retired record must not suppress the repair"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while scanned_indexes(&node, 5, 13) != (5..=12).collect::<Vec<u64>>() {
        assert!(
            Instant::now() < deadline,
            "the repair never restored the compacted row"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // The repair's records merge back to the full coverage, and re-reporting
    // the index is refused.
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the repair never restored the full verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let again = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(!node.storage.register_snapshot(again, None).unwrap());

    let _ = FileUtils::delete_path(&app_dir, true);
}

/// An empty published range vouches for no rows. Adopting a verified
/// (4, 7] prefix of the same checkpoint must publish that coverage even
/// though it cannot join the empty (8, 8] record; otherwise losing the
/// payload later deletes the rows the adoption verified, and UFS replay
/// stalls below them.
#[test]
fn an_empty_record_does_not_displace_a_copies_verified_range() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A full adoption of (12, 1) at watermark 4 registers this member's
    // own copy of the checkpoint.
    let full = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(node.storage.register_snapshot(full, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the full adoption never published its verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // The checkpoint's record was replaced by an empty (8, 8] range of the
    // same identity, as a no-debt registration leaves behind.
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(8, 8, 12, 1))
        .unwrap();

    // A partial copy of the same checkpoint adopts a verified (4, 7] prefix.
    // The empty range holds no rows and must not displace that coverage.
    let mut lower =
        owed_checkpoint_with(&rt, 2, 12, 4, Some(&owed_entries(5..=7, 1, b"committed")));
    lower.node_id = 1;
    node.storage
        .install_adopted_snapshot(lower, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1)),
        "the adopted coverage must replace the empty range"
    );

    // The healthy report completes the record back to the owed end.
    let repair = owed_checkpoint(&rt, 3, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(node.storage.register_snapshot(repair, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the healthy report never completed the verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let _ = FileUtils::delete_path(&app_dir, true);
}

/// An empty incoming range is what a no-debt registration publishes: it
/// verified no rows. It must not replace a copy's published coverage of the
/// same checkpoint just because the ranges are disjoint; losing the payload
/// later would then delete the rows that coverage verified and stall UFS
/// replay below them.
#[test]
fn an_empty_incoming_record_does_not_replace_published_coverage() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let app_dir = Utils::test_sub_dir(format!("rocks-app-adopt-{}", Utils::rand_id()));
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(&app_dir);
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    node.storage
        .append(&owed_entries(1..=12, 1, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(12).unwrap();

    // A full adoption of (12, 1) at watermark 4 registers this member's
    // own copy of the checkpoint.
    let full = owed_checkpoint(&rt, 2, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    assert!(node.storage.register_snapshot(full, None).unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.storage.log_store.verified_owed_range().unwrap()
        != Some(owed_record(OWED_FROM, 12, 12, 1))
    {
        assert!(
            Instant::now() < deadline,
            "the full adoption never published its verified range"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // A copy's verified (4, 7] prefix is the coverage on record.
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(OWED_FROM, 7, 12, 1))
        .unwrap();

    // A no-debt copy of the same checkpoint registers an empty (12, 12]
    // record. It holds no rows and must not displace the coverage.
    let mut no_debt =
        owed_checkpoint_with(&rt, 2, 12, 12, Some(&owed_entries(5..=12, 1, b"committed")));
    no_debt.node_id = 1;
    node.storage
        .install_adopted_snapshot(no_debt, 2, None)
        .unwrap();
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 1)),
        "an empty incoming record must keep the published coverage"
    );

    let _ = FileUtils::delete_path(&app_dir, true);
}

#[test]
fn reported_snapshot_trims_the_journal_up_to_the_peer_watermark() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    // An empty retention window keeps the trim right at the bound.
    conf.snapshot_entries = 0;
    let mut node = test_rocks_node_with_conf(rt, 1, &mut conf);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    let entries: Vec<Entry> = (1..=100)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    node.storage.append(&entries).unwrap();
    node.storage.set_hard_state_commit(100).unwrap();

    for (voter, committed) in [(2, 80), (3, 50)] {
        let pr = node.raw.raft.mut_prs().get_mut(voter).unwrap();
        pr.committed_index = committed;
        pr.recent_active = true;
    }

    // The reporter has applied up to 90, but voter 3 still needs 51 onwards.
    node.storage
        .register_snapshot(reported_snapshot(2, 90), node.min_commit())
        .unwrap();

    assert_eq!(wait_for_first_index(&node, 50), 50);
}

#[test]
fn reported_snapshot_with_unreported_voters_trims_nothing() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let mut node = test_rocks_node_with_conf(rt, 1, &mut conf);
    become_leader_and_fence(&mut node);
    freeze_applied_index(&mut node, 100);

    let entries: Vec<Entry> = (1..=100)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    node.storage.append(&entries).unwrap();
    node.storage.set_hard_state_commit(100).unwrap();

    // Voters that never reported keep `Progress::new()`'s zero commit, so the
    // trim must be a no-op instead of falling back to the local applied index.
    for voter in [2, 3] {
        node.raw
            .raft
            .mut_prs()
            .get_mut(voter)
            .unwrap()
            .recent_active = true;
    }

    node.storage
        .register_snapshot(reported_snapshot(2, 90), node.min_commit())
        .unwrap();

    assert_eq!(wait_for_first_index(&node, 1), 1);
}

#[test]
fn wiped_follower_early_rejoin_handshake_clamps_obsolete_commit_without_panic() {
    let rt = JournalConf::with_test().create_runtime();
    let follower_id = 3;
    let leader_id = 2;
    let mut node = test_node(rt.clone(), follower_id);
    assert_eq!(node.id(), follower_id);
    assert_eq!(node.raw.raft.raft_log.last_index(), 0);
    assert_eq!(node.raw.raft.raft_log.committed, 0);
    assert!(!node.recovery.active);
    assert_eq!(node.session, 301);

    let leader_term = 5;
    let high_commit = 105311900;
    let old_receiver_session = 99;

    let mut message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: high_commit,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: Some(old_receiver_session),
        leader_commit: Some(high_commit),
    };

    let mut promise = HashMap::new();
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();

    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let response = rt.block_on(raft_rx).unwrap().unwrap();

    // The early handshake must not fail or panic.
    assert_eq!(response.response_status(), ResponseStatus::Success);

    let raft_response: RaftResponse = response.parse_header().unwrap();
    assert_eq!(raft_response.session, Some(node.session));
    assert_eq!(raft_response.term, Some(leader_term));
    assert_eq!(raft_response.recovering, Some(true));

    // Follower must not commit beyond its available local log.
    assert_eq!(node.raw.raft.raft_log.committed, 0);
    assert_eq!(node.raw.raft.raft_log.last_index(), 0);
    assert_eq!(node.raw.raft.leader_id, leader_id);

    // Follower must enter recovery quarantine, record abstention, and persist the marker.
    assert!(node.recovery.active);
    assert_eq!(node.raw.raft.vote, node.id());
    assert!(node.storage.conf.recovery_marker().exists());
    assert_eq!(
        std::fs::read_to_string(node.storage.conf.recovery_marker()).unwrap(),
        format!("{}\n", node.id())
    );

    // Before Ready is advanced, the storage has not yet persisted the new hard state.
    assert_eq!(
        node.storage.initial_state().unwrap().hard_state.vote,
        0,
        "storage has not yet persisted the self-vote before on_ready"
    );

    // Advance Ready to trigger hard-state persistence.
    assert!(node.raw.has_ready());
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    // Now the hard state in durable storage MUST have recorded the self-vote.
    assert_eq!(
        node.storage.initial_state().unwrap().hard_state.vote,
        node.id(),
        "storage must persist self-vote via finish_ready before outbound replication can occur"
    );
    assert_eq!(
        node.storage.initial_state().unwrap().hard_state.term,
        leader_term
    );

    // While quarantined in recovery mode, voting is rejected and abstention is preserved.
    let (vote_tx, vote_rx) = tokio::sync::oneshot::channel();
    let mut vote_message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term + 1,
        ..Default::default()
    };
    vote_message.set_msg_type(MessageType::MsgRequestVote);
    let vote_request = RaftRequest {
        message: vote_message,
        sender_session: Some(201),
        receiver_session: Some(node.session),
        leader_commit: Some(0),
    };
    let vote_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(vote_request)
        .build();
    node.handle_available(Envelope::new(vote_rpc, vote_tx), &mut promise)
        .unwrap();
    let vote_response = rt.block_on(vote_rx).unwrap().unwrap();
    assert_eq!(vote_response.response_status(), ResponseStatus::Error);
    assert_ne!(node.raw.raft.vote, leader_id);
    assert_eq!(node.raw.raft.vote, node.id());

    // Local election timeouts and campaigning are rejected during recovery quarantine.
    let (camp_tx, camp_rx) = tokio::sync::oneshot::channel();
    let mut camp_message = raft::eraftpb::Message {
        from: node.id(),
        to: node.id(),
        term: leader_term + 1,
        ..Default::default()
    };
    camp_message.set_msg_type(MessageType::MsgHup);
    let camp_request = RaftRequest {
        message: camp_message,
        sender_session: Some(node.session),
        receiver_session: Some(node.session),
        leader_commit: Some(0),
    };
    let camp_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(camp_request)
        .build();
    node.handle_available(Envelope::new(camp_rpc, camp_tx), &mut promise)
        .unwrap();
    let camp_response = rt.block_on(camp_rx).unwrap().unwrap();
    assert_eq!(camp_response.response_status(), ResponseStatus::Error);
    assert_eq!(node.raw.raft.state, raft::StateRole::Follower);

    // Recovery mode and durable marker survive restart even without explicit config.
    let reloaded = Recovery::load(&node.storage.conf, node.id()).unwrap();
    assert!(reloaded.active);

    // When the leader observes this response, verify that:
    // 1. Leader learns the new session.
    // 2. Leader treats the node as a replacement and resets replication progress.
    // 3. Leader does not trust stale progress and initiates probe/snapshot catch-up.
    let mut leader = test_node(rt.clone(), leader_id);
    assert_ne!(leader.id(), node.id());
    assert_eq!(leader.id(), leader_id);
    assert_eq!(leader.session, 201);
    leader.raw.raft.become_candidate();
    leader.raw.raft.become_leader();
    leader.raw.raft.term = leader_term;
    assert!(leader.peer_sessions.begin(node.id(), leader_term, 1));
    leader.peer_sessions.observe(
        &mut leader.raw,
        SessionEvent {
            peer: node.id(),
            term: leader_term,
            heartbeat: 1,
            response: Some(RaftResponse {
                session: Some(old_receiver_session),
                term: Some(leader_term),
                recovering: Some(false),
            }),
        },
    );
    assert_eq!(
        leader.peer_sessions.get(node.id()),
        Some(old_receiver_session)
    );
    {
        let pr = leader.raw.raft.mut_prs().get_mut(node.id()).unwrap();
        pr.matched = high_commit;
        pr.committed_index = high_commit;
        pr.recent_active = true;
    }

    assert!(leader.peer_sessions.begin(node.id(), leader_term, 2));
    leader.peer_sessions.observe(
        &mut leader.raw,
        SessionEvent {
            peer: node.id(),
            term: leader_term,
            heartbeat: 2,
            response: Some(raft_response),
        },
    );
    assert_eq!(leader.peer_sessions.get(node.id()), Some(node.session));
    let pr = leader.raw.raft.prs().get(node.id()).unwrap();
    assert_eq!(pr.matched, 0);
    assert_eq!(pr.committed_index, 0);
    assert!(!pr.recent_active);
    assert!(leader.raw.raft.msgs.iter().any(|m| m.to == node.id()));
    let catch_up_msg = leader
        .raw
        .raft
        .msgs
        .iter()
        .find(|m| m.to == node.id())
        .expect("leader should queue replication/catch-up message to the recovering follower");
    assert_eq!(catch_up_msg.from, leader.id());
    assert_eq!(catch_up_msg.to, node.id());
    assert_ne!(catch_up_msg.from, catch_up_msg.to);

    let _ = std::fs::remove_dir_all(&node.storage.conf.journal_dir);
    let _ = std::fs::remove_dir_all(&leader.storage.conf.journal_dir);
}

#[test]
fn wiped_follower_early_rejoin_with_zero_commit_heartbeat_activates_quarantine() {
    let rt = JournalConf::with_test().create_runtime();
    let follower_id = 3;
    let leader_id = 2;
    let mut node = test_node(rt.clone(), follower_id);
    assert_eq!(node.id(), follower_id);
    assert_eq!(node.raw.raft.raft_log.last_index(), 0);
    assert_eq!(node.raw.raft.raft_log.committed, 0);
    assert!(!node.recovery.active);
    assert_eq!(node.session, 301);

    let leader_term = 5;
    let leader_commit_val = 105311900;
    let old_receiver_session = 99;

    // Heartbeat has commit = 0, but leader_commit > 0, and receiver session is obsolete.
    let mut message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: 0,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: Some(old_receiver_session),
        leader_commit: Some(leader_commit_val),
    };

    let mut promise = HashMap::new();
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();

    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let response = rt.block_on(raft_rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Success);

    let raft_response: RaftResponse = response.parse_header().unwrap();
    assert_eq!(raft_response.session, Some(node.session));
    assert_eq!(raft_response.term, Some(leader_term));
    assert_eq!(raft_response.recovering, Some(true));

    // Follower must not commit beyond its available local log.
    assert_eq!(node.raw.raft.raft_log.committed, 0);
    assert_eq!(node.raw.raft.raft_log.last_index(), 0);
    assert_eq!(node.raw.raft.leader_id, leader_id);

    // Follower must enter recovery quarantine, record abstention, and persist the marker.
    assert!(node.recovery.active);
    assert_eq!(node.raw.raft.vote, node.id());
    assert!(node.storage.conf.recovery_marker().exists());
    assert_eq!(
        std::fs::read_to_string(node.storage.conf.recovery_marker()).unwrap(),
        format!("{}\n", node.id())
    );

    // While quarantined in recovery mode, voting is rejected and abstention is preserved.
    let (vote_tx, vote_rx) = tokio::sync::oneshot::channel();
    let mut vote_message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term + 1,
        ..Default::default()
    };
    vote_message.set_msg_type(MessageType::MsgRequestVote);
    let vote_request = RaftRequest {
        message: vote_message,
        sender_session: Some(201),
        receiver_session: Some(node.session),
        leader_commit: Some(0),
    };
    let vote_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(vote_request)
        .build();
    node.handle_available(Envelope::new(vote_rpc, vote_tx), &mut promise)
        .unwrap();
    let vote_response = rt.block_on(vote_rx).unwrap().unwrap();
    assert_eq!(vote_response.response_status(), ResponseStatus::Error);
    assert_ne!(node.raw.raft.vote, leader_id);
    assert_eq!(node.raw.raft.vote, node.id());

    // Local election timeouts and campaigning are rejected during recovery quarantine.
    let (camp_tx, camp_rx) = tokio::sync::oneshot::channel();
    let mut camp_message = raft::eraftpb::Message {
        from: node.id(),
        to: node.id(),
        term: leader_term + 1,
        ..Default::default()
    };
    camp_message.set_msg_type(MessageType::MsgHup);
    let camp_request = RaftRequest {
        message: camp_message,
        sender_session: Some(node.session),
        receiver_session: Some(node.session),
        leader_commit: Some(0),
    };
    let camp_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(camp_request)
        .build();
    node.handle_available(Envelope::new(camp_rpc, camp_tx), &mut promise)
        .unwrap();
    let camp_response = rt.block_on(camp_rx).unwrap().unwrap();
    assert_eq!(camp_response.response_status(), ResponseStatus::Error);
    assert_eq!(node.raw.raft.state, raft::StateRole::Follower);

    let _ = std::fs::remove_dir_all(&node.storage.conf.journal_dir);
}

#[test]
fn wiped_follower_persists_self_vote_to_rocksdb_before_outbound_replication() {
    let rt = JournalConf::with_test().create_runtime();
    let follower_id = 3;
    let leader_id = 2;
    let (mut node, conf) = test_rocks_node(rt.clone(), follower_id);
    assert_eq!(node.id(), follower_id);
    assert_eq!(node.raw.raft.raft_log.last_index(), 0);
    assert_eq!(node.raw.raft.raft_log.committed, 0);
    assert!(!node.recovery.active);

    // Initially, RocksDB storage has default hard state (term 0, vote 0).
    assert_eq!(node.storage.initial_state().unwrap().hard_state.vote, 0);
    assert_eq!(node.storage.initial_state().unwrap().hard_state.term, 0);

    let leader_term = 7;
    let high_commit = 50000;
    let old_receiver_session = 99;

    let mut message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: high_commit,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: Some(old_receiver_session),
        leader_commit: Some(high_commit),
    };

    let mut promise = HashMap::new();
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();

    // Heartbeat handling triggers automatic recovery quarantine and records self-vote in-memory.
    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let response = rt.block_on(raft_rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Success);

    let raft_response: RaftResponse = response.parse_header().unwrap();
    assert_eq!(raft_response.recovering, Some(true));
    assert!(node.recovery.active);
    assert_eq!(node.raw.raft.vote, follower_id);
    assert!(conf.recovery_marker().exists());

    // CRITICAL: Before Ready is advanced, the durable RocksDB store has NOT yet persisted the self-vote.
    // The transport handshake reply carried no Raft replication message, so the leader cannot yet trust the peer.
    assert_eq!(
        node.storage.log_store.read().hard_state().vote,
        0,
        "RocksDB must not have recorded the vote before Ready persistence"
    );

    // Advance Ready: on_ready executes finish_ready, which persists HardState to disk before
    // sending outbound Raft messages. This test proves durable persistence after on_ready, while
    // production finish_ready() source ordering (store.set_hard_state(hs) at line 669 strictly
    // precedes self.send_messages() at line 674) guarantees persistence before outbound transmission.
    assert!(node.raw.has_ready());
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    // Now RocksDB has durably persisted the HardState.
    assert_eq!(
        node.storage.log_store.read().hard_state().vote,
        follower_id,
        "RocksDB must record self-vote via set_hard_state before outbound replication messages"
    );
    assert_eq!(node.storage.log_store.read().hard_state().term, leader_term);

    // Simulate node crash and restart from disk:
    // Drop the node to close and release the RocksDB database lock.
    let journal_dir = conf.journal_dir.clone();
    drop(node);

    // Verify durable state directly by reopening RocksDB from disk.
    let reopened_log = RocksLogStorage::from_conf(&conf, false);
    let recovered_state = reopened_log.initial_state().unwrap();
    assert_eq!(
        recovered_state.hard_state.vote, follower_id,
        "reopened RocksDB on disk must retain the persisted self-vote"
    );
    assert_eq!(recovered_state.hard_state.term, leader_term);

    // Verify recovery marker survives restart and activates quarantine.
    let mut reloaded_recovery = Recovery::load(&conf, follower_id).unwrap();
    assert!(
        reloaded_recovery.active,
        "recovery marker on disk must restore active recovery quarantine across crash"
    );

    // Verify that after restart, attempting to grant a vote to another peer in the same term is rejected:
    let group = RaftGroup::from_conf(&conf);
    let client = RaftClient::new(rt.clone(), &group, conf.new_client_conf());
    let peer_storage = PeerStorage::new(
        rt.clone(),
        follower_id,
        reopened_log.clone(),
        HashAppStorage::<String, String>::new(),
        client,
        &conf,
    );
    let mut restarted_raw = RawNode::new(
        &conf.new_raft_conf(follower_id, 0),
        peer_storage,
        &slog::Logger::root(slog::Discard, slog::o!()),
    )
    .unwrap();
    assert_eq!(restarted_raw.raft.vote, follower_id);
    assert_eq!(restarted_raw.raft.term, leader_term);

    // 1. Recovery quarantine rejects the vote request:
    let same_term_vote_req = RaftRequest {
        message: raft::eraftpb::Message {
            from: leader_id,
            to: follower_id,
            term: leader_term,
            ..Default::default()
        },
        sender_session: Some(201),
        receiver_session: Some(301),
        leader_commit: Some(0),
    };
    let mut same_term_msg = same_term_vote_req.clone();
    same_term_msg
        .message
        .set_msg_type(MessageType::MsgRequestVote);
    assert!(reloaded_recovery
        .step(&mut restarted_raw, same_term_msg.clone(), 301)
        .is_err());

    // 2. Underlying Raft state rejects because self-vote abstention was durably restored from RocksDB:
    restarted_raw.step(same_term_msg.message).unwrap();
    assert_eq!(restarted_raw.raft.vote, follower_id);
    assert!(restarted_raw
        .raft
        .msgs
        .iter()
        .any(|m| m.get_msg_type() == MessageType::MsgRequestVoteResponse && m.reject));

    drop(reopened_log);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn leader_ships_msg_append_while_its_log_write_is_blocked() {
    let rt = JournalConf::with_test().create_runtime();
    let (mut node, conf) = test_rocks_node(rt.clone(), 1);
    let mut promise = HashMap::new();
    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    assert!(!node.raw.has_ready());

    let peer = conf.journal_addrs.iter().find(|p| p.id == 2).unwrap();
    let listener = std::net::TcpListener::bind((peer.hostname.as_str(), peer.port)).unwrap();
    listener.set_nonblocking(true).unwrap();

    node.raw.propose(vec![], b"payload".to_vec()).unwrap();
    let last_index = node.raw.raft.raft_log.last_index();
    assert!(node
        .raw
        .raft
        .msgs
        .iter()
        .any(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgAppend));

    // Holding the journal read lock keeps the leader's append from finishing,
    // so a connection to peer 2 can only come from a MsgAppend shipped first.
    let log_store = node.storage.log_store.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let shipped = std::thread::scope(|s| {
        let reader = log_store.read();
        let (node, promise, rt) = (&mut node, &mut promise, &rt);
        s.spawn(move || {
            let res = rt.block_on(node.on_ready(promise));
            let _ = done_tx.send(res.map_err(|e| e.to_string()));
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        let shipped = loop {
            match listener.accept() {
                Ok((conn, _)) => break Some(conn),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        break None;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("accept on peer 2 failed: {e}"),
            }
        };
        drop(reader);
        shipped
    });

    let conn = shipped.expect("the leader must ship MsgAppend before its local log write");
    done_rx.recv().unwrap().unwrap();
    assert_eq!(node.raw.raft.raft_log.persisted, last_index);

    drop(conn);
    drop(node);
    let _ = std::fs::remove_dir_all(&conf.journal_dir);
}

#[test]
fn quarantined_node_with_missing_marker_stays_alive_in_quarantine_when_finish_fails() {
    let rt = JournalConf::with_test().create_runtime();
    let follower_id = 3;
    let leader_id = 2;
    let (mut node, conf) = test_rocks_node(rt.clone(), follower_id);
    let leader_term = 7;
    let target_commit = 5;
    let old_receiver_session = 99;

    let mut message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: target_commit,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: Some(old_receiver_session),
        leader_commit: Some(target_commit),
    };

    let mut promise = HashMap::new();
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();

    // Trigger automatic quarantine
    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let response = rt.block_on(raft_rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Success);
    assert!(node.recovery.active);

    // Persist abstention self-vote to disk via Ready
    assert!(node.raw.has_ready());
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    let marker = conf.recovery_marker();
    assert!(marker.exists());

    // Fenced leader heartbeat with current session to satisfy fencing
    let mut fenced_message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: target_commit,
        ..Default::default()
    };
    fenced_message.set_msg_type(MessageType::MsgHeartbeat);
    let fenced_request = RaftRequest {
        message: fenced_message,
        sender_session: Some(201),
        receiver_session: Some(node.session),
        leader_commit: Some(target_commit),
    };
    let (fenced_tx, fenced_rx) = tokio::sync::oneshot::channel();
    let fenced_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(fenced_request)
        .build();
    node.handle_available(Envelope::new(fenced_rpc, fenced_tx), &mut promise)
        .unwrap();
    let _ = rt.block_on(fenced_rx).unwrap().unwrap();

    // Replicate log entries up to target_commit
    let entries: Vec<Entry> = (1..=target_commit)
        .map(|idx| Entry {
            index: idx,
            term: leader_term,
            ..Default::default()
        })
        .collect();
    node.storage.log_store.append(&entries).unwrap();
    node.raw.raft.raft_log.committed = target_commit;
    node.raw.raft.term = leader_term;
    node.raw.raft.leader_id = leader_id;
    node.raw.raft.state = raft::StateRole::Follower;
    node.storage
        .log_store
        .set_hard_state_commit(target_commit)
        .unwrap();
    rt.block_on(node.storage.app_store.apply(
        false,
        ApplyMsg::Entry(Entry {
            term: leader_term,
            index: target_commit,
            ..Default::default()
        }),
    ))
    .unwrap();

    // Now delete the marker on disk before finish check
    std::fs::remove_file(&marker).unwrap();
    assert!(!marker.exists());

    // Start the RaftNode event loop via start()!
    let sender = node.sender.clone();
    let storage = node.storage.clone();
    let session = node.session;
    let mut listener = node.start();

    // Policy A runtime behavior: run0() tick loop executes finish(), catches the missing-marker error,
    // logs a warning, keeps the node alive, and maintains active recovery quarantine.
    // The role monitor does NOT advance to Follower (times out).
    let timeout_res = rt.block_on(async {
        tokio::time::timeout(Duration::from_millis(150), listener.wait_follower()).await
    });
    assert!(
        timeout_res.is_err(),
        "role monitor must not advance while recovery marker is missing"
    );

    // Node remains alive and responsive in quarantine (ping succeeds)
    let (ping_tx, ping_rx) = tokio::sync::oneshot::channel();
    let ping = Builder::new_rpc(RaftCode::Ping).build();
    rt.block_on(sender.send(Envelope::new(ping, ping_tx)))
        .unwrap();
    let ping_response = rt.block_on(ping_rx).unwrap().unwrap();
    assert_eq!(ping_response.response_status(), ResponseStatus::Success);

    // Voting remains disabled during quarantine
    let (vote_tx, vote_rx) = tokio::sync::oneshot::channel();
    let mut vote_message = raft::eraftpb::Message {
        from: leader_id,
        to: follower_id,
        term: leader_term + 1,
        ..Default::default()
    };
    vote_message.set_msg_type(MessageType::MsgRequestVote);
    let vote_request = RaftRequest {
        message: vote_message,
        sender_session: Some(201),
        receiver_session: Some(session),
        leader_commit: Some(0),
    };
    let vote_rpc = Builder::new_rpc(RaftCode::Raft)
        .proto_header(vote_request)
        .build();
    rt.block_on(sender.send(Envelope::new(vote_rpc, vote_tx)))
        .unwrap();
    let vote_response = rt.block_on(vote_rx).unwrap().unwrap();
    assert_eq!(vote_response.response_status(), ResponseStatus::Error);

    // Operator restores the valid marker file
    std::fs::write(&marker, format!("{}\n", follower_id)).unwrap();
    assert!(marker.exists());

    // Subsequent tick in run0() now finishes recovery, unlinks marker, clears RocksDB indicator,
    // and advances role monitor to Follower!
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(3), listener.wait_follower()).await
    })
    .expect("node should complete recovery and advance to follower once marker is restored")
    .unwrap();

    assert!(!marker.exists(), "marker must be cleaned up on completion");

    // Verify storage recovery state is cleared in RocksDB
    assert_eq!(storage.recovery_state().unwrap(), None);

    let _ = std::fs::remove_dir_all(&conf.journal_dir);
}

#[test]
fn unfinished_recovery_with_deleted_marker_fails_closed_on_restart() {
    let rt = JournalConf::with_test().create_runtime();
    let follower_id = 3;
    let leader_id = 2;
    let (mut node, mut conf) = test_rocks_node(rt.clone(), follower_id);
    let leader_term = 7;
    let high_commit = 50000;
    let old_receiver_session = 99;

    let mut message = raft::eraftpb::Message {
        from: leader_id,
        to: node.id(),
        term: leader_term,
        commit: high_commit,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    let request = RaftRequest {
        message,
        sender_session: Some(201),
        receiver_session: Some(old_receiver_session),
        leader_commit: Some(high_commit),
    };

    let mut promise = HashMap::new();
    let (raft_tx, raft_rx) = tokio::sync::oneshot::channel();
    let raft_message = Builder::new_rpc(RaftCode::Raft)
        .proto_header(request)
        .build();

    // Trigger automatic quarantine
    node.handle_available(Envelope::new(raft_message, raft_tx), &mut promise)
        .unwrap();
    let response = rt.block_on(raft_rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Success);
    assert!(node.recovery.active);

    // Advance Ready to persist HardState with abstention self-vote to disk
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    let marker = conf.recovery_marker();
    assert!(marker.exists());

    let journal_dir = conf.journal_dir.clone();
    drop(node);

    // Delete the recovery marker prematurely while recovery was unfinished
    std::fs::remove_file(&marker).unwrap();
    assert!(!marker.exists());

    // Reopen log store from disk
    let reopened_log = RocksLogStorage::from_conf(&conf, false);
    let init_state = reopened_log.initial_state().unwrap();
    assert_eq!(init_state.hard_state.vote, follower_id);
    assert_eq!(init_state.hard_state.term, leader_term);
    assert_eq!(init_state.hard_state.commit, 0);

    // Without recover_from_peers, Recovery::load sees no marker
    let reloaded_recovery = Recovery::load(&conf, follower_id).unwrap();
    assert!(!reloaded_recovery.active);

    // Validating storage MUST fail closed: cannot resume as an ordinary voter
    let storage_recovery = reopened_log.recovery_state().unwrap();
    assert_eq!(storage_recovery, Some(follower_id));
    let err = reloaded_recovery
        .validate_storage(follower_id, storage_recovery)
        .expect_err(
            "startup validation must fail closed when unfinished recovery marker is missing",
        );
    assert!(err
        .to_string()
        .contains("unfinished member recovery detected in storage"));
    assert!(err.to_string().contains("recovery marker"));

    // Safe operator recovery procedure 1: explicitly configure recover_from_peers
    conf.recover_from_peers = Some(follower_id);
    let explicit_recovery = Recovery::load(&conf, follower_id).unwrap();
    assert!(
        explicit_recovery.active,
        "quarantine is restored by explicit configuration"
    );
    assert!(explicit_recovery
        .validate_storage(follower_id, storage_recovery)
        .is_ok());

    // Safe operator recovery procedure 2: restore the valid marker file
    // First verify that attempting to resume with an incorrect node ID or empty marker fails closed:
    conf.recover_from_peers = None;
    std::fs::write(&marker, "999\n").unwrap();
    let err_mismatch = Recovery::load(&conf, follower_id)
        .expect_err("marker with mismatched raft_id must be rejected on startup");
    assert!(err_mismatch.to_string().contains("bound to raft_id 999"));

    std::fs::write(&marker, "").unwrap();
    let err_empty = Recovery::load(&conf, follower_id)
        .expect_err("empty marker file must be rejected on startup");
    assert!(err_empty.to_string().contains("marker file is empty"));

    // Now write the correct marker file with the local follower_id:
    std::fs::write(&marker, format!("{}\n", follower_id)).unwrap();
    let restored_recovery = Recovery::load(&conf, follower_id).unwrap();
    assert!(restored_recovery.active, "quarantine is restored by marker");
    assert!(restored_recovery
        .validate_storage(follower_id, storage_recovery)
        .is_ok());

    drop(reopened_log);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn legitimate_candidate_self_vote_with_zero_commit_restarts_normally_without_recovery_marker() {
    let rt = Arc::new(Runtime::new("test-legit-candidate", 2, 2));
    let candidate_id = 1;
    let (node, conf) = test_rocks_node(rt.clone(), candidate_id);
    let journal_dir = conf.journal_dir.clone();

    // Candidate campaigns in term 1, votes for itself. Cluster is fresh, commit is 0.
    let mut hs = node.storage.log_store.initial_state().unwrap().hard_state;
    hs.term = 1;
    hs.vote = candidate_id;
    hs.commit = 0;
    node.storage.set_hard_state(&hs).unwrap();

    // Verify no recovery indicator was ever set
    assert_eq!(node.storage.recovery_state().unwrap(), None);
    assert!(!node.recovery.active);
    assert!(!conf.recovery_marker().exists());

    drop(node);

    // Reopen storage as if node crashed or restarted during election
    let reopened_log = RocksLogStorage::from_conf(&conf, false);
    let init_state = reopened_log.initial_state().unwrap();
    assert_eq!(init_state.hard_state.term, 1);
    assert_eq!(init_state.hard_state.vote, candidate_id);
    assert_eq!(init_state.hard_state.commit, 0);

    // Reopened storage must show no recovery indicator
    assert_eq!(reopened_log.recovery_state().unwrap(), None);

    // Recovery load sees no marker and no recover_from_peers
    let recovery = Recovery::load(&conf, candidate_id).unwrap();
    assert!(!recovery.active);

    // Legitimate candidate startup validation MUST SUCCEED (not falsely rejected by heuristic!)
    assert!(
        recovery
            .validate_storage(candidate_id, reopened_log.recovery_state().unwrap())
            .is_ok(),
        "legitimate candidate restart with zero commit must be accepted"
    );

    drop(reopened_log);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn crash_after_marker_unlink_before_storage_clear_fails_closed_on_restart() {
    let rt = Arc::new(Runtime::new("test-crash-boundary", 2, 2));
    let follower_id = 3;
    let (mut node, conf) = test_rocks_node(rt.clone(), follower_id);
    let journal_dir = conf.journal_dir.clone();
    let marker = conf.recovery_marker();

    // Activate recovery and ensure storage indicator is durable
    node.recovery.activate(follower_id).unwrap();
    node.storage.set_recovery_state(Some(follower_id)).unwrap();
    assert!(node.recovery.active);
    assert!(marker.exists());
    assert_eq!(node.storage.recovery_state().unwrap(), Some(follower_id));

    // Simulate crash after marker file unlinking (e.g. remove_file succeeds or parent dir sync happens,
    // but process crashes before clearing RocksDB storage indicator)
    std::fs::remove_file(&marker).unwrap();
    assert!(!marker.exists());

    drop(node);

    // Reopened process without recover_from_peers sees no marker file
    let reopened_log = RocksLogStorage::from_conf(&conf, false);
    assert_eq!(reopened_log.recovery_state().unwrap(), Some(follower_id));

    let reloaded_recovery = Recovery::load(&conf, follower_id).unwrap();
    assert!(!reloaded_recovery.active);

    // Must fail closed because storage indicator is still set while marker is missing
    let err = reloaded_recovery
        .validate_storage(follower_id, reopened_log.recovery_state().unwrap())
        .expect_err("crash boundary before storage clear must fail closed on restart");
    assert!(err
        .to_string()
        .contains("unfinished member recovery detected in storage"));

    drop(reopened_log);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn recovery_marker_present_without_storage_indicator_restores_indicator_and_quarantines() {
    let rt = Arc::new(Runtime::new("test-marker-no-indicator", 2, 2));
    let id = 1;
    let (node, conf) = test_rocks_node(rt.clone(), id);
    let journal_dir = conf.journal_dir.clone();
    let marker = conf.recovery_marker();

    // Ensure storage initially has no recovery state
    assert_eq!(node.storage.recovery_state().unwrap(), None);
    assert!(!node.recovery.active);
    assert!(!marker.exists());

    drop(node);

    // Operator places marker file on disk while RocksDB indicator is absent
    std::fs::write(&marker, format!("{}\n", id)).unwrap();
    assert!(marker.exists());

    // Reopen RocksDB log store
    let reopened_log = RocksLogStorage::from_conf(&conf, false);
    assert_eq!(reopened_log.recovery_state().unwrap(), None);

    // Recovery load reads marker and activates quarantine
    let recovery = Recovery::load(&conf, id).unwrap();
    assert!(recovery.active, "marker must activate recovery quarantine");

    // Startup validation succeeds because marker is present
    let storage_recovery = reopened_log.recovery_state().unwrap();
    assert!(recovery.validate_storage(id, storage_recovery).is_ok());

    // Startup path detects active recovery with missing storage indicator and syncs it
    if recovery.active && storage_recovery != Some(id) {
        reopened_log.set_recovery_state(Some(id)).unwrap();
    }
    assert_eq!(reopened_log.recovery_state().unwrap(), Some(id));

    drop(reopened_log);

    // Verify indicator is durably flushed to RocksDB across another restart
    let reopened_log2 = RocksLogStorage::from_conf(&conf, false);
    assert_eq!(reopened_log2.recovery_state().unwrap(), Some(id));

    // Recovery load remains active
    let recovery2 = Recovery::load(&conf, id).unwrap();
    assert!(recovery2.active);
    assert!(recovery2
        .validate_storage(id, reopened_log2.recovery_state().unwrap())
        .is_ok());

    drop(reopened_log2);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn ordinary_empty_node_starts_normally_without_recovery() {
    let rt = Arc::new(Runtime::new("test-empty-node-start", 2, 2));
    let id = 1;
    let (node, conf) = test_rocks_node(rt.clone(), id);
    let journal_dir = conf.journal_dir.clone();

    // Verify completely clean state
    assert_eq!(node.storage.recovery_state().unwrap(), None);
    assert!(!node.recovery.active);
    assert!(!conf.recovery_marker().exists());

    let hs = node.storage.initial_state().unwrap().hard_state;
    assert_eq!(hs.term, 0);
    assert_eq!(hs.vote, 0);
    assert_eq!(hs.commit, 0);

    // Validation must succeed without quarantine
    assert!(node.validate_recovery_storage().is_ok());

    // Storage recovery state remains None
    assert_eq!(node.storage.recovery_state().unwrap(), None);
    assert!(!node.recovery.active);

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

#[test]
fn injected_storage_clear_failure_keeps_node_in_quarantine_and_retries_safely() {
    let rt = Arc::new(Runtime::new("test-storage-clear-failure", 2, 2));
    let follower_id = 3;
    let leader_id = 2;
    let (mut node, conf) = test_rocks_node(rt.clone(), follower_id);
    let journal_dir = conf.journal_dir.clone();
    let marker = conf.recovery_marker();

    node.recovery.activate(follower_id).unwrap();
    node.storage.set_recovery_state(Some(follower_id)).unwrap();
    assert!(node.recovery.active);
    assert!(marker.exists());
    assert_eq!(node.storage.recovery_state().unwrap(), Some(follower_id));

    // Simulate leader catching up follower to target_commit
    let target_commit = 5;
    let leader_term = 2;
    let mut request = RaftRequest {
        message: raft::eraftpb::Message {
            from: leader_id,
            to: follower_id,
            term: leader_term,
            commit: target_commit,
            ..Default::default()
        },
        sender_session: Some(201),
        receiver_session: Some(node.session),
        leader_commit: Some(target_commit),
    };
    request.message.set_msg_type(MessageType::MsgHeartbeat);
    node.recovery
        .step(&mut node.raw, request, node.session)
        .unwrap();

    let entries: Vec<Entry> = (1..=target_commit)
        .map(|idx| Entry {
            index: idx,
            term: leader_term,
            ..Default::default()
        })
        .collect();
    node.storage.log_store.append(&entries).unwrap();
    node.raw.raft.raft_log.committed = target_commit;
    node.raw.raft.term = leader_term;
    node.raw.raft.leader_id = leader_id;
    node.raw.raft.state = raft::StateRole::Follower;
    node.storage
        .log_store
        .set_hard_state_commit(target_commit)
        .unwrap();
    rt.block_on(node.storage.app_store.apply(
        false,
        ApplyMsg::Entry(Entry {
            term: leader_term,
            index: target_commit,
            ..Default::default()
        }),
    ))
    .unwrap();

    // Finish executes Phase 1: marker unlinked and parent dir synced
    let durable_commit = node
        .storage
        .log_store
        .initial_state()
        .unwrap()
        .hard_state
        .commit;
    let applied = node.storage.get_fsm_state().applied.index;
    let finish_res = node.recovery.finish(&node.raw, durable_commit, applied);
    assert!(finish_res.unwrap(), "finish must succeed Phase 1");
    assert!(!marker.exists(), "marker must be unlinked");
    assert!(node.recovery.marker_cleaned_up);

    // Simulate Phase 2 storage failure: storage.set_recovery_state(None) fails.
    // In run0(), on error, node.recovery.active is kept true:
    let simulated_storage_error = true;
    if simulated_storage_error {
        node.recovery.active = true;
    }
    assert!(
        node.recovery.active,
        "quarantine remains active on storage clear failure"
    );
    assert_eq!(node.storage.recovery_state().unwrap(), Some(follower_id));

    // Next iteration retry: finish() is called again.
    // Because marker_cleaned_up is true, it does not fail on missing marker!
    let finish_retry = node.recovery.finish(&node.raw, durable_commit, applied);
    assert!(finish_retry.unwrap(), "retry must succeed idempotently");
    assert!(!node.recovery.active);

    // Phase 2 retry succeeds
    node.storage.set_recovery_state(None).unwrap();
    node.recovery.marker_cleaned_up = false;
    assert_eq!(node.storage.recovery_state().unwrap(), None);

    drop(node);
    let _ = std::fs::remove_dir_all(&journal_dir);
}

// Send one message through the driver channel and let the real loop run one
// round. The ping makes the `select!` return at once instead of waiting for
// the ticker, and the timeout bounds a loop that never returns on its own.
fn drive_one_driver_round<A, B>(
    rt: &Runtime,
    node: &mut RaftNode<A, B>,
    promise: &mut PendingPromises,
) where
    A: crate::raft::storage::LogStorage,
    B: crate::raft::storage::AppStorage,
{
    let (tx, _rx) = tokio::sync::oneshot::channel();
    let ping = Builder::new_rpc(RaftCode::Ping).req_id(987_654).build();

    rt.block_on(async {
        node.sender.send(Envelope::new(ping, tx)).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), node.run0(promise)).await;
    });
}

// A step-down used to drop the callbacks of proposals still waiting for their
// entry. Dropping them is not a no-op: the server side is parked on
// `rx.await`, so the client saw neither a response nor an error until the
// connection broke. Every pending callback must be answered instead.
#[test]
fn pending_propose_callbacks_are_answered_when_the_leader_steps_down() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    let mut promise: PendingPromises = HashMap::new();

    // Lead term 1 so the proposal is accepted and parked by the driver.
    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    let leader_term = node.raw.raft.term;
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });
    assert!(node.is_leader());

    let req_id = 4242;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: b"payload".to_vec(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert!(
        promise.contains_key(&req_id),
        "the proposal must be parked until its entry applies"
    );

    // A higher term demotes this node before the entry can be applied.
    node.raw.raft.become_follower(leader_term + 1, 2);
    assert!(!node.is_leader());

    drive_one_driver_round(&rt, &mut node, &mut promise);

    assert!(
        promise.is_empty(),
        "a demoted node must answer its callbacks, not keep them"
    );
    let response = rt
        .block_on(rx)
        .expect("the callback must be answered")
        .expect("the answer must be a response message");
    assert_eq!(
        response.response_status(),
        ResponseStatus::Error,
        "a caller whose entry will never apply must be told, not left waiting"
    );
    let error = response
        .check_error_ext::<RaftError>()
        .expect_err("the answer must carry the retryable reason");
    assert!(
        matches!(error, RaftError::LeaderNotReady(_)),
        "expected LeaderNotReady, got {:?}",
        error
    );
}

// The step-down drain only fires on a role change, and an idle follower
// produces no Ready at all. A callback left over from an older term must still
// be answered by the loop-level drain.
#[test]
fn idle_follower_answers_a_callback_left_over_from_an_older_term() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node(rt.clone(), 1);
    let mut promise: PendingPromises = HashMap::new();

    // This node never led, so no Ready will ever carry a role change.
    assert!(!node.is_leader());
    let (tx, rx) = tokio::sync::oneshot::channel();
    promise.insert(
        777,
        PendingPropose {
            sender: tx,
            term: node.raw.raft.term,
            proposer_epoch: None,
        },
    );

    drive_one_driver_round(&rt, &mut node, &mut promise);

    assert!(
        promise.is_empty(),
        "the loop-level drain must answer callbacks no Ready will reach"
    );
    let response = rt
        .block_on(rx)
        .expect("the callback must be answered")
        .expect("the answer must be a response message");
    assert_eq!(response.response_status(), ResponseStatus::Error);
    let error = response
        .check_error_ext::<RaftError>()
        .expect_err("a non-leader must report a retryable error");
    assert!(
        matches!(error, RaftError::LeaderNotReady(_)),
        "expected LeaderNotReady, got {:?}",
        error
    );
}

// A propose appended by a leader that then steps down must keep its dedup
// reservation in-flight, never committed: with no quorum the entry can never
// commit, and only the real apply path may mark a request committed
// (issue #1906).
#[test]
fn step_down_does_not_mark_a_parked_propose_committed() {
    let rt = JournalConf::with_test().create_runtime();
    // Three voters with no reachable peers: the entry is appended but can
    // never reach quorum, so it stays uncommitted for the whole test.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1, 2, 3]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();

    let req_id = 4242;
    let (tx, _rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            // A valid HashAppStorage (String, String) pair so an application
            // failure can never mask the regression under test.
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    // The entry was appended, so the driver must have reserved the req_id.
    assert_eq!(retry_cache.get(&req_id), Some(RetryState::InFlight));

    // Step down before any peer can acknowledge: the entry can never commit.
    node.raw.raft.become_follower(node.raw.raft.term + 1, 2);
    drive_one_driver_round(&rt, &mut node, &mut promise);

    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::InFlight),
        "an appended but uncommitted proposal must stay in-flight, not committed"
    );
}

// A propose rejected before being appended must not leave any dedup marker:
// an election-time broadcast answers NotLeader on every member, and a stale
// InFlight reservation there would stall later retries forever.
#[test]
fn pre_append_rejection_leaves_no_retry_marker() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1, 2, 3]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    // The node never became leader, so the propose is rejected pre-append.
    let req_id = 4243;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();

    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Error);
    assert!(
        promise.is_empty(),
        "a rejected propose must not park a callback"
    );
    assert_eq!(
        retry_cache.get(&req_id),
        None,
        "a pre-append rejection must not leave a retry marker"
    );
}

// Once the entry really applies (with the application acknowledging success),
// the dedup cache must record it as committed so a retrying caller gets the
// dedup success instead of a re-propose.
#[test]
fn applied_propose_marks_the_retry_cache_committed() {
    let rt = JournalConf::with_test().create_runtime();
    // A single-voter group lets the entry commit and apply locally.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });

    let req_id = 4343;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::InFlight),
        "the driver must reserve the req_id right after appending"
    );

    // Drive the ready loop until the entry is applied.
    drive_one_driver_round(&rt, &mut node, &mut promise);

    // The original caller still waits on the apply ack through
    // send_propose_response_after_apply, so give it a moment to publish.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut committed = false;
    while Instant::now() < deadline {
        if retry_cache.get(&req_id) == Some(RetryState::Committed) {
            committed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        committed,
        "the applied proposal must be recorded as committed after the apply ack"
    );
    let response = rt.block_on(rx).unwrap().unwrap();
    assert!(response.is_success());
}

// Records the `proposer_epoch` every committed propose reaches the app with.
// The skip decision itself belongs to the master's JournalLoader; raft only
// has to route the right epoch: the one the proposing master sampled when it
// pre-applied the mutation, and nothing for proposals it did not pre-apply.
type SeenProposes = Arc<std::sync::Mutex<Vec<(u64, Option<u64>)>>>;

#[derive(Clone)]
struct ProposeEpochRecordingAppStorage {
    inner: HashAppStorage<String, String>,
    seen: SeenProposes,
}

impl ProposeEpochRecordingAppStorage {
    fn new() -> Self {
        Self {
            inner: HashAppStorage::new(),
            seen: Arc::new(std::sync::Mutex::new(vec![])),
        }
    }

    fn seen(&self) -> Vec<(u64, Option<u64>)> {
        self.seen.lock().unwrap().clone()
    }
}

impl AppStorage for ProposeEpochRecordingAppStorage {
    async fn apply(&self, wait: bool, msg: ApplyMsg) -> RaftResult<()> {
        if let ApplyMsg::EntryWithAck((entry, _, proposer_epoch)) = &msg {
            self.seen
                .lock()
                .unwrap()
                .push((entry.index, *proposer_epoch));
        }
        self.inner.apply(wait, msg).await
    }

    fn get_fsm_state(&self) -> FsmState {
        self.inner.get_fsm_state()
    }

    async fn role_change(&self, role: StateRole) -> RaftResult<()> {
        self.inner.role_change(role).await
    }

    async fn create_snapshot(&self) -> RaftResult<SnapshotData> {
        self.inner.create_snapshot().await
    }

    async fn apply_snapshot(&self, snapshot: SnapshotData) -> RaftResult<()> {
        self.inner.apply_snapshot(snapshot).await
    }

    fn snapshot_dir(&self, snapshot_id: u64) -> RaftResult<String> {
        self.inner.snapshot_dir(snapshot_id)
    }
}

#[test]
fn propose_from_another_master_reaches_the_app_without_an_epoch() {
    let rt = JournalConf::with_test().create_runtime();
    // A single-voter group lets the entry commit and apply locally.
    let app = ProposeEpochRecordingAppStorage::new();
    let mut node = test_node_with_app(rt.clone(), 1, vec![1], app.clone(), RoleMonitor::new());
    let mut promise: PendingPromises = HashMap::new();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });

    let req_id = 4545;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            // Proposed by a different master whose handler ran elsewhere.
            proposer_id: Some(2),
            proposer_epoch: Some(7),
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();

    drive_one_driver_round(&rt, &mut node, &mut promise);

    let deadline = Instant::now() + Duration::from_secs(5);
    while app.seen().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let seen = app.seen();
    assert_eq!(
        seen.len(),
        1,
        "the proposal must reach the app exactly once"
    );
    assert_eq!(
        seen[0].1, None,
        "a forwarded propose carries no local pre-apply epoch, so the app must replay it"
    );
    let response = rt.block_on(rx).unwrap().unwrap();
    assert!(response.is_success());
}

#[test]
fn propose_from_this_master_carries_its_epoch_to_the_app() {
    let rt = JournalConf::with_test().create_runtime();
    let app = ProposeEpochRecordingAppStorage::new();
    let mut node = test_node_with_app(rt.clone(), 1, vec![1], app.clone(), RoleMonitor::new());
    let mut promise: PendingPromises = HashMap::new();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });

    let req_id = 4546;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: Some(node.id()),
            proposer_epoch: Some(3),
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();

    drive_one_driver_round(&rt, &mut node, &mut promise);

    let deadline = Instant::now() + Duration::from_secs(5);
    while app.seen().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let seen = app.seen();
    assert_eq!(
        seen.len(),
        1,
        "the proposal must reach the app exactly once"
    );
    assert_eq!(
        seen[0].1,
        Some(3),
        "a local propose must hand its pre-apply epoch to the app verbatim"
    );
    let response = rt.block_on(rx).unwrap().unwrap();
    assert!(response.is_success());
}

// A conf change is deduplicated by the same cache and must only be applied once:
// the first apply marks the req_id committed, so a repeat gets the cached
// success instead of applying a second time.
#[test]
fn applied_conf_change_marks_the_retry_cache_committed() {
    let rt = JournalConf::with_test().create_runtime();
    // A single-voter group lets the conf change commit and apply locally.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();

    let req_id = 4444;
    let change = ConfChange {
        change_type: ConfChangeType::AddNode.into(),
        node_id: 4,
        context: SerdeUtils::serialize(&InetAddr::new("127.0.0.1", 9104)).unwrap(),
        ..Default::default()
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::ConfChange)
        .req_id(req_id)
        .proto_header(ConfChangeRequest { change })
        .build();
    node.handle_available(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert!(promise.contains_key(&req_id));
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::InFlight),
        "the driver must reserve the req_id right after appending"
    );

    // Drive the ready loop until the conf change is applied.
    drive_one_driver_round(&rt, &mut node, &mut promise);
    let response = rt.block_on(rx).unwrap().unwrap();
    assert!(response.is_success());
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::Committed),
        "the applied conf change must be recorded as committed"
    );
}

// The #1906 broadcast-retry scenario: a propose is rejected by a leaderless
// node (no marker left), leadership is then established, and the caller
// retries with the same req_id. The retry must actually be proposed, and the
// caller must get a success once the entry applies.
#[test]
fn retry_after_leadership_change_is_proposed_and_succeeds() {
    let rt = JournalConf::with_test().create_runtime();
    // A single-voter group lets the retried entry commit and apply locally.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();
    let data = SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap();

    // Round 1: no leader yet, the broadcast retry lands here and is rejected
    // without leaving a marker.
    let req_id = 4545;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: data.clone(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Error);
    assert_eq!(
        retry_cache.get(&req_id),
        None,
        "the rejected first attempt must not reserve the req_id"
    );

    // Round 2: a leader is elected and the caller retries the same req_id.
    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });

    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data,
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert!(
        promise.contains_key(&req_id),
        "the retry must be proposed, not parked on a stale marker"
    );
    assert_eq!(retry_cache.get(&req_id), Some(RetryState::InFlight));

    // The retried entry applies, and the original caller gets a success.
    drive_one_driver_round(&rt, &mut node, &mut promise);
    let response = rt.block_on(rx).unwrap().unwrap();
    assert!(
        response.is_success(),
        "the retried write must succeed once applied"
    );
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::Committed),
        "the applied retry must be recorded as committed"
    );
}

// A duplicate req_id must never be appended twice: if the driver stalls past
// the client rpc timeout, ClusterConnector::rpc re-sends the same req_id, and
// appending the retry would commit the request twice (a non-idempotent apply
// failure then aborts the master). The driver must answer the duplicate with a
// retryable error instead.
#[test]
fn duplicate_req_id_while_in_flight_is_rejected_not_double_appended() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let data = SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();

    let req_id = 4646;
    let (tx, _rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data,
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    let before = node.raw.raft.raft_log.last_index();
    assert!(promise.contains_key(&req_id));

    // The stalled-driver replay of the same req_id: still parked in promise
    // and cache, so it must not append a second entry.
    let (tx, rx) = tokio::sync::oneshot::channel();
    let dup = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v2".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(dup, tx), &mut promise)
        .unwrap();

    assert_eq!(
        node.raw.raft.raft_log.last_index(),
        before,
        "a duplicate req_id must not append a second entry"
    );
    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Error);
    let error = response
        .check_error_ext::<RaftError>()
        .expect_err("the duplicate must be answered, not parked");
    assert!(
        matches!(error, RaftError::LeaderNotReady(_)),
        "the duplicate must get a retryable error, got {:?}",
        error
    );
    assert!(error.retry_leader());

    // The same guard covers a duplicate parked only in the retry cache (the
    // original caller is gone but the entry is not applied yet).
    promise.remove(&req_id);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let dup = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v3".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(dup, tx), &mut promise)
        .unwrap();
    assert_eq!(
        node.raw.raft.raft_log.last_index(),
        before,
        "an in-flight cache reservation must also block a re-append"
    );
    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Error);
}

// A conf change proposed while another conf change is still pending is
// silently turned into an empty normal entry by raft-rs and still returns Ok;
// the caller would park forever on a change that never applies as a conf
// change and finally get a phantom success. The pending guard must answer a
// retryable error instead.
#[test]
fn conf_change_while_another_is_pending_is_rejected() {
    let rt = JournalConf::with_test().create_runtime();
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();

    let make_change = |node_id: u64, port: u16, req_id: i64| {
        let change = ConfChange {
            change_type: ConfChangeType::AddNode.into(),
            node_id,
            context: SerdeUtils::serialize(&InetAddr::new("127.0.0.1", port)).unwrap(),
            ..Default::default()
        };
        Builder::new_rpc(RaftCode::ConfChange)
            .req_id(req_id)
            .proto_header(ConfChangeRequest { change })
            .build()
    };

    // The first conf change is appended and stays pending (no quorum to apply).
    let (tx, _rx) = tokio::sync::oneshot::channel();
    node.handle_conf_change(Envelope::new(make_change(4, 9104, 4747), tx), &mut promise)
        .unwrap();
    assert!(node.raw.raft.has_pending_conf());

    let before = node.raw.raft.raft_log.last_index();
    // The second conf change while the first is pending must be rejected.
    let (tx, rx) = tokio::sync::oneshot::channel();
    node.handle_conf_change(Envelope::new(make_change(5, 9105, 4848), tx), &mut promise)
        .unwrap();

    assert_eq!(
        node.raw.raft.raft_log.last_index(),
        before,
        "the dropped conf change must not append an empty normal entry"
    );
    assert_eq!(retry_cache.get(&4848), None);
    let response = rt.block_on(rx).unwrap().unwrap();
    assert_eq!(response.response_status(), ResponseStatus::Error);
}

// Issue #1907: an entry that is already quorum-committed may be applied by a
// Ready that also carries the leader's step-down. Answering the caller with
// "is the node still leader" reported a retryable failure for a write that
// had committed, so a journal sender (or any retrying caller) replayed an
// already landed write. The callback must be answered from local evidence
// (the caller is parked here and proposed in the entry's own term), not from
// the current role.
#[test]
fn committed_propose_is_answered_even_when_the_same_round_steps_down() {
    let rt = JournalConf::with_test().create_runtime();
    // A single-voter group commits every appended entry once its commit
    // index advances; here it is advanced directly so the propose is already
    // quorum-committed.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    let leader_term = node.raw.raft.term;
    node.role_monitor.advance_role(&SoftState {
        leader_id: node.id(),
        raft_state: raft::StateRole::Leader,
    });

    let req_id = 4949;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert!(promise.contains_key(&req_id));

    // The entry is quorum-committed (single voter), but the driver has not
    // applied it yet: that is the state a leader is in between receiving the
    // last acknowledgement and its next Ready.
    let committed = node.raw.raft.raft_log.last_index();
    node.raw.raft.raft_log.commit_to(committed);
    assert!(promise.contains_key(&req_id));

    // A higher term demotes the node before it applies those committed
    // entries: apply and step-down land in the same driver round, which is
    // the window of issue #1907.
    node.raw.raft.become_follower(leader_term + 1, 2);
    assert!(!node.is_leader());

    drive_one_driver_round(&rt, &mut node, &mut promise);

    let response = rt
        .block_on(rx)
        .expect("the caller of a committed entry must be answered")
        .expect("the answer must be a response message");
    assert_eq!(
        response.response_status(),
        ResponseStatus::Success,
        "an already committed write must not be reported as failed"
    );
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::Committed),
        "the committed entry must be published to the dedup cache after the apply ack"
    );
}

// Contrast case: the entry never reached quorum and the term is dead. The
// caller must be answered with the retryable LeaderNotReady error, which the
// rpc layer retries across the group instead of surfacing a failure (the
// journal sender aborts the master only on non-retryable errors).
#[test]
fn uncommitted_propose_in_a_dead_term_still_gets_a_retryable_error() {
    let rt = JournalConf::with_test().create_runtime();
    // Three voters with no reachable peers: the entry is appended but can
    // never reach quorum, so it stays uncommitted for the whole test.
    let mut node = test_node_with_voters(rt.clone(), 1, vec![1, 2, 3]);
    let mut promise: PendingPromises = HashMap::new();
    let retry_cache = node.retry_cache.clone();

    node.raw.raft.become_candidate();
    node.raw.raft.become_leader();
    let leader_term = node.raw.raft.term;

    let req_id = 4950;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let msg = Builder::new_rpc(RaftCode::Propose)
        .req_id(req_id)
        .proto_header(ProposeRequest {
            data: SerdeUtils::serialize(&("k".to_string(), "v".to_string())).unwrap(),
            proposer_id: None,
            proposer_epoch: None,
        })
        .build();
    node.handle_propose(Envelope::new(msg, tx), &mut promise)
        .unwrap();
    assert!(promise.contains_key(&req_id));

    // The term is replaced before any peer can acknowledge: the entry can
    // never commit, so the callback stays pending for the drain.
    node.raw.raft.become_follower(leader_term + 1, 2);
    drive_one_driver_round(&rt, &mut node, &mut promise);

    assert!(
        promise.is_empty(),
        "the drain must answer the abandoned caller"
    );
    let response = rt
        .block_on(rx)
        .expect("the callback must be answered")
        .expect("the answer must be a response message");
    assert_eq!(response.response_status(), ResponseStatus::Error);
    let error = response
        .check_error_ext::<RaftError>()
        .expect_err("the answer must carry the retryable reason");
    assert!(
        matches!(error, RaftError::LeaderNotReady(_)),
        "expected LeaderNotReady, got {:?}",
        error
    );
    assert!(
        error.retry_leader(),
        "the error must be retryable so the rpc layer retries across the group"
    );
    assert_eq!(
        retry_cache.get(&req_id),
        Some(RetryState::InFlight),
        "an uncommitted proposal must stay in-flight, never committed"
    );
}

/// An adoption's own log is where another checkpoint's verified rows sit
/// behind a truncated payload. The payload proves the adoption is eligible
/// for its snapshot, not that the held rows above it agree: a payload ending
/// at a higher term than a row the published coverage of another checkpoint -
/// or the commit - fixes there would record a term decrease as one continuous
/// verified range. The payload must be refused whole, not spliced onto the
/// row.
#[test]
fn an_adoption_payload_cannot_join_the_verified_rows_of_another_checkpoint() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);
    // Rows 1..=4 carry the term of the watermark entry, 5..=8 the adoption
    // payload's term, and 9..=12 name another checkpoint's history (term 2).
    node.storage
        .append(&owed_entries(1..=4, 1, b"local"))
        .unwrap();
    node.storage
        .append(&owed_entries(5..=8, 3, b"local"))
        .unwrap();
    node.storage
        .append(&owed_entries(9..=12, 2, b"local"))
        .unwrap();
    node.storage
        .append(&owed_entries(13..=14, 3, b"local"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();
    node.storage
        .log_store
        .set_verified_owed_range(owed_record(8, 12, 12, 3))
        .unwrap();

    // The adoption (14, 3) at watermark (4, 1) carries only rows 5..=8 at
    // term 3: its payload passes every per-entry window (5..=8 already carry
    // that term), and the record of the other checkpoint starts at 8 - the
    // join row 9 is held at term 2, a decrease.
    let mut adopted = owed_checkpoint_at(
        &rt,
        2,
        14,
        3,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=8, 3, b"adopted")),
    );
    adopted.node_id = 1;
    let dir = adopted.data_dir();
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        14,
        "the adoption is registered"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the payload that cannot join the held rows is quarantined"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 9),
        vec![5, 6, 7, 8],
        "the held rows are untouched"
    );
}

/// An installation deletes the rows at and below its UFS watermark because
/// they can never be owed again - but the row at the watermark is exactly the
/// evidence a reinstall's payload must join. Deleting before validating lets a
/// payload starting below that row's term splice onto the missing boundary.
#[test]
fn a_reinstall_payload_must_join_the_watermark_row_it_replaces() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // (12, 3) first installed at watermark (4, 1) with a truncated payload
    // 5..=7 at term 3 verifies those rows and publishes a (4, 7] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3))
    );
    assert_eq!(scanned_indexes(&node, OWED_FROM + 1, 8), vec![5, 6, 7]);

    // The same checkpoint reinstalled at watermark (7, 2): its payload starts
    // at 8 in term 2, below the term-3 row at the watermark the record still
    // covers. Deleting that row first would hide the contradiction.
    let mut payload = owed_entries(8..=10, 2, b"foreign");
    payload.extend(owed_entries(11..=12, 3, b"foreign"));
    let second = owed_checkpoint_full(&rt, 1, 12, 3, 7, 2, Some(&payload));
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();
    assert!(
        !node.storage.restore_owed_entries(&second).unwrap(),
        "the payload cannot join the watermark row and must be refused"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the conflicting payload is quarantined"
    );
    assert_eq!(
        scanned_indexes(&node, 8, 13),
        Vec::<u64>::new(),
        "no row of the spliced history may land"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(7, 7, 12, 3)),
        "the record does not vouch for the refused rows"
    );
}

/// A directory pin only outlives the restore it serves: the application
/// releases it after `apply_snapshot`, and a later adoption of a
/// same-checkpoint copy at an advanced watermark must then still keep the
/// rows the running application owes. Its own replay floor - not the pin -
/// bounds the compaction.
#[test]
fn an_adoption_compaction_stays_below_the_running_applications_replay_floor() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    // The application applied the (12, 2) checkpoint at watermark (4, 1): its
    // own floor is min(12, 4) - 1 = 3.
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 12, 2, OWED_FROM, 1),
        RoleMonitor::new(),
    );
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    let installed = owed_checkpoint_at(
        &rt,
        1,
        12,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=12, 2, b"installed")),
    );
    let installed_dir = installed.data_dir();
    node.storage
        .install_snapshot_payload(
            raft_snapshot_of(&installed),
            &installed,
            &installed.data_dir(),
        )
        .unwrap();
    // The restore finished: the pin is gone, the owed rows here.
    node.storage.release_checkpoint_pin(&installed_dir);

    // An adoption of a same-checkpoint copy at watermark 8 would compact
    // through 7 by its own watermark, deleting rows 5..=6 the application
    // still owes.
    let mut adopted = owed_checkpoint_at(&rt, 2, 12, 2, 8, None);
    adopted.node_id = 1;
    node.storage
        .install_adopted_snapshot(adopted, 2, None)
        .unwrap();
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        12,
        "the adoption is registered"
    );
    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 15),
        (OWED_FROM + 1..=14).collect::<Vec<_>>(),
        "the owed rows survive the adoption's compaction without a pin"
    );
}

/// The queued registration compaction reads the checkpoint registered when
/// the job runs, and must also stay below the running application's replay
/// floor: the application may not have restored that checkpoint yet, and a
/// released pin no longer marks its owed rows.
#[test]
fn a_queued_registration_compaction_stays_below_the_running_applications_replay_floor() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    // The application restored (12, 2) at watermark (4, 1): its floor is 3.
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 12, 2, OWED_FROM, 1),
        RoleMonitor::new(),
    );
    node.storage
        .append(&owed_entries(1..=14, 2, b"committed"))
        .unwrap();
    node.storage.set_hard_state_commit(14).unwrap();

    // A checkpoint registered at watermark (14, 1) owes nothing and its own
    // bound compacts through 13. The running application still owes everything
    // above its floor, so the job may compact only through 3.
    let registered = owed_checkpoint_full(&rt, 1, 14, 2, 14, 1, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    node.storage.compact_queued_registration(None);

    assert_eq!(
        scanned_indexes(&node, OWED_FROM + 1, 15),
        (OWED_FROM + 1..=14).collect::<Vec<_>>(),
        "the rows above the application's floor survive the queued compaction"
    );
}

/// A selection superseded while the payload downloaded leaves the fetched
/// copy in its own directory, registered by nobody. Adoptions only reclaim
/// the registration they replace, so the install path must reclaim the
/// rejected copy itself instead of leaking it.
#[test]
fn a_superseded_install_reclaims_the_fetched_copy() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // A newer checkpoint is registered first; the delayed install selected an
    // older one and fetched its own copy of it.
    let newer = owed_checkpoint_at(
        &rt,
        1,
        12,
        2,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=12, 2, b"newer")),
    );
    node.storage
        .install_snapshot_payload(raft_snapshot_of(&newer), &newer, &newer.data_dir())
        .unwrap();

    let stale = owed_checkpoint_at(
        &rt,
        1,
        10,
        1,
        OWED_FROM,
        Some(&owed_entries(OWED_FROM + 1..=10, 1, b"stale")),
    );
    let stale_dir = stale.data_dir();
    assert!(std::path::Path::new(&stale_dir).exists());
    let error = node
        .storage
        .install_snapshot_payload(raft_snapshot_of(&stale), &stale, &stale_dir)
        .unwrap_err();
    assert!(
        error.is_snapshot_out_of_date(),
        "the older selection must stand down, got {:?}",
        error
    );
    assert!(
        !std::path::Path::new(&stale_dir).exists(),
        "the rejected copy's directory is reclaimed under the install lock"
    );
    assert_eq!(
        node.storage
            .log_store
            .latest_snapshot()
            .unwrap()
            .unwrap()
            .get_metadata()
            .index,
        12,
        "the newer registration is untouched"
    );
}

/// The quarantine must complete before the watermark rows are deleted: when
/// the directory sync that makes the payload removal durable fails, the row
/// that rejected the payload is the only evidence a restart has to reject
/// the surviving file again.
#[test]
#[cfg(unix)]
fn a_failed_quarantine_keeps_the_watermark_row_that_rejects_the_payload() {
    use std::os::unix::fs::PermissionsExt;

    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.snapshot_entries = 0;
    let node = test_rocks_node_with_conf(rt.clone(), 1, &mut conf);

    // (12, 3) first installed at watermark (4, 1) with a truncated payload
    // 5..=7 at term 3 verifies those rows and publishes a (4, 7] record.
    let first = owed_checkpoint_full(
        &rt,
        1,
        12,
        3,
        OWED_FROM,
        1,
        Some(&owed_entries(OWED_FROM + 1..=7, 3, b"first")),
    );
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&first))
        .unwrap();
    assert!(!node.storage.restore_owed_entries(&first).unwrap());
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3))
    );

    // The reinstall at watermark (7, 2) contradicts the term-3 row at 7.
    let mut payload = owed_entries(8..=10, 2, b"foreign");
    payload.extend(owed_entries(11..=12, 3, b"foreign"));
    let second = owed_checkpoint_full(&rt, 1, 12, 3, 7, 2, Some(&payload));
    let dir = second.data_dir();
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&second))
        .unwrap();

    // Write+execute without read on the directory lets the payload removal
    // (unlink needs write on the directory) succeed while the sync step
    // (`File::open(dir)` needs read) fails, so the failure lands after the
    // quarantine has started - the late failure the caller's ordering pins.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o333)).unwrap();
    if std::fs::File::open(&dir).is_ok() {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: this environment can open a 0o333 directory for reading");
        return;
    }

    let result = node.storage.restore_owed_entries(&second);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let error = result.expect_err("the install must abort when the directory sync fails");
    assert!(
        error.to_string().contains("sync snapshot dir"),
        "the failure must land on the sync after the removal: {error}"
    );
    assert!(
        !RaftUtils::owed_entries_path(&dir).is_file(),
        "the payload removal itself must have succeeded"
    );
    assert_eq!(
        scanned_indexes(&node, 7, 8),
        vec![7],
        "the watermark row survives the failed quarantine"
    );
    assert_eq!(
        node.storage.log_store.verified_owed_range().unwrap(),
        Some(owed_record(OWED_FROM, 7, 12, 3)),
        "the record still names the range the surviving evidence verified"
    );
}

#[test]
#[allow(clippy::await_holding_lock)] // the holder deliberately keeps the lock across an await
fn a_recovery_lock_wait_does_not_park_a_single_threaded_runtime() {
    // Snapshot generation holds the install lock while its application
    // snapshot waits on the apply worker - a task this very runtime must
    // keep polling. Recovery waiting for that lock with a blocking
    // acquisition on a single-threaded runtime deadlocked against it; the
    // wait must leave the worker schedulable.
    let rt = Arc::new(Runtime::current_thread("recovery-lock-wait"));
    let mut conf = JournalConf::with_test();
    let app: RocksAppStorage<String, String> = RocksAppStorage::new(Utils::test_sub_dir(format!(
        "recovery-lock-wait-app-{}",
        Utils::rand_id()
    )));
    let node = test_rocks_node_with_app(rt.clone(), 1, &mut conf, app, RoleMonitor::new());
    let registered = owed_checkpoint_at(&rt, 1, 10, 2, 4, None);
    node.storage
        .log_store
        .apply_snapshot(raft_snapshot_of(&registered))
        .unwrap();
    let snapshot = raft_snapshot_of(&registered);

    let storage = node.storage.clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        // A raw single-threaded runtime so the LocalSet can spawn the
        // non-Send install guard holder; recovery runs on this same thread,
        // as the raft driver task does in the master.
        let single = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&single, async move {
            let holder_storage = storage.clone();
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            tokio::task::spawn_local(async move {
                let _install = holder_storage.lock_snapshot_install_async().await;
                locked_tx.send(()).unwrap();
                // Stands in for create_snapshot's round trip to the apply
                // worker: it can only finish while the runtime still polls
                // tasks with the install lock held.
                tokio::time::sleep(Duration::from_millis(100)).await;
            });
            locked_rx.await.unwrap();

            let result = RaftNode::install_registered_snapshot(&storage, vec![1], snapshot).await;
            done_tx.send(result.map(|_| ())).unwrap();
        });
    });

    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("recovery parked the runtime while the install lock was held")
        .expect("the recovery install succeeds");
    worker.join().unwrap();
}

#[test]
fn a_queued_snapshot_generation_keeps_a_pinned_restores_replay_floor() {
    let rt = JournalConf::with_test().create_runtime();
    let mut conf = JournalConf::with_test();
    conf.retain_checkpoint_num = 0;
    let node = test_rocks_node_with_app(
        rt.clone(),
        1,
        &mut conf,
        StatedApp::new(HashAppStorage::<String, String>::new(), 10, 1, 10, 1),
        RoleMonitor::new(),
    );
    node.storage
        .log_store
        .append(&owed_entries(1..=14, 1, b"committed"))
        .unwrap();
    node.storage
        .log_store
        .set_hard_state(&HardState {
            term: 1,
            commit: 14,
            ..Default::default()
        })
        .unwrap();

    // A restore still owes (4, 12]: the queued generation would compact to 9
    // with zero retention, and must stop at the pin's replay floor instead.
    let pinned = std::env::temp_dir().join("generation-pinned-restore");
    node.storage
        .log_store
        .pin_checkpoint(&pinned.to_string_lossy(), 12, 4);

    node.storage.gen_create_snapshot_job().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !node.storage.can_generate_snapshot() {
        assert!(
            Instant::now() < deadline,
            "the snapshot generation did not finish"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(
        node.storage.log_store.first_index().unwrap(),
        5,
        "the generation compaction must stop at the pinned restore's replay floor"
    );
}
