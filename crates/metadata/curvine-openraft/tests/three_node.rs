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
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use curvine_config::{JournalConf, RaftPeer};
use curvine_net::net::{ConnState, NetUtils};
use curvine_openraft::codec::{LabCodec, ReportSnapshotRequest};
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::rpc::{RaftClientFactory, RaftCode, RaftServer};
use curvine_openraft::snapshot::{SnapshotDownloadHandler, SnapshotReportHandler};
use curvine_openraft::state_machine::{self, KVStateMachine, KvCommand};
use curvine_openraft::{
    Config, IoResult, LabError, LabGroup, LabNode, LabResponse, LabResult, LogId, RaftNode,
    SnapshotData, SnapshotFileList, StoredSnapshot,
};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_rpc::handler::{HandlerService, LimitConf, MessageHandler};
use curvine_rpc::message::{Builder, Message, PROTOCOL_USIZE};
use curvine_rpc::server::{RpcServer, ServerConf, ServerStateListener};
use curvine_runtime::common::{FastHashMap, FileUtils, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::storage::{EntryResponder, RaftLogStorage, RaftStateMachine};
use openraft_core::type_config::alias::{
    LeaderIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf,
};
use openraft_core::type_config::async_runtime::WatchReceiver;
use openraft_core::vote::RaftLeaderId;
use openraft_core::{OptionalSend, ReadPolicy};
use tokio::io::AsyncWriteExt;

type RawTestNode = RaftNode<RocksLogStorage, KVStateMachine>;

struct TestNode {
    node: RawTestNode,
    listener: ServerStateListener,
    stop: Arc<tokio::sync::Notify>,
}

impl Deref for TestNode {
    type Target = RawTestNode;

    fn deref(&self) -> &Self::Target {
        &self.node
    }
}

impl TestNode {
    async fn shutdown(mut self) {
        self.node.shutdown().await.unwrap();
        self.stop.notify_one();
        self.listener.wait_stop().await.unwrap();
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        self.stop.notify_one();
    }
}

const TIMEOUT: Duration = Duration::from_secs(30);

/// The ports stay reserved until each server binds, so parallel test binaries
/// cannot take them between selection and startup.
fn test_peers() -> Vec<RaftPeer> {
    (1..=3)
        .map(|id| RaftPeer::new(id, "127.0.0.1", NetUtils::hold_available_port()))
        .collect()
}

fn test_conf(peers: &[RaftPeer], id: u64) -> Arc<JournalConf> {
    let peer = peers.iter().find(|peer| peer.id == id).unwrap();
    let dir = Utils::test_sub_dir(format!("openraft-three-node-{}-{}", id, Utils::rand_id()));
    Arc::new(JournalConf {
        hostname: peer.hostname.clone(),
        rpc_port: peer.port,
        journal_addrs: peers.to_vec(),
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 1_000,
        openraft_election_timeout_max_ms: 2_000,
        openraft_heartbeat_interval_ms: 250,
        openraft_heartbeat_min_interval_ms: 500,
        openraft_max_in_snapshot_log_to_keep: 0,
        openraft_purge_batch_size: 1,
        snapshot_read_chunk_size: 1024,
        snapshot_download_parallel: 2,
        ..Default::default()
    })
}

fn test_factory(
    conf: &JournalConf,
    peers: &[RaftPeer],
    source: u64,
    rt: Arc<Runtime>,
) -> RaftClientFactory {
    let mut nodes = FastHashMap::new();
    for peer in peers {
        nodes.insert(
            peer.id,
            LabNode::new(peer.hostname.clone(), peer.port as u32),
        );
    }
    let group = LabGroup::new(nodes);
    RaftClientFactory::new(rt, conf, group)
        .unwrap()
        .with_source_node_id(source)
}

/// Builds the node and serves its RPCs, but starts no raft task: a member that
/// runs before the founder initializes the group stays a learner.
async fn start_node_with(
    peer: &RaftPeer,
    peers: &[RaftPeer],
    rt: Arc<Runtime>,
    conf: Arc<JournalConf>,
    kv_dir: String,
    format: bool,
) -> TestNode {
    let factory = test_factory(&conf, peers, peer.id, rt);
    let log_storage = RocksLogStorage::new(conf.db_conf(), format)
        .unwrap()
        .with_node_id(peer.id);
    let mut kv_conf = DBConf::new(kv_dir.as_str());
    let checkpoint_root = conf.db_conf().checkpoint_dir;
    kv_conf.checkpoint_dir = checkpoint_root.clone();
    let db = DBEngine::new(kv_conf, format).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), peer.id);

    let node = RaftNode::build(conf.clone(), log_storage, sm, factory.clone())
        .await
        .unwrap();

    let (mut listener, stop) = RaftServer::new(
        node.id(),
        node.raft().clone(),
        factory,
        conf,
        LimitConf::new(64, 1024),
        checkpoint_root,
    )
    .start_with_stop();
    listener.wait_startup().await.unwrap();

    TestNode {
        node,
        listener,
        stop,
    }
}

async fn start_node(peer: &RaftPeer, peers: &[RaftPeer], rt: Arc<Runtime>) -> TestNode {
    let conf = test_conf(peers, peer.id);
    let kv_dir = Utils::test_sub_dir(format!("openraft-three-node-kv-{}", Utils::rand_id()));
    start_node_with(peer, peers, rt, conf, kv_dir, true).await
}

async fn read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let key = key.to_string();
    node.with_state_machine(move |sm| Box::pin(async move { sm.get(&key) }))
        .await
        .unwrap()
        .unwrap()
}

/// Submits the write and asserts the leader applied it.
async fn write(leader: &TestNode, command: KvCommand) {
    let response = leader.raft().client_write(command.encode()).await.unwrap();
    assert_eq!(response.data, LabResponse::Applied);
}

/// Leader-side linearizable read: authorize on the node and wait for its own
/// apply barrier before reading locally.
async fn leader_read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = node
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    node.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(node, key).await
}

/// Leader authorizes a read, the follower waits for its own state machine to
/// reach that boundary, then reads locally. The hand-off is in-process; over
/// RPC it is the application-defined follower-read message.
async fn follower_read(leader: &TestNode, follower: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = leader
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    follower.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(follower, key).await
}

async fn wait_for_snapshot(node: &TestNode, min_index: u64, timeout: Duration) -> StoredSnapshot {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(snapshot) = node.log_storage().read_snapshot().await.unwrap() {
            if snapshot.index() >= min_index {
                return snapshot;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} did not persist snapshot index >= {}",
            node.id(),
            min_index
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_purge(node: &TestNode, index: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut log_storage = node.log_storage().clone();
        let state = log_storage.get_log_state().await.unwrap();
        if state
            .last_purged_log_id
            .is_some_and(|purged| purged.index >= index)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} did not purge through index {}, log state: {:?}",
            node.id(),
            index,
            state
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_follower_downloads_and_installs_the_leaders_snapshot() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let late_peer = peers.iter().find(|peer| peer.id == 2).unwrap();
    let late_conf = test_conf(&peers, 2);
    let late_kv_dir = Utils::test_sub_dir(format!("openraft-three-node-kv-{}", Utils::rand_id()));

    let mut nodes = Vec::new();
    for peer in peers.iter().filter(|peer| peer.id != 2) {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    for node in &nodes {
        node.raft()
            .wait(Some(TIMEOUT))
            .current_leader(leader_id, "active nodes see the leader")
            .await
            .unwrap();
    }
    let leader_idx = nodes
        .iter()
        .position(|node| node.id() == leader_id)
        .unwrap();
    nodes[leader_idx].wait_leader_ready(TIMEOUT).await.unwrap();

    for i in 0..6 {
        write(
            &nodes[leader_idx],
            KvCommand::set(format!("k{i}"), format!("v{i}")),
        )
        .await;
    }
    nodes[leader_idx].trigger_snapshot().await.unwrap();
    let leader_snapshot = wait_for_snapshot(&nodes[leader_idx], 6, TIMEOUT).await;
    let snapshot_index = leader_snapshot.index();
    wait_for_purge(&nodes[leader_idx], snapshot_index, TIMEOUT).await;

    let late = start_node_with(late_peer, &peers, rt.clone(), late_conf, late_kv_dir, true).await;
    late.run();
    let installed = wait_for_snapshot(&late, snapshot_index, TIMEOUT).await;

    assert_ne!(
        installed.data.files_data.dir, leader_snapshot.data.files_data.dir,
        "the late follower must install a locally downloaded snapshot copy"
    );
    assert_eq!(installed.data.node_id, late_peer.id);
    assert!(
        FileUtils::exists(&installed.data.files_data.dir),
        "installed snapshot directory {} must exist",
        installed.data.files_data.dir
    );
    for i in 0..6 {
        assert_eq!(
            read(&late, &format!("k{i}")).await,
            Some(format!("v{i}").into_bytes())
        );
    }

    nodes.push(late);
    for node in nodes {
        node.shutdown().await;
    }
}

async fn wait_all_see_leader(nodes: &[TestNode], leader_id: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut all = true;
        for node in nodes {
            if node.raft().current_leader().await != Some(leader_id) {
                all = false;
                break;
            }
        }
        if all {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "not all nodes converged on leader {}",
            leader_id
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_leader_is(nodes: &[TestNode], leader_id: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if nodes
            .iter()
            .find(|node| node.id() == leader_id)
            .is_some_and(|node| {
                node.raft().metrics().borrow_watched().current_leader == Some(leader_id)
            })
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} never became leader",
            leader_id
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_rejects_snapshot_report() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(leader, KvCommand::set("k1", "v1")).await;
    leader.trigger_snapshot().await.unwrap();
    let snapshot = wait_for_snapshot(leader, 1, TIMEOUT).await;

    let follower_id = nodes
        .iter()
        .map(|node| node.id())
        .find(|id| *id != leader_id)
        .unwrap();
    let reporter_conf = test_conf(&peers, follower_id);
    let factory = test_factory(&reporter_conf, &peers, follower_id, rt.clone());

    let err = factory
        .client(follower_id)
        .report_snapshot(&snapshot)
        .await
        .expect_err("a follower must reject snapshot reports");
    assert!(
        matches!(&err, LabError::NotLeader(_)),
        "unexpected error kind: {err:?}"
    );
    let text = err.to_string();
    assert!(text.contains("not leader"), "unexpected error: {text}");
    assert!(
        text.contains(&format!("Some({leader_id})")),
        "error must hint the leader: {text}"
    );

    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_fetches_follower_snapshot_report_and_cleans_rejected_staging() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    let mut followers = nodes.iter().filter(|node| node.id() != leader_id);
    let stale_follower = followers.next().expect("three nodes leave two followers");
    let fresh_follower = followers.next().expect("three nodes leave two followers");

    write(leader, KvCommand::set("k1", "v1")).await;
    assert_eq!(
        follower_read(leader, stale_follower, "k1").await,
        Some(b"v1".to_vec())
    );
    stale_follower.trigger_snapshot().await.unwrap();
    let stale_snapshot = wait_for_snapshot(stale_follower, 1, TIMEOUT).await;

    write(leader, KvCommand::set("k2", "v2")).await;
    assert_eq!(
        follower_read(leader, fresh_follower, "k2").await,
        Some(b"v2".to_vec())
    );
    fresh_follower.trigger_snapshot().await.unwrap();
    let newer_snapshot =
        wait_for_snapshot(fresh_follower, stale_snapshot.index() + 1, TIMEOUT).await;
    assert_eq!(newer_snapshot.index(), stale_snapshot.index() + 1);

    let reporter_conf = test_conf(&peers, fresh_follower.id());
    let factory = test_factory(&reporter_conf, &peers, fresh_follower.id(), rt.clone());
    assert!(
        factory
            .client(leader_id)
            .report_snapshot(&newer_snapshot)
            .await
            .unwrap(),
        "the leader must accept a newer snapshot report from a follower"
    );

    let persisted = leader
        .log_storage()
        .read_snapshot()
        .await
        .unwrap()
        .expect("the accepted report must be persisted on the leader");
    assert_eq!(persisted.data.node_id, leader_id);
    assert_ne!(
        persisted.data.files_data.dir, newer_snapshot.data.files_data.dir,
        "the leader must fetch its own copy instead of reusing the follower path"
    );
    assert!(
        FileUtils::exists(&persisted.data.files_data.dir),
        "the leader snapshot directory {} must exist",
        persisted.data.files_data.dir
    );

    let root = std::path::Path::new(&persisted.data.files_data.dir)
        .parent()
        .expect("checkpoint directory has a root");
    let entries = || -> std::collections::BTreeSet<std::ffi::OsString> {
        std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    };
    let before = entries();

    assert!(
        !factory
            .client(leader_id)
            .report_snapshot(&stale_snapshot)
            .await
            .unwrap(),
        "a stale snapshot report must be rejected"
    );
    assert_eq!(
        before,
        entries(),
        "a rejected snapshot report must not leave its staging directory behind"
    );
    assert!(
        FileUtils::exists(&persisted.data.files_data.dir),
        "the accepted snapshot directory must survive a rejected report"
    );

    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_transfer_moves_leadership_and_keeps_data() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }
    for node in nodes.iter().skip(1) {
        node.run();
    }
    let old_leader_id = nodes[0].start(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, old_leader_id, TIMEOUT).await;
    let old_leader = nodes
        .iter()
        .find(|node| node.id() == old_leader_id)
        .unwrap();
    old_leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(old_leader, KvCommand::set("k1", "v1")).await;
    for follower in nodes.iter().filter(|node| node.id() != old_leader_id) {
        assert_eq!(
            follower_read(old_leader, follower, "k1").await,
            Some(b"v1".to_vec())
        );
    }

    let target_id = nodes
        .iter()
        .map(|node| node.id())
        .find(|id| *id != old_leader_id)
        .unwrap();
    let target = nodes.iter().find(|node| node.id() == target_id).unwrap();
    old_leader
        .raft()
        .trigger()
        .transfer_leader(target_id)
        .await
        .unwrap();

    wait_leader_is(&nodes, target_id, TIMEOUT).await;
    target.wait_leader_ready(TIMEOUT).await.unwrap();
    wait_all_see_leader(&nodes, target_id, TIMEOUT).await;

    write(target, KvCommand::set("k2", "v2")).await;
    assert_eq!(leader_read(target, "k2").await, Some(b"v2".to_vec()));
    for follower in nodes.iter().filter(|node| node.id() != target_id) {
        assert_eq!(
            follower_read(target, follower, "k1").await,
            Some(b"v1".to_vec())
        );
        assert_eq!(
            follower_read(target, follower, "k2").await,
            Some(b"v2".to_vec())
        );
    }

    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_elect_one_leader_and_replicate_writes() {
    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-three-node", 2, 2));

    let mut nodes = Vec::new();
    for peer in &peers {
        nodes.push(start_node(peer, &peers, rt.clone()).await);
    }

    for node in nodes.iter().skip(1) {
        node.run();
    }
    let leader_id = nodes[0].start(TIMEOUT).await.unwrap();

    for node in &nodes {
        node.raft()
            .wait(Some(TIMEOUT))
            .current_leader(leader_id, "every node sees the leader")
            .await
            .unwrap();
    }
    let leader = nodes.iter().find(|node| node.id() == leader_id).unwrap();
    leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(leader, KvCommand::set("k1", "v1")).await;
    assert_eq!(leader_read(leader, "k1").await, Some(b"v1".to_vec()));
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(
            follower_read(leader, follower, "k1").await,
            Some(b"v1".to_vec())
        );
    }

    write(leader, KvCommand::delete("k1")).await;
    assert_eq!(leader_read(leader, "k1").await, None);
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(follower_read(leader, follower, "k1").await, None);
    }

    for node in nodes {
        node.shutdown().await;
    }
}

/// Holds a snapshot report inside the state machine until the test opens the
/// gate, so the report RPC can be cancelled while the operation is pending.
struct GatedStateMachine {
    inner: KVStateMachine,
    report_entered: Arc<tokio::sync::Semaphore>,
    report_release: Arc<tokio::sync::Semaphore>,
}

impl SnapshotReportHandler for GatedStateMachine {
    async fn handle_report_snapshot(&mut self, snapshot: StoredSnapshot) -> LabResult<bool> {
        self.report_entered.add_permits(1);
        self.report_release
            .acquire()
            .await
            .expect("report release gate closed")
            .forget();
        self.inner.handle_report_snapshot(snapshot).await
    }

    async fn remove_unselected_staging_dir(&mut self, dir: &str) {
        self.inner.remove_unselected_staging_dir(dir).await;
    }
}

impl RaftStateMachine<Config> for GatedStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = state_machine::SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<Config>), io::Error> {
        self.inner.applied_state().await
    }

    async fn apply<Strm>(&mut self, entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<Config>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        self.inner.apply(entries).await
    }

    async fn try_create_snapshot_builder(
        &mut self,
        force: bool,
    ) -> Option<state_machine::SnapshotBuilder> {
        self.inner.try_create_snapshot_builder(force).await
    }

    async fn get_snapshot_builder(&mut self) -> state_machine::SnapshotBuilder {
        self.inner.get_snapshot_builder().await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> IoResult<()> {
        self.inner.install_snapshot(meta, snapshot).await
    }

    async fn get_current_snapshot(&mut self) -> IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
        self.inner.get_current_snapshot().await
    }
}

struct ReportDownloadService {
    chunk_size: usize,
    checkpoint_root: String,
}

struct ReportDownloadHandler {
    inner: Mutex<SnapshotDownloadHandler>,
}

impl HandlerService for ReportDownloadService {
    type Item = ReportDownloadHandler;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        ReportDownloadHandler {
            inner: Mutex::new(SnapshotDownloadHandler::new(
                self.chunk_size,
                self.checkpoint_root.clone(),
            )),
        }
    }
}

impl MessageHandler for ReportDownloadHandler {
    type Error = LabError;

    fn handle(&self, msg: &Message) -> LabResult<Message> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .handle(msg)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broken_report_connection_after_download_removes_rejected_staging() {
    let dir = Utils::test_sub_dir(format!("openraft-report-cancel-{}", Utils::rand_id()));
    let raft_port = NetUtils::hold_available_port();
    let download_port = NetUtils::hold_available_port();
    let raft_peer = RaftPeer::new(1, "127.0.0.1", raft_port);
    let conf = Arc::new(JournalConf {
        hostname: "127.0.0.1".to_string(),
        rpc_port: raft_port,
        journal_addrs: vec![raft_peer],
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 1_000,
        openraft_election_timeout_max_ms: 2_000,
        openraft_heartbeat_interval_ms: 250,
        openraft_heartbeat_min_interval_ms: 500,
        openraft_max_in_snapshot_log_to_keep: 0,
        openraft_purge_batch_size: 1,
        snapshot_read_chunk_size: 1024,
        snapshot_download_parallel: 2,
        ..Default::default()
    });
    let checkpoint_root = conf.db_conf().checkpoint_dir;

    let rt = Arc::new(Runtime::new("openraft-report-cancel", 2, 4));
    let mut group_nodes = FastHashMap::new();
    group_nodes.insert(1, LabNode::new("127.0.0.1", raft_port as u32));
    group_nodes.insert(2, LabNode::new("127.0.0.1", download_port as u32));
    let factory = RaftClientFactory::new(rt, conf.as_ref(), LabGroup::new(group_nodes)).unwrap();

    let log_storage = RocksLogStorage::new(conf.db_conf(), true)
        .unwrap()
        .with_node_id(1);
    FileUtils::create_dir(&checkpoint_root, true).unwrap();
    let kv_dir = Utils::test_sub_dir(format!("openraft-report-cancel-kv-{}", Utils::rand_id()));
    let mut kv_conf = DBConf::new(kv_dir.as_str());
    kv_conf.checkpoint_dir = checkpoint_root.clone();
    let db = DBEngine::new(kv_conf, true).unwrap();

    let report_entered = Arc::new(tokio::sync::Semaphore::new(0));
    let report_release = Arc::new(tokio::sync::Semaphore::new(0));
    let sm = GatedStateMachine {
        inner: KVStateMachine::new(db, log_storage.clone(), 1),
        report_entered: report_entered.clone(),
        report_release: report_release.clone(),
    };
    let node = RaftNode::build(conf.clone(), log_storage, sm, factory.clone())
        .await
        .unwrap();
    let limit = LimitConf::new(64, 1024);
    let (mut listener, stop) = RaftServer::new(
        node.id(),
        node.raft().clone(),
        factory,
        conf.clone(),
        limit.clone(),
        checkpoint_root.clone(),
    )
    .start_with_stop();
    listener.wait_startup().await.unwrap();
    node.start(TIMEOUT).await.unwrap();
    node.wait_leader_ready(TIMEOUT).await.unwrap();

    let download_root = Utils::test_sub_dir(format!("openraft-report-src-{}", Utils::rand_id()));
    let source = format!("{download_root}/ck-source");
    FileUtils::create_dir(&source, true).unwrap();
    std::fs::write(Path::new(&source).join("CURRENT"), b"MANIFEST-000001\n").unwrap();
    std::fs::write(Path::new(&source).join("000005.sst"), b"sst-payload").unwrap();
    let files = SnapshotFileList::scan(&source).unwrap();

    let mut download_conf = ServerConf::with_hostname("127.0.0.1", download_port);
    download_conf.io_threads = 2;
    download_conf.worker_threads = 4;
    let download_server = RpcServer::new(
        download_conf,
        ReportDownloadService {
            chunk_size: 1024,
            checkpoint_root: download_root.clone(),
        },
    );
    let download_stop = download_server.stop_handle();
    let mut download_listener = RpcServer::run_server(download_server);
    download_listener.wait_startup().await.unwrap();

    let reported = StoredSnapshot {
        meta: SnapshotMetaOf::<Config> {
            last_log_id: Some(LogId::new(
                <LeaderIdOf<Config> as RaftLeaderId>::new(1, 1),
                1,
            )),
            last_membership: StoredMembershipOf::<Config>::default(),
        },
        data: SnapshotData {
            node_id: 2,
            files_data: files,
            ufs_applied: None,
            op_id: 0,
        },
    };

    let entries = || -> std::collections::BTreeSet<std::ffi::OsString> {
        std::fs::read_dir(&checkpoint_root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    };
    let before = entries();

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", raft_port))
        .await
        .unwrap();
    let header = ReportSnapshotRequest { snapshot: reported }
        .encode()
        .unwrap();
    let request = Builder::new_rpc(RaftCode::ReportSnapshot)
        .header(header)
        .build();
    let mut frame = BytesMut::new();
    request.encode(&mut frame).unwrap();
    stream.write_all(&frame).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while entries() == before {
        assert!(
            Instant::now() < deadline,
            "the leader never staged the reported snapshot under {}",
            checkpoint_root
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::timeout(Duration::from_secs(10), report_entered.acquire())
        .await
        .expect("the report state machine operation must be entered")
        .expect("report gate closed")
        .forget();
    assert_eq!(
        limit.global_limit().available_permits(),
        1023,
        "the pending report RPC must hold its global permit"
    );

    // A malformed frame head fails the connection reader: the in-flight report
    // future is dropped while the state machine operation is still pending.
    let mut garbage = [0u8; PROTOCOL_USIZE];
    garbage[4..8].copy_from_slice(&(-1i32).to_be_bytes());
    stream.write_all(&garbage).await.unwrap();
    let _ = stream.shutdown().await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while limit.global_limit().available_permits() != 1024 {
        assert!(
            Instant::now() < deadline,
            "the broken report connection must cancel its pending RPC"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    report_release.add_permits(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    while entries() != before {
        assert!(
            Instant::now() < deadline,
            "the rejected staging directory survived the report connection error: {:?}",
            entries()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    node.shutdown().await.unwrap();
    stop.notify_one();
    listener.wait_stop().await.unwrap();
    download_stop.notify_one();
    download_listener.wait_stop().await.unwrap();
    let _ = FileUtils::delete_path(&download_root, true);
}
