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

#![cfg(feature = "fault-injection")]

use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, Instant};

use curvine_config::{JournalConf, RaftPeer};
use curvine_fault::{FaultRuleBuilder, FaultRuntime};
use curvine_net::net::NetUtils;
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::rpc::{RaftClientFactory, RaftCode, RaftServer};
use curvine_openraft::state_machine::{KVStateMachine, KvCommand};
use curvine_openraft::{LabGroup, LabNode, LabResponse, RaftNode, StoredSnapshot};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_rpc::handler::LimitConf;
use curvine_rpc::server::ServerStateListener;
use curvine_runtime::common::{FastHashMap, FileUtils, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::type_config::async_runtime::WatchReceiver;
use openraft_core::ReadPolicy;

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

static FAULT_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn lock_fault_tests() -> std::sync::MutexGuard<'static, ()> {
    FAULT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn test_peers() -> Vec<RaftPeer> {
    (1..=3)
        .map(|id| RaftPeer::new(id, "127.0.0.1", NetUtils::hold_available_port()))
        .collect()
}

fn test_conf(peers: &[RaftPeer], id: u64) -> Arc<JournalConf> {
    let peer = peers.iter().find(|peer| peer.id == id).unwrap();
    let dir = Utils::test_sub_dir(format!("openraft-fault-chaos-{}-{}", id, Utils::rand_id()));
    Arc::new(JournalConf {
        hostname: peer.hostname.clone(),
        rpc_port: peer.port,
        journal_addrs: peers.to_vec(),
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 800,
        openraft_election_timeout_max_ms: 1_600,
        openraft_heartbeat_interval_ms: 200,
        openraft_heartbeat_min_interval_ms: 400,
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

async fn start_node(peer: &RaftPeer, peers: &[RaftPeer], rt: Arc<Runtime>) -> TestNode {
    let conf = test_conf(peers, peer.id);
    let factory = test_factory(&conf, peers, peer.id, rt);
    let log_storage = RocksLogStorage::new(conf.db_conf(), true)
        .unwrap()
        .with_node_id(peer.id);
    let kv_dir = Utils::test_sub_dir(format!("openraft-fault-chaos-kv-{}", Utils::rand_id()));
    let kv_conf = DBConf::new(kv_dir);
    let checkpoint_root = kv_conf.checkpoint_dir.clone();
    let db = DBEngine::new(kv_conf, true).unwrap();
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

async fn read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let key = key.to_string();
    node.with_state_machine(move |sm| Box::pin(async move { sm.get(&key) }))
        .await
        .unwrap()
        .unwrap()
}

async fn write(node: &TestNode, command: KvCommand) {
    let response = node.raft().client_write(command.encode()).await.unwrap();
    assert_eq!(response.data, LabResponse::Applied);
}

async fn leader_read(node: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = node
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    node.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(node, key).await
}

async fn follower_read(leader: &TestNode, follower: &TestNode, key: &str) -> Option<Vec<u8>> {
    let auth = leader
        .authorize_read(ReadPolicy::ReadIndex, TIMEOUT)
        .await
        .unwrap();
    follower.wait_read_ready(auth, TIMEOUT).await.unwrap();
    read(follower, key).await
}

async fn wait_rule_executed(faults: &FaultRuntime, rule_id: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let executed = faults
            .status()
            .rules
            .into_iter()
            .find(|rule| rule.id == rule_id)
            .is_some_and(|rule| rule.executions > 0);
        if executed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fault rule {rule_id} was never executed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn drop_link(faults: &FaultRuntime, source: u64, target: u64, message: &str) {
    let rule = FaultRuleBuilder::named("openraft.network.before_send")
        .matches("source", source as i64)
        .unwrap()
        .matches("target", target as i64)
        .unwrap()
        .return_error(message)
        .unwrap();
    faults
        .configure(format!("drop-{source}-{target}-{}", Utils::rand_id()), rule)
        .unwrap();
}

async fn wait_leader_not(nodes: &[TestNode], old: u64, timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    loop {
        for node in nodes.iter().filter(|node| node.id() != old) {
            if let Some(id) = node.raft().current_leader().await {
                if id != old && nodes.iter().any(|node| node.id() == id) {
                    return id;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "majority never elected a leader other than {old}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_all_see_leader(nodes: &[TestNode], leader: u64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let mut all = true;
        for node in nodes {
            if node.raft().current_leader().await != Some(leader) {
                all = false;
                break;
            }
        }
        if all {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "not all nodes converged on leader {leader}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_snapshot(node: &TestNode, min_index: u64, timeout: Duration) -> StoredSnapshot {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(snapshot) = node.log_storage().read_snapshot().await.unwrap() {
            if snapshot.index() >= min_index {
                return snapshot;
            }
        }
        assert!(
            Instant::now() < deadline,
            "node {} did not persist snapshot index >= {}",
            node.id(),
            min_index
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn checkpoint_entry_count(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).unwrap().count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn openraft_network_faults_keep_quorum_and_fail_over() {
    let _guard = lock_fault_tests();
    let faults = FaultRuntime::process();
    faults.clear().unwrap();
    let after_send_rule = FaultRuleBuilder::named("openraft.network.after_send")
        .record()
        .unwrap();
    faults
        .configure("record-openraft.network.after_send", after_send_rule)
        .unwrap();

    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-fault-chaos", 2, 2));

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
    let after_send = faults
        .status()
        .rules
        .into_iter()
        .find(|rule| rule.id == "record-openraft.network.after_send")
        .expect("after_send rule must be installed");
    assert!(
        after_send.executions > 0,
        "openraft.network.after_send was never executed"
    );

    // One-way loss of AppendEntries responses from a follower to the leader:
    // the leader still commits through the other follower, and the follower
    // keeps applying entries it receives from the leader even though its
    // replies never reach the leader.
    let follower_id = nodes
        .iter()
        .find(|node| node.id() != leader_id)
        .unwrap()
        .id();
    let response_loss_id = format!(
        "drop-response-{leader_id}-{follower_id}-{}",
        Utils::rand_id()
    );
    let response_loss = FaultRuleBuilder::named("openraft.network.after_send")
        .matches("source", leader_id as i64)
        .unwrap()
        .matches("target", follower_id as i64)
        .unwrap()
        .matches("code", RaftCode::AppendEntries as i8 as i64)
        .unwrap()
        .return_error("follower reply lost")
        .unwrap();
    faults.configure(&response_loss_id, response_loss).unwrap();
    write(leader, KvCommand::set("k2", "v2")).await;
    wait_rule_executed(faults, &response_loss_id, TIMEOUT).await;
    assert_eq!(leader_read(leader, "k2").await, Some(b"v2".to_vec()));
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(
            follower_read(leader, follower, "k2").await,
            Some(b"v2".to_vec())
        );
    }
    faults.clear().unwrap();

    // Isolate the leader in both directions. The two remaining members form a
    // quorum, elect a new leader, and keep serving linearizable reads/writes.
    let others: Vec<u64> = nodes
        .iter()
        .filter(|node| node.id() != leader_id)
        .map(|node| node.id())
        .collect();
    for other in &others {
        drop_link(faults, leader_id, *other, "leader partitioned");
        drop_link(faults, *other, leader_id, "leader partitioned");
    }
    let new_leader_id = wait_leader_not(&nodes, leader_id, TIMEOUT).await;
    assert_ne!(new_leader_id, leader_id);
    let new_leader = nodes
        .iter()
        .find(|node| node.id() == new_leader_id)
        .unwrap();
    new_leader.wait_leader_ready(TIMEOUT).await.unwrap();

    write(new_leader, KvCommand::set("k3", "v3")).await;
    assert_eq!(leader_read(new_leader, "k3").await, Some(b"v3".to_vec()));
    assert_eq!(leader_read(new_leader, "k1").await, Some(b"v1".to_vec()));
    assert_eq!(leader_read(new_leader, "k2").await, Some(b"v2".to_vec()));

    // The isolated old leader cannot establish a read quorum or commit writes.
    let isolated_read = tokio::time::timeout(
        Duration::from_secs(2),
        leader.authorize_read(ReadPolicy::ReadIndex, Duration::from_millis(500)),
    )
    .await;
    match isolated_read {
        Err(_) | Ok(Err(_)) => {}
        Ok(Ok(_)) => panic!("isolated old leader must not authorize a read"),
    }
    let isolated_write = tokio::time::timeout(
        Duration::from_secs(2),
        leader
            .raft()
            .client_write(KvCommand::set("minority", "lost").encode()),
    )
    .await;
    match isolated_write {
        Err(_) | Ok(Err(_)) => {}
        Ok(Ok(_)) => panic!("isolated old leader must not commit a write"),
    }

    // Heal the partition. The old leader steps down and catches up onto the
    // new leader's log; all three members then serve the same linearizable view.
    faults.clear().unwrap();
    wait_all_see_leader(&nodes, new_leader_id, TIMEOUT).await;
    write(new_leader, KvCommand::set("k4", "v4")).await;
    assert_eq!(leader_read(new_leader, "k4").await, Some(b"v4".to_vec()));
    for follower in &nodes {
        if follower.id() == new_leader_id {
            continue;
        }
        assert_eq!(
            follower_read(new_leader, follower, "k1").await,
            Some(b"v1".to_vec())
        );
        assert_eq!(
            follower_read(new_leader, follower, "k2").await,
            Some(b"v2".to_vec())
        );
        assert_eq!(
            follower_read(new_leader, follower, "k3").await,
            Some(b"v3".to_vec())
        );
        assert_eq!(
            follower_read(new_leader, follower, "k4").await,
            Some(b"v4".to_vec())
        );
    }

    faults.clear().unwrap();
    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pre_vote_keeps_an_isolated_follower_from_disrupting_the_leader() {
    let _guard = lock_fault_tests();
    let faults = FaultRuntime::process();
    faults.clear().unwrap();

    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-fault-chaos", 2, 2));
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
    assert_eq!(leader_read(leader, "k1").await, Some(b"v1".to_vec()));
    let initial_term = {
        let metrics = leader.raft().metrics();
        let metrics = metrics.borrow_watched();
        metrics.current_term
    };

    let isolated_id = nodes
        .iter()
        .map(|node| node.id())
        .find(|id| *id != leader_id)
        .unwrap();
    let isolated = nodes.iter().find(|node| node.id() == isolated_id).unwrap();
    for node in nodes.iter().filter(|node| node.id() != isolated_id) {
        drop_link(
            faults,
            isolated_id,
            node.id(),
            "isolated follower cannot ask",
        );
        drop_link(
            faults,
            node.id(),
            isolated_id,
            "isolated follower hears nothing",
        );
    }
    let prevote_rule = FaultRuleBuilder::named("openraft.network.before_send")
        .matches("source", isolated_id as i64)
        .unwrap()
        .matches("code", RaftCode::PreVote as i8 as i64)
        .unwrap()
        .record()
        .unwrap();
    faults.configure("a-record-prevote", prevote_rule).unwrap();
    wait_rule_executed(faults, "a-record-prevote", TIMEOUT).await;

    assert_eq!(
        isolated.raft().metrics().borrow_watched().current_term,
        initial_term,
        "pre-vote must not advance the isolated follower's term"
    );
    assert_eq!(leader.raft().current_leader().await, Some(leader_id));
    write(leader, KvCommand::set("k2", "v2")).await;
    assert_eq!(leader_read(leader, "k2").await, Some(b"v2".to_vec()));

    faults.clear().unwrap();
    wait_all_see_leader(&nodes, leader_id, TIMEOUT).await;
    write(leader, KvCommand::set("k3", "v3")).await;
    for follower in nodes.iter().filter(|node| node.id() != leader_id) {
        assert_eq!(
            follower_read(leader, follower, "k2").await,
            Some(b"v2".to_vec())
        );
        assert_eq!(
            follower_read(leader, follower, "k3").await,
            Some(b"v3".to_vec())
        );
    }

    faults.clear().unwrap();
    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_save_failure_after_metadata_write_keeps_the_selected_staging_dir() {
    let _guard = lock_fault_tests();
    let faults = FaultRuntime::process();
    faults.clear().unwrap();

    let peers = test_peers();
    let rt = Arc::new(Runtime::new("openraft-fault-chaos", 2, 2));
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

    write(leader, KvCommand::set("k2", "v2")).await;
    let follower = nodes.iter().find(|node| node.id() != leader_id).unwrap();
    assert_eq!(
        follower_read(leader, follower, "k2").await,
        Some(b"v2".to_vec())
    );
    follower.trigger_snapshot().await.unwrap();
    let newer = wait_for_snapshot(follower, snapshot.index() + 1, TIMEOUT).await;
    assert_eq!(newer.index(), snapshot.index() + 1);

    let checkpoint_root = std::path::Path::new(&snapshot.data.files_data.dir)
        .parent()
        .unwrap()
        .to_path_buf();
    let before = checkpoint_entry_count(&checkpoint_root);

    let rule = FaultRuleBuilder::named("openraft.storage.after_save_snapshot")
        .matches("node", leader_id as i64)
        .unwrap()
        .matches("snapshot_id", newer.index() as i64)
        .unwrap()
        .times(1)
        .unwrap()
        .return_error("snapshot metadata saved before the report failed")
        .unwrap();
    faults.configure("fail-after-save-snapshot", rule).unwrap();

    let reporter_conf = test_conf(&peers, follower.id());
    let reporter = test_factory(&reporter_conf, &peers, follower.id(), rt.clone());
    let err = reporter
        .client(leader_id)
        .report_snapshot(&newer)
        .await
        .expect_err("the injected failure must fail the snapshot report");
    assert!(
        err.to_string()
            .contains("snapshot metadata saved before the report failed"),
        "unexpected error: {err}"
    );
    wait_rule_executed(faults, "fail-after-save-snapshot", Duration::from_secs(5)).await;

    let selected = leader.log_storage().read_snapshot().await.unwrap().unwrap();
    assert_eq!(selected.index(), newer.index());
    assert_eq!(selected.data.node_id, leader_id);
    assert_ne!(
        selected.data.files_data.dir, newer.data.files_data.dir,
        "the leader must select its locally downloaded staging copy"
    );
    assert!(
        FileUtils::exists(&selected.data.files_data.dir),
        "a staging directory selected before the failure must be preserved"
    );
    for file in &selected.data.files_data.files {
        let path = std::path::Path::new(&selected.data.files_data.dir).join(&file.path);
        assert!(
            path.exists(),
            "staging file {} must survive the failed report",
            path.display()
        );
    }
    assert_eq!(
        checkpoint_entry_count(&checkpoint_root),
        before + 1,
        "the failed report must keep only its selected staging directory"
    );

    faults.clear().unwrap();
    for node in nodes {
        node.shutdown().await;
    }
}
