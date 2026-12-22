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

use std::sync::Arc;
use std::time::Duration;

use curvine_config::{JournalConf, RaftPeer};
use curvine_net::net::NetUtils;
use curvine_openraft::log::RocksLogStorage;
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::snapshot::SnapshotDirManager;
use curvine_openraft::state_machine::{KVStateMachine, KvCommand};
use curvine_openraft::{LabGroup, LabNode, LabResponse, RaftNode};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_rpc::handler::LimitConf;
use curvine_runtime::common::{FastHashMap, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::ReadPolicy;

type TestNode = RaftNode<RocksLogStorage, KVStateMachine>;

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
    RaftClientFactory::new(rt, conf.new_client_conf(), group)
        .unwrap()
        .with_source_node_id(source)
}

/// Builds the node and serves its RPCs, but starts no raft task: a member that
/// runs before the founder initializes the group stays a learner.
async fn start_node(peer: &RaftPeer, peers: &[RaftPeer], rt: Arc<Runtime>) -> TestNode {
    let conf = test_conf(peers, peer.id);
    let factory = test_factory(&conf, peers, peer.id, rt);
    let log_storage = RocksLogStorage::new(conf.db_conf(), true)
        .unwrap()
        .with_node_id(peer.id);
    let kv_dir = Utils::test_sub_dir(format!("openraft-three-node-kv-{}", Utils::rand_id()));
    let db = DBEngine::new(DBConf::new(kv_dir), true).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), peer.id);

    let node = RaftNode::build(conf.clone(), log_storage, sm, factory.clone())
        .await
        .unwrap();

    let mut listener = RaftServer::new(
        node.id(),
        node.raft().clone(),
        factory,
        SnapshotDirManager::new(),
        conf,
        LimitConf::new(64, 1024),
    )
    .start();
    listener.wait_startup().await.unwrap();

    node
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
        node.shutdown().await.unwrap();
    }
}
