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

use tokio::sync::Notify;

use curvine_config::JournalConf;
use curvine_openraft::log::RocksLogStorage;
use curvine_openraft::rpc::RaftClientFactory;
use curvine_openraft::state_machine::{KVStateMachine, KvCommand};
use curvine_openraft::{LabGroup, LabNode, LabResponse, RaftNode};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_runtime::common::{FastHashMap, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::storage::{RaftLogReader, RaftLogStorage};
use openraft_core::ReadPolicy;

/// A group of one: the factory is never asked for a client.
fn test_factory(conf: &JournalConf) -> RaftClientFactory {
    let mut nodes = FastHashMap::new();
    nodes.insert(1, LabNode::new(conf.hostname.clone(), conf.rpc_port as u32));
    let group = LabGroup::new(nodes);
    let rt = Arc::new(Runtime::new("openraft-single-node", 2, 2));
    RaftClientFactory::new(rt, conf, group)
        .unwrap()
        .with_source_node_id(1)
}

fn test_conf() -> Arc<JournalConf> {
    let dir = Utils::test_sub_dir(format!("openraft-single-{}", Utils::rand_id()));
    Arc::new(JournalConf {
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 1_000,
        openraft_election_timeout_max_ms: 2_000,
        openraft_heartbeat_interval_ms: 250,
        openraft_heartbeat_min_interval_ms: 500,
        ..Default::default()
    })
}

async fn start_node_with(
    conf: Arc<JournalConf>,
    kv_dir: String,
    format: bool,
) -> RaftNode<RocksLogStorage, KVStateMachine> {
    let factory = test_factory(&conf);
    let log_storage = RocksLogStorage::new(conf.db_conf(), format)
        .unwrap()
        .with_node_id(1);
    let db = DBEngine::new(DBConf::new(kv_dir), format).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), 1);

    let node = RaftNode::build(conf, log_storage, sm, factory)
        .await
        .unwrap();
    node.start(Duration::from_secs(10)).await.unwrap();
    node
}

async fn start_node() -> RaftNode<RocksLogStorage, KVStateMachine> {
    let conf = test_conf();
    let kv_dir = Utils::test_sub_dir(format!("openraft-single-kv-{}", Utils::rand_id()));
    start_node_with(conf, kv_dir, true).await
}

async fn read(node: &RaftNode<RocksLogStorage, KVStateMachine>, key: &str) -> Option<Vec<u8>> {
    let key = key.to_string();
    node.with_state_machine(move |sm| Box::pin(async move { sm.get(&key) }))
        .await
        .unwrap()
        .unwrap()
}

/// Authorize on the (single) node, wait for its own apply barrier, then read.
async fn linearizable_read(
    node: &RaftNode<RocksLogStorage, KVStateMachine>,
    key: &str,
) -> Option<Vec<u8>> {
    let auth = node
        .authorize_read(ReadPolicy::ReadIndex, Duration::from_secs(5))
        .await
        .unwrap();
    node.wait_read_ready(auth, Duration::from_secs(5))
        .await
        .unwrap();
    read(node, key).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_write_reports_commit_before_completion() {
    let node = start_node().await;

    let handle = node
        .submit_write(KvCommand::set("k1", "v1").encode())
        .await
        .unwrap();
    let (log_id, complete) = handle.wait_commit().await.unwrap();
    assert!(log_id.index > 0);
    assert_eq!(complete.wait().await.unwrap(), LabResponse::Applied);
    assert_eq!(read(&node, "k1").await, Some(b"v1".to_vec()));

    let handle = node
        .submit_write(KvCommand::delete("k1").encode())
        .await
        .unwrap();
    let response = handle.wait_complete().await.unwrap();
    assert_eq!(response, LabResponse::Applied);
    assert_eq!(read(&node, "k1").await, None);

    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_node_recovers_committed_state_and_accepts_writes() {
    let conf = test_conf();
    let kv_dir = Utils::test_sub_dir(format!("openraft-single-kv-{}", Utils::rand_id()));
    let (original_vote, original_committed, original_tail, original_index) = {
        let node = start_node_with(conf.clone(), kv_dir.clone(), true).await;
        let response = node
            .client_write(KvCommand::set("k1", "v1").encode())
            .await
            .unwrap();
        assert_eq!(response, LabResponse::Applied);
        let mut log_storage = node.log_storage().clone();
        let state = log_storage.get_log_state().await.unwrap();
        let vote = log_storage.read_vote().await.unwrap();
        let committed = log_storage.read_committed().await.unwrap();
        let tail = state
            .last_log_id
            .expect("the applied write must leave a log tail");
        assert!(vote.is_some(), "the elected leader must persist its vote");
        assert_eq!(
            committed,
            Some(tail),
            "the committed log id must reach the log tail"
        );
        node.shutdown().await.unwrap();
        (vote, committed, tail, tail.index)
    };

    {
        // The state machine worker can briefly retain a log-reader clone after
        // RaftCore exits, so wait for the RocksDB lock before reopening it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut reopened = loop {
            match RocksLogStorage::new(conf.db_conf(), false) {
                Ok(store) => break store,
                Err(err)
                    if err.to_string().contains("lock hold")
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(err) => panic!("failed to reopen journal: {err}"),
            }
        };
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(
            state.last_log_id,
            Some(original_tail),
            "reopened journal must keep its log tail"
        );
        assert_eq!(
            reopened.read_vote().await.unwrap(),
            original_vote,
            "reopened journal must keep its vote"
        );
        assert_eq!(
            reopened.read_committed().await.unwrap(),
            original_committed,
            "reopened journal must keep its committed position"
        );
        let entries = reopened
            .try_get_log_entries(1..=original_index)
            .await
            .unwrap();
        assert_eq!(
            entries.len() as u64,
            original_index,
            "reopened journal must retain every committed entry"
        );
    }

    let node = start_node_with(conf, kv_dir, false).await;
    assert_eq!(linearizable_read(&node, "k1").await, Some(b"v1".to_vec()));
    let response = node
        .client_write(KvCommand::set("k2", "v2").encode())
        .await
        .unwrap();
    assert_eq!(response, LabResponse::Applied);
    assert_eq!(linearizable_read(&node, "k2").await, Some(b"v2".to_vec()));
    let mut log_storage = node.log_storage().clone();
    let state = log_storage.get_log_state().await.unwrap();
    assert!(
        state
            .last_log_id
            .is_some_and(|tail| tail.index > original_index),
        "next write must advance beyond original log index {original_index}: {:?}",
        state.last_log_id
    );

    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_node_applies_writes_and_serves_reads() {
    let node = start_node().await;

    let response = node
        .client_write(KvCommand::set("k1", "v1").encode())
        .await
        .unwrap();
    assert_eq!(response, LabResponse::Applied);
    assert_eq!(linearizable_read(&node, "k1").await, Some(b"v1".to_vec()));

    let response = node
        .client_write(KvCommand::delete("k1").encode())
        .await
        .unwrap();
    assert_eq!(response, LabResponse::Applied);
    assert_eq!(linearizable_read(&node, "k1").await, None);

    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authorize_read_bounds_its_wait_while_raft_core_is_busy() {
    let base = test_conf();
    let conf = Arc::new(JournalConf {
        openraft_state_machine_channel_size: 1,
        ..base.as_ref().clone()
    });
    let kv_dir = Utils::test_sub_dir(format!("openraft-single-kv-{}", Utils::rand_id()));
    let node = start_node_with(conf, kv_dir, true).await;

    // Drain startup entries so the single state-machine command slot is free.
    let response = node
        .client_write(KvCommand::set("warmup", "w").encode())
        .await
        .unwrap();
    assert_eq!(response, LabResponse::Applied);

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let blocker = {
        let raft = node.raft().clone();
        let entered = entered.clone();
        let release = release.clone();
        tokio::spawn(async move {
            let _ = raft
                .with_state_machine(move |_sm| {
                    Box::pin(async move {
                        entered.notify_one();
                        release.notified().await;
                    })
                })
                .await;
        })
    };
    entered.notified().await;

    // With the worker blocked, occupy the single command slot so RaftCore
    // blocks handing the next apply command to the worker.
    node.raft()
        .external_state_machine_request(|_sm| Box::pin(async {}))
        .await
        .unwrap();

    let write = {
        let raft = node.raft().clone();
        tokio::spawn(async move { raft.client_write(KvCommand::set("k1", "v1").encode()).await })
    };

    let wait = Duration::from_millis(150);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let started = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            node.authorize_read(ReadPolicy::ReadIndex, wait),
        )
        .await;
        let elapsed = started.elapsed();
        assert!(
            outcome.is_ok(),
            "authorize_read ignored its wait bound while RaftCore was busy"
        );
        match outcome.unwrap() {
            Ok(_) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "RaftCore never blocked on the full state-machine channel"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => {
                assert!(
                    error.to_string().contains("not ready within"),
                    "unexpected error: {error}"
                );
                assert!(
                    elapsed >= wait && elapsed < Duration::from_secs(2),
                    "unexpected authorization wait: {elapsed:?}"
                );
                break;
            }
        }
    }

    release.notify_one();
    let _ = blocker.await;
    let _ = write.await;
    node.shutdown().await.unwrap();
}
