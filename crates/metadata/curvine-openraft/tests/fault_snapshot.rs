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

use std::sync::Arc;
use std::time::{Duration, Instant};

use curvine_config::{JournalConf, RaftPeer};
use curvine_fault::{FaultRuleBuilder, FaultRuntime};
use curvine_net::net::NetUtils;
use std::path::Path;

use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::rpc::RaftClientFactory;
use curvine_openraft::snapshot::{SnapshotFetcher, StagingCleanup};
use curvine_openraft::state_machine::{KVStateMachine, KvCommand};
use curvine_openraft::{
    Config, Entry, LabGroup, LabNode, LabResponse, LogId, RaftNode, SnapshotData, SnapshotFileList,
};
use curvine_rocksdb::{DBConf, DBEngine};
use curvine_runtime::common::{FastHashMap, Utils};
use curvine_runtime::runtime::Runtime;
use openraft_core::entry::{EntryPayload, RaftEntry};
use openraft_core::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft_core::type_config::alias::LeaderIdOf;
use openraft_core::vote::RaftLeaderId;

const TIMEOUT: Duration = Duration::from_secs(30);

static FAULT_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const RECORDED_POINTS: &[&str] = &[
    "openraft.storage.before_vote",
    "openraft.storage.after_vote",
    "openraft.storage.before_commit",
    "openraft.storage.after_commit",
    "openraft.storage.before_append",
    "openraft.storage.after_append",
    "openraft.snapshot.create.before",
    "openraft.snapshot.create.after_app_snapshot",
    "openraft.snapshot.create.before_log_snapshot",
    "openraft.snapshot.create.after_log_snapshot",
    "openraft.storage.before_save_snapshot",
    "openraft.storage.after_save_snapshot",
    "openraft.snapshot.create.before_compact",
    "openraft.snapshot.create.after_compact",
];

fn test_conf() -> Arc<JournalConf> {
    let dir = Utils::test_sub_dir(format!("openraft-fault-single-{}", Utils::rand_id()));
    let port = NetUtils::hold_available_port();
    Arc::new(JournalConf {
        hostname: "127.0.0.1".to_string(),
        rpc_port: port,
        journal_addrs: vec![RaftPeer::new(1, "127.0.0.1", port)],
        journal_dir: format!("{dir}/journal"),
        openraft_election_timeout_min_ms: 800,
        openraft_election_timeout_max_ms: 1_600,
        openraft_heartbeat_interval_ms: 200,
        openraft_heartbeat_min_interval_ms: 400,
        openraft_max_in_snapshot_log_to_keep: 0,
        ..Default::default()
    })
}

async fn start_node(conf: Arc<JournalConf>) -> RaftNode<RocksLogStorage, KVStateMachine> {
    let mut nodes = FastHashMap::new();
    nodes.insert(1, LabNode::new(conf.hostname.clone(), conf.rpc_port as u32));
    let factory = RaftClientFactory::new(
        Arc::new(Runtime::new("openraft-fault-single", 2, 2)),
        conf.as_ref(),
        LabGroup::new(nodes),
    )
    .unwrap()
    .with_source_node_id(1);
    let log_storage = RocksLogStorage::new(conf.db_conf(), true)
        .unwrap()
        .with_node_id(1);
    let kv_dir = Utils::test_sub_dir(format!("openraft-fault-single-kv-{}", Utils::rand_id()));
    let db = DBEngine::new(DBConf::new(kv_dir), true).unwrap();
    let sm = KVStateMachine::new(db, log_storage.clone(), 1);

    let node = RaftNode::build(conf, log_storage, sm, factory)
        .await
        .unwrap();
    node.start(TIMEOUT).await.unwrap();
    node
}

async fn wait_snapshot(node: &RaftNode<RocksLogStorage, KVStateMachine>) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if node.log_storage().read_snapshot().await.unwrap().is_some() {
            return;
        }
        assert!(Instant::now() < deadline, "snapshot was never stored");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_executed(faults: &FaultRuntime, rule_id: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let status = faults.status();
        if status
            .rules
            .iter()
            .any(|rule| rule.id == rule_id && rule.executions > 0)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fault point rule {rule_id} was never executed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn openraft_storage_and_snapshot_fault_points_fire_and_recover() {
    let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let faults = FaultRuntime::process();
    faults.clear().unwrap();

    for point in RECORDED_POINTS {
        let rule = FaultRuleBuilder::named(*point).record().unwrap();
        faults.configure(format!("record-{point}"), rule).unwrap();
    }

    let conf = test_conf();
    let node = start_node(conf).await;

    let response = node
        .raft()
        .client_write(KvCommand::set("k1", "v1").encode())
        .await
        .unwrap();
    assert_eq!(response.data, LabResponse::Applied);

    node.trigger_snapshot().await.unwrap();
    wait_snapshot(&node).await;
    wait_executed(
        &faults,
        "record-openraft.snapshot.create.after_compact",
        TIMEOUT,
    )
    .await;

    for point in RECORDED_POINTS {
        let rule_id = format!("record-{point}");
        let status = faults.status();
        let rule = status
            .rules
            .iter()
            .find(|rule| rule.id == rule_id)
            .unwrap_or_else(|| panic!("missing rule {rule_id}"));
        assert!(
            rule.executions > 0,
            "fault point {point} was not evaluated (rule {rule_id})"
        );
    }

    // A delayed append must be observable without breaking the write path.
    faults.clear().unwrap();
    let rule = FaultRuleBuilder::named("openraft.storage.before_append")
        .times(1)
        .unwrap()
        .delay(120)
        .unwrap();
    faults.configure("delay-append-once", rule).unwrap();
    let start = Instant::now();
    let response = node
        .raft()
        .client_write(KvCommand::set("k2", "v2").encode())
        .await
        .unwrap();
    assert_eq!(response.data, LabResponse::Applied);
    assert!(
        start.elapsed() >= Duration::from_millis(100),
        "delayed append did not pause the write path"
    );
    wait_executed(&faults, "delay-append-once", Duration::from_secs(5)).await;

    faults.clear().unwrap();
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncate_and_fetch_fault_points_fire_and_recover() {
    let _guard = FAULT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let faults = FaultRuntime::process();
    faults.clear().unwrap();

    for point in [
        "openraft.storage.before_truncate",
        "openraft.storage.after_truncate",
    ] {
        let rule = FaultRuleBuilder::named(point).record().unwrap();
        faults.configure(format!("record-{point}"), rule).unwrap();
    }

    let log_dir = Utils::test_sub_dir(format!("openraft-fault-truncate-{}", Utils::rand_id()));
    let mut store = RocksLogStorage::new(DBConf::new(log_dir.as_str()), true).unwrap();
    let entries: Vec<Entry> = (1..=6).map(blank_entry).collect();
    store.append(entries, IOFlushed::noop()).await.unwrap();
    let cut = log_id_at(4);
    store.truncate_after(Some(cut)).await.unwrap();

    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, Some(cut));
    let kept = store.try_get_log_entries(1..=4).await.unwrap();
    assert_eq!(kept.len(), 4);
    wait_executed(&faults, "record-openraft.storage.before_truncate", TIMEOUT).await;
    wait_executed(&faults, "record-openraft.storage.after_truncate", TIMEOUT).await;

    faults.clear().unwrap();
    for point in [
        "openraft.snapshot.install.before_fetch",
        "openraft.snapshot.install.after_fetch",
    ] {
        let rule = FaultRuleBuilder::named(point).record().unwrap();
        faults.configure(format!("record-{point}"), rule).unwrap();
    }

    let conf = test_conf();
    let checkpoint_root = conf.db_conf().checkpoint_dir;
    let snap_dir = conf.get_checkpoint_path(1);
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(Path::new(&snap_dir).join("000001.sst"), b"payload").unwrap();
    let data = SnapshotData {
        node_id: 1,
        files_data: SnapshotFileList::scan(&snap_dir).unwrap(),
        ufs_applied: None,
        op_id: 7,
    };
    let group = {
        let mut nodes = FastHashMap::new();
        nodes.insert(1, LabNode::new(conf.hostname.clone(), conf.rpc_port as u32));
        LabGroup::new(nodes)
    };
    let factory = RaftClientFactory::new(
        Arc::new(Runtime::new("openraft-fault-fetch", 2, 2)),
        conf.as_ref(),
        group,
    )
    .unwrap()
    .with_source_node_id(1);
    let fetched = SnapshotFetcher::new(
        1,
        &conf,
        factory.clone(),
        data.clone(),
        &checkpoint_root,
        StagingCleanup::new(),
    )
    .unwrap()
    .fetch()
    .await
    .unwrap();
    assert_eq!(fetched.data, data);
    wait_executed(
        &faults,
        "record-openraft.snapshot.install.before_fetch",
        TIMEOUT,
    )
    .await;
    wait_executed(
        &faults,
        "record-openraft.snapshot.install.after_fetch",
        TIMEOUT,
    )
    .await;

    faults.clear().unwrap();
    let rule = FaultRuleBuilder::named("openraft.snapshot.install.before_fetch")
        .times(1)
        .unwrap()
        .return_error("injected fetch failure")
        .unwrap();
    faults.configure("fail-before-fetch", rule).unwrap();
    let err = SnapshotFetcher::new(
        1,
        &conf,
        factory,
        data,
        &checkpoint_root,
        StagingCleanup::new(),
    )
    .unwrap()
    .fetch()
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("injected fetch failure"),
        "unexpected error: {err}"
    );
    wait_executed(&faults, "fail-before-fetch", Duration::from_secs(5)).await;

    faults.clear().unwrap();
}

fn log_id_at(index: u64) -> LogId {
    LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(1, 1), index)
}

fn blank_entry(index: u64) -> Entry {
    <Entry as RaftEntry>::new(log_id_at(index), EntryPayload::Blank)
}
