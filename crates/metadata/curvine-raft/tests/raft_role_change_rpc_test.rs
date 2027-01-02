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

//! A three-node in-process raft cluster over real RPC sockets.
//!
//! Reproduces issue #1930: a leader promotion whose role change waits behind
//! a slow apply used to park the raft driver loop, so the new leader stopped
//! ticking and was voted out right after winning the election. The gated app
//! store below parks `role_change(Leader)` once armed, which is the same
//! observable state as a promotion queued behind a long journal apply. The
//! cluster must keep its term stable while the promotion is parked, publish
//! the leadership only after the store acks, and keep serving proposals.

use curvine_raft::conf::JournalConf;
use curvine_raft::proto::raft::{AppliedIndex, FsmState, SnapshotData};
use curvine_raft::raft::storage::{AppStorage, ApplyMsg, LogStorage, MemLogStorage};
use curvine_raft::raft::{RaftClient, RaftJournal, RaftPeer, RaftResult, RoleMonitor, RoleState};
use curvine_raft::utils::SerdeUtils;
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::RpcRuntime;
use raft::eraftpb::{ConfState, EntryType};
use raft::{StateRole, Storage};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const NODES: u64 = 3;
const TICK_MS: u64 = 50;
const ELECTION_TICKS: usize = 10;
const HEARTBEAT_TICKS: usize = 2;

/// Parked-role window: several election timeouts. A driver that stops ticking
/// is voted out within one.
const PARK_WINDOW: Duration = Duration::from_secs(3);

/// An app store that records applied entries and role transitions, and parks
/// a leader promotion while armed.
#[derive(Clone)]
struct GatedApp {
    map: Arc<Mutex<Vec<(String, String)>>>,
    fsm: Arc<Mutex<FsmState>>,
    roles: Arc<Mutex<Vec<StateRole>>>,
    arm: Arc<AtomicBool>,
    release: watch::Sender<u64>,
}

impl GatedApp {
    fn new() -> Self {
        let (release, _observed) = watch::channel(0);
        Self {
            map: Arc::new(Mutex::new(vec![])),
            fsm: Arc::new(Mutex::new(FsmState::default())),
            roles: Arc::new(Mutex::new(vec![])),
            arm: Arc::new(AtomicBool::new(false)),
            release,
        }
    }

    fn roles(&self) -> Vec<StateRole> {
        self.roles.lock().unwrap().clone()
    }

    fn release(&self) {
        self.release.send(self.roles().len() as u64).unwrap();
    }

    fn values(&self) -> Vec<(String, String)> {
        self.map.lock().unwrap().clone()
    }
}

impl AppStorage for GatedApp {
    async fn apply(&self, _wait: bool, msg: ApplyMsg) -> RaftResult<()> {
        if matches!(msg, ApplyMsg::Scan(_)) {
            return Ok(());
        }
        let (entry, ack) = msg.into_entry_with_ack()?;
        let result = (|| -> RaftResult<()> {
            if entry.get_entry_type() == EntryType::EntryNormal && !entry.data.is_empty() {
                let pair: (String, String) = SerdeUtils::deserialize(&entry.data)?;
                self.map.lock().unwrap().push(pair);
            }
            self.fsm.lock().unwrap().applied = AppliedIndex {
                term: entry.term,
                index: entry.index,
                op_id: 0,
                rpc_id: 0,
            };
            Ok(())
        })();
        if let Some(tx) = ack {
            let _ = tx.send(result);
            Ok(())
        } else {
            result
        }
    }

    fn get_fsm_state(&self) -> FsmState {
        self.fsm.lock().unwrap().clone()
    }

    async fn reset(&self) -> RaftResult<()> {
        self.map.lock().unwrap().clear();
        *self.fsm.lock().unwrap() = FsmState::default();
        Ok(())
    }

    async fn role_change(&self, role: StateRole) -> RaftResult<()> {
        let ordinal = {
            let mut roles = self.roles.lock().unwrap();
            roles.push(role);
            roles.len() as u64
        };
        // The single gate stands in for the apply worker being busy when the
        // promotion is issued: the store acks only when the test says so.
        if role == StateRole::Leader && self.arm.load(Ordering::SeqCst) {
            let mut released = self.release.subscribe();
            while *released.borrow() < ordinal {
                let _ = released.changed().await;
            }
        }
        Ok(())
    }

    async fn create_snapshot(&self) -> RaftResult<SnapshotData> {
        Ok(SnapshotData {
            snapshot_id: self.get_fsm_state().applied.index,
            node_id: 0,
            create_time: 0,
            bytes_data: None,
            files_data: None,
            fsm_state: self.get_fsm_state(),
        })
    }

    async fn apply_snapshot(&self, snapshot: SnapshotData) -> RaftResult<()> {
        *self.fsm.lock().unwrap() = snapshot.fsm_state;
        Ok(())
    }

    fn snapshot_dir(&self, _snapshot_id: u64) -> RaftResult<String> {
        Err("snapshots are not used by this test".to_string().into())
    }
}

fn node_conf(index: u64, ports: &[u16; NODES as usize], root: &std::path::Path) -> JournalConf {
    JournalConf {
        hostname: "127.0.0.1".to_string(),
        rpc_port: ports[(index - 1) as usize],
        journal_addrs: (1..=NODES)
            .map(|id| RaftPeer::new(id, "127.0.0.1", ports[(id - 1) as usize]))
            .collect(),
        journal_dir: root.join(format!("journal-{index}")).display().to_string(),
        raft_tick_interval_ms: TICK_MS,
        raft_election_tick: ELECTION_TICKS,
        raft_heartbeat_tick: HEARTBEAT_TICKS,
        raft_min_election_ticks: ELECTION_TICKS,
        raft_max_election_ticks: 2 * ELECTION_TICKS,
        snapshot_entries: 0,
        ..Default::default()
    }
}

fn entry(value: &str) -> Vec<u8> {
    SerdeUtils::serialize(&(format!("k{value}"), format!("v{value}"))).unwrap()
}

fn poll_until<T>(what: &str, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {what}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Hold ports against TOCTOU: `RpcServer::run` takes over the held listener.
fn hold_ports() -> [u16; NODES as usize] {
    let mut ports = [0u16; NODES as usize];
    for port in ports.iter_mut() {
        *port = curvine_net::net::NetUtils::hold_available_port();
    }
    ports
}

fn release_ports(ports: &[u16; NODES as usize]) {
    for port in ports {
        let _ = curvine_net::net::NetUtils::take_held_listener(*port);
    }
}

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("raft-role-change-{}", Utils::rand_str(8)));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn parked_promotion_keeps_heartbeats_and_leadership() {
    curvine_runtime::common::Logger::default();
    let dir = TestDir::new();
    let ports = hold_ports();
    let rt = JournalConf::default().create_runtime();

    let mut apps = vec![];
    let mut logs = vec![];
    let mut ctls = vec![];
    for index in 1..=NODES {
        let conf = node_conf(index, &ports, &dir.0);
        let app = GatedApp::new();
        let log = MemLogStorage::new();
        // A fresh in-memory log store has an empty conf state; register the
        // voters so raft-rs actually campaigns instead of sitting with an
        // empty configuration.
        log.set_conf_state(&ConfState {
            voters: (1..=NODES).collect(),
            ..Default::default()
        })
        .unwrap();
        let monitor = RoleMonitor::new();

        let journal = RaftJournal::new(rt.clone(), log.clone(), app.clone(), conf.clone(), monitor);
        let ctl = journal.new_state_ctl();
        rt.block_on(journal.run_candidate()).unwrap();

        apps.push(app);
        logs.push(log);
        ctls.push(ctl);
    }

    let client = RaftClient::from_conf(rt.clone(), &node_conf(1, &ports, &dir.0));

    // Elect the first leader and prove the pipeline with a committed entry.
    let leader = poll_until(
        "the first leader to publish",
        Duration::from_secs(30),
        || (0..NODES as usize).find(|i| ctls[*i].state::<RoleState>() == RoleState::Leader),
    );
    rt.block_on(client.send_propose(entry("one"))).unwrap();
    poll_until(
        "the committed entry to apply on the leader",
        Duration::from_secs(5),
        || {
            apps[leader]
                .values()
                .iter()
                .any(|(k, _)| k == "kone")
                .then_some(())
        },
    );

    // Arm the gate, then stop the leader: the successor's promotion is now
    // parked behind the gated store.
    for app in &apps {
        app.arm.store(true, Ordering::SeqCst);
    }
    ctls[leader].set_state(RoleState::Exit);

    let successor = poll_until(
        "a follower to win the election and reach its role change",
        Duration::from_secs(15),
        || {
            (0..NODES as usize)
                .filter(|i| *i != leader)
                .find(|i| apps[*i].roles().last() == Some(&StateRole::Leader))
        },
    );

    // While the promotion is parked the driver must keep ticking: the
    // followers receive heartbeats and never campaign again, so the term
    // stays put for several election timeouts.
    let election_term = (0..NODES as usize)
        .filter(|i| *i != leader)
        .map(|i| logs[i].initial_state().unwrap().hard_state.term)
        .max()
        .unwrap();
    let deadline = Instant::now() + PARK_WINDOW;
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(250));
        for (i, log) in logs.iter().enumerate() {
            if i == leader {
                continue;
            }
            let term = log.initial_state().unwrap().hard_state.term;
            assert_eq!(
                term, election_term,
                "node {i} changed term {election_term} -> {term}: the parked promotion must not cause a re-election"
            );
        }
        assert_ne!(
            ctls[successor].state::<RoleState>(),
            RoleState::Leader,
            "leadership must not publish before the store acknowledges the promotion"
        );
    }

    // The store acks the promotion; the leadership publishes and the cluster
    // keeps serving writes through the new leader. The stopped leader's rpc
    // server still answers with a fatal "channel closed", so the client
    // routes through the live members only.
    apps[successor].release();
    poll_until(
        "the successor to publish its leadership",
        Duration::from_secs(5),
        || (ctls[successor].state::<RoleState>() == RoleState::Leader).then_some(()),
    );

    let mut live_conf = node_conf(1, &ports, &dir.0);
    live_conf
        .journal_addrs
        .retain(|peer| peer.id != leader as u64 + 1);
    let client = RaftClient::from_conf(rt.clone(), &live_conf);
    rt.block_on(client.send_propose(entry("two"))).unwrap();
    poll_until(
        "the new entry to apply on the successor",
        Duration::from_secs(5),
        || {
            apps[successor]
                .values()
                .iter()
                .any(|(k, _)| k == "ktwo")
                .then_some(())
        },
    );

    let values = apps[successor].values();
    assert!(
        values.iter().any(|(k, v)| k == "kone" && v == "vone"),
        "the inherited committed entry must have been applied"
    );
    assert!(
        values.iter().any(|(k, v)| k == "ktwo" && v == "vtwo"),
        "the new proposal must have been applied"
    );

    release_ports(&ports);
}
