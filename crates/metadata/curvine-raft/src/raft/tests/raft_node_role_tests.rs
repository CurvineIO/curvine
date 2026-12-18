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

use super::raft_node_recovery_tests::{become_leader_and_fence, test_node_with_app};
use super::*;
use crate::raft::storage::{AppStorage, HashAppStorage, MemLogStorage};
use raft::eraftpb::MessageType;
use raft::StateRole;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// An app store whose role change parks until the test releases it, standing
/// in for a promotion waiting behind a slow apply worker (#1930). Every
/// transition is gated on its own ordinal: the store waits until the release
/// counter covers it, so a test can park several transitions at once and
/// free them in order.
#[derive(Clone)]
struct GatedRoleAppStorage {
    inner: HashAppStorage<String, String>,
    roles: Arc<Mutex<Vec<StateRole>>>,
    release: watch::Sender<u64>,
    fail: Arc<AtomicBool>,
    scans: Arc<AtomicUsize>,
}

impl GatedRoleAppStorage {
    fn new() -> Self {
        let (release, _observed) = watch::channel(0);
        Self {
            inner: HashAppStorage::new(),
            roles: Arc::new(Mutex::new(vec![])),
            release,
            fail: Arc::new(AtomicBool::new(false)),
            scans: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn roles(&self) -> Vec<StateRole> {
        self.roles.lock().unwrap().clone()
    }

    /// Release every transition recorded so far.
    fn release(&self) {
        self.release.send(self.roles().len() as u64).unwrap();
    }

    fn scans(&self) -> usize {
        self.scans.load(Ordering::SeqCst)
    }
}

impl AppStorage for GatedRoleAppStorage {
    async fn apply(&self, wait: bool, msg: ApplyMsg) -> RaftResult<()> {
        if matches!(msg, ApplyMsg::Scan(_)) {
            self.scans.fetch_add(1, Ordering::SeqCst);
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
        let ordinal = {
            let mut roles = self.roles.lock().unwrap();
            roles.push(role);
            roles.len() as u64
        };
        let mut released = self.release.subscribe();
        while *released.borrow() < ordinal {
            let _ = released.changed().await;
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(RaftError::other("injected role change failure".into()));
        }
        Ok(())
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

fn gated_node(
    rt: Arc<Runtime>,
    app: &GatedRoleAppStorage,
) -> RaftNode<MemLogStorage, GatedRoleAppStorage> {
    test_node_with_app(rt, 1, vec![1, 2, 3], app.clone(), RoleMonitor::new())
}

/// Wait until the pump task has handed the first `count` transitions to the
/// store. The driver no longer calls the store inline, so recording happens
/// on a runtime worker; polling through `block_on` drives it deterministically.
fn wait_for_roles(rt: &Arc<Runtime>, app: &GatedRoleAppStorage, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while app.roles().len() < count {
        assert!(
            Instant::now() < deadline,
            "the store only observed {:?} role changes",
            app.roles()
        );
        rt.block_on(async { tokio::time::sleep(Duration::from_millis(5)).await });
    }
}

/// Release every parked transition and drive their completions the way the
/// `run0` select loop does, in issue order. The pump calls the store strictly
/// after the previous transition acked, so each round first waits for the
/// store to receive the role, then releases it.
fn complete_pending_roles(
    rt: &Arc<Runtime>,
    app: &GatedRoleAppStorage,
    node: &mut RaftNode<MemLogStorage, GatedRoleAppStorage>,
    promise: &mut PendingPromises,
) {
    let mut finished = 0;
    while let Some(mut pending) = node.pending_role_changes.pop_front() {
        finished += 1;
        wait_for_roles(rt, app, finished);
        app.release();
        let result = rt
            .block_on(async { (&mut pending.done).await })
            .expect("role change completion sender dropped");
        rt.block_on(node.complete_role_change(result, pending, promise))
            .expect("role change completion failed");
    }
}

#[test]
fn promotion_does_not_park_the_driver_or_publish_early() {
    let rt = JournalConf::with_test().create_runtime();
    let app = GatedRoleAppStorage::new();
    let mut node = gated_node(rt.clone(), &app);

    become_leader_and_fence(&mut node);
    let mut promise = HashMap::new();
    rt.block_on(node.on_ready(&mut promise)).unwrap();

    // The store received the transition and is parked in it, yet the driver
    // returned and the leadership is not published yet.
    wait_for_roles(&rt, &app, 1);
    assert_eq!(app.roles(), vec![StateRole::Leader]);
    assert_eq!(node.pending_role_changes.len(), 1);
    assert!(!node.role_monitor.is_leader());

    // A parked role change must not stop ticks: the leader keeps producing
    // heartbeat traffic for the driver to send. The test heartbeat tick is 3.
    for _ in 0..3 {
        node.raw.tick();
    }
    assert!(node.raw.has_ready());
    let ready = node.raw.ready();
    assert!(
        ready
            .messages()
            .iter()
            .any(|m| m.get_msg_type() == MessageType::MsgHeartbeat),
        "a parked promotion must not stop leader heartbeats"
    );
    let _ = node.raw.advance(ready);

    // The transition publishes only after the store acknowledged it.
    complete_pending_roles(&rt, &app, &mut node, &mut promise);
    assert!(node.role_monitor.is_leader());
    assert!(node.pending_role_changes.is_empty());
}

#[test]
fn demotion_steps_down_immediately_and_finishes_on_completion() {
    let rt = JournalConf::with_test().create_runtime();
    let app = GatedRoleAppStorage::new();
    let mut node = gated_node(rt.clone(), &app);

    become_leader_and_fence(&mut node);
    let mut promise = HashMap::new();
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    complete_pending_roles(&rt, &app, &mut node, &mut promise);
    assert!(node.role_monitor.is_leader());

    // Lose leadership: the monitor steps down with the Ready, before the
    // store acknowledges the transition.
    let term = node.raw.raft.term;
    node.raw.raft.become_follower(term, 2);
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    assert!(!node.role_monitor.is_leader());
    assert_eq!(node.pending_role_changes.len(), 1);
    wait_for_roles(&rt, &app, 2);
    assert_eq!(app.roles(), vec![StateRole::Leader, StateRole::Follower]);

    // The step-down re-anchors the member only after the store acked: the
    // install path's catch-up scan runs at completion time, not before.
    assert_eq!(app.scans(), 0);
    complete_pending_roles(&rt, &app, &mut node, &mut promise);
    assert!(
        app.scans() >= 1,
        "the demotion bookkeeping must run once the store acked"
    );
    assert_eq!(node.role_monitor.state(), RoleState::Follower);
}

#[test]
fn failed_role_change_stops_the_node_instead_of_publishing() {
    let rt = JournalConf::with_test().create_runtime();
    let app = GatedRoleAppStorage::new();
    app.fail.store(true, Ordering::SeqCst);
    let mut node = gated_node(rt.clone(), &app);

    become_leader_and_fence(&mut node);
    let mut promise = HashMap::new();
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    wait_for_roles(&rt, &app, 1);
    assert_eq!(app.roles(), vec![StateRole::Leader]);

    app.release();
    let mut pending = node.pending_role_changes.pop_front().unwrap();
    let result = rt
        .block_on(async { (&mut pending.done).await })
        .expect("role change completion sender dropped");
    let error = match result {
        Err(e) => e,
        Ok(()) => panic!("the injected role change failure must surface"),
    };

    // A failed catch-up is fatal for the node, exactly as it was when the
    // driver awaited the store inline: no publication happens.
    assert!(rt
        .block_on(node.complete_role_change(Err(error), pending, &mut promise))
        .is_err());
    assert!(!node.role_monitor.is_leader());
}

#[test]
fn stale_promotion_is_not_published_after_leadership_is_lost() {
    let rt = JournalConf::with_test().create_runtime();
    let app = GatedRoleAppStorage::new();
    let mut node = gated_node(rt.clone(), &app);

    // The promotion is issued but its catch-up never finishes before the
    // leadership is lost again.
    become_leader_and_fence(&mut node);
    let mut promise = HashMap::new();
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    wait_for_roles(&rt, &app, 1);

    let term = node.raw.raft.term;
    node.raw.raft.become_follower(term, 2);
    rt.block_on(node.on_ready(&mut promise)).unwrap();
    assert_eq!(node.pending_role_changes.len(), 2);
    assert!(!node.role_monitor.is_leader());

    complete_pending_roles(&rt, &app, &mut node, &mut promise);

    // The stale Leader publication must be skipped; the demotion publishes.
    assert!(
        !node.role_monitor.is_leader(),
        "a promotion lost before its catch-up finished must not publish"
    );
    assert_eq!(node.role_monitor.state(), RoleState::Follower);
    assert_eq!(app.roles(), vec![StateRole::Leader, StateRole::Follower]);
}
