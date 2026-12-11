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

use super::probe::Driver;
use super::*;

#[test]
fn a_silent_worker_leaves_the_ledger_and_frees_its_share() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(
        WorkerUsage {
            used_bytes: 64 * MIB,
            ..usage(1, 1)
        },
        t0,
    );
    controller.sync(usage(2, 1), t0);
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );

    // Worker 1 stops syncing; worker 2 keeps going.
    let later = t0 + Duration::from_secs(6);
    controller.sync(usage(2, 2), later);
    assert_eq!(controller.snapshot(later).workers, 1);
    // The lost worker is no longer a dispatch target, and its bytes no
    // longer count against the budget.
    assert_eq!(
        dispatch(&controller, &[1], price(16), later),
        Dispatch::Blocked(BlockReason::NoWorker)
    );
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), later),
        Dispatch::Worker(2)
    );
}

#[test]
fn a_worker_that_joins_gets_the_budget_a_busy_worker_no_longer_needs() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    // Worker 1 takes the whole 64 MiB budget.
    for _ in 0..4 {
        assert_eq!(
            dispatch(&controller, &[1], price(16), t0),
            Dispatch::Worker(1)
        );
    }
    let t1 = t0 + Duration::from_secs(1);
    let busy = |used_mib: i64, released_mib: i64, seq: u64| WorkerUsage {
        used_bytes: used_mib * MIB,
        peak_bytes: used_mib * MIB,
        used_streams: used_mib / 4,
        released_bytes_total: released_mib * MIB,
        completed_bytes_total: released_mib * MIB,
        ..usage(1, seq)
    };
    assert_eq!(controller.sync(busy(64, 0, 3), t1).quota_bytes, 64 * MIB);
    // Worker 2 joins: nothing is free for it yet.
    assert_eq!(controller.sync(usage(2, 1), t1).quota_bytes, 0);
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t1),
        Dispatch::Blocked(BlockReason::Budget)
    );

    // One of worker 1's tasks finishes. The freed task's worth of budget
    // is headroom, and headroom goes to whoever holds least: the next
    // task starts on worker 2 instead of queueing behind worker 1.
    let t2 = t1 + Duration::from_secs(1);
    assert_eq!(controller.sync(busy(48, 16, 4), t2).quota_bytes, 48 * MIB);
    assert_eq!(controller.sync(usage(2, 2), t2).quota_bytes, 16 * MIB);
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t2),
        Dispatch::Worker(2)
    );
}

#[test]
fn a_restart_returns_to_the_configured_limits() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller
        .update_limits(
            LimitsUpdate {
                max_connections: Some(7),
                min_bytes: Some(128 * MIB),
                max_bytes: Some(1024 * MIB),
                paused: Some(true),
                ..LimitsUpdate::default()
            },
            t0,
        )
        .unwrap();
    controller.override_target(512 * MIB, t0).unwrap();
    let before = controller.snapshot(t0);
    assert!(before.paused);
    assert_eq!(before.max_connections, 7);
    assert_eq!(
        (before.min_bytes, before.target_bytes, before.max_bytes),
        (128 * MIB, 512 * MIB, 1024 * MIB)
    );

    controller.restart(t0);
    let after = controller.snapshot(t0);
    assert!(!after.paused);
    assert_eq!(after.max_connections, 0);
    // Neither the range nor a budget set by hand is carried over.
    assert_eq!(
        (after.min_bytes, after.target_bytes, after.max_bytes),
        (64 * MIB, 64 * MIB, 4096 * MIB)
    );
    assert_eq!(after.workers, 0);
    // Workers must see a new controller, or it could not tell the quotas
    // it inherits from quotas it granted.
    assert_ne!(after.controller_id, before.controller_id);
}

#[test]
fn a_restarted_controller_resumes_from_the_quotas_workers_hold() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c2", t0);
    for id in [1, 2] {
        controller.sync(
            WorkerUsage {
                controller_id: "c1".to_string(),
                quota_bytes: 300 * MIB,
                used_bytes: 300 * MIB,
                ..usage(id, 77)
            },
            t0,
        );
    }
    let snapshot = controller.snapshot(t0);
    assert_eq!(snapshot.target_bytes, 600 * MIB);
    assert_eq!(snapshot.phase, "steady");
    assert!(!snapshot.conflict);
}

/// An idle cluster holds what the controller before this one shared out
/// of a budget at the low end, where it was waiting for work. Nothing was
/// measured there, and nothing is lost by starting as a new controller
/// does: with the ramp.
#[test]
fn a_budget_resumed_at_the_low_end_starts_with_the_ramp() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c2", t0);
    let held = |id: u32| WorkerUsage {
        controller_id: "c1".to_string(),
        quota_bytes: 16 * MIB,
        ..usage(id, 77)
    };
    for id in 1..=4 {
        controller.sync(held(id), t0);
    }
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.target_bytes, snapshot.phase),
        (64 * MIB, "startup")
    );

    // With a fifth worker the quotas add up to more than the low end, and
    // the cluster is as idle as it was: nothing says that this budget is
    // near the knee, and the ramp goes on from it.
    controller.sync(held(5), t0);
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.target_bytes, snapshot.phase),
        (80 * MIB, "startup")
    );

    // A sixth worker runs what it holds, and with it the cluster runs half
    // of the budget: that budget was in force, and the probe goes on from
    // it in steady state.
    controller.sync(
        WorkerUsage {
            quota_bytes: 80 * MIB,
            used_bytes: 80 * MIB,
            ..held(6)
        },
        t0,
    );
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.target_bytes, snapshot.phase),
        (160 * MIB, "steady")
    );
}

/// In a cluster with fewer tasks than workers, the worker that a restarted
/// controller hears first is as often one without a quota. The budget is
/// resumed all the same from the workers that hold one.
#[test]
fn a_restart_is_resumed_whichever_worker_reports_first() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c2", t0);
    let idle = WorkerUsage {
        controller_id: "c1".to_string(),
        ..usage(1, 77)
    };
    controller.sync(idle, t0);
    controller.sync(
        WorkerUsage {
            controller_id: "c1".to_string(),
            quota_bytes: 300 * MIB,
            used_bytes: 300 * MIB,
            ..usage(2, 77)
        },
        t0,
    );
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.target_bytes, snapshot.phase),
        (300 * MIB, "steady")
    );
}

/// The budget after ten windows of a link that carries whatever it is
/// given, on a controller that a worker has just found with a quota of
/// another controller: one at the low end.
fn ramp_after_starting_over(controller: &ConcurrencyController, now: Instant) -> i64 {
    controller.sync(
        WorkerUsage {
            controller_id: "c0".to_string(),
            quota_bytes: 64 * MIB,
            ..usage(1, 9_999)
        },
        now,
    );
    let snapshot = controller.snapshot(now);
    assert_eq!(
        (snapshot.target_bytes, snapshot.phase),
        (64 * MIB, "startup")
    );
    assert_eq!(snapshot.connection_cap, UNLIMITED_STREAMS);
    let now = Driver::new(now).run(controller, 10, 0, |target| target / 4);
    controller.snapshot(now).target_bytes
}

/// A controller has cut its budget for retried requests, loses every
/// worker for longer than a quota lasts, and is found again by a worker of
/// another controller. It starts over, and what the cut had left goes with
/// the budget it was about: the ramp is the ramp of a new controller, not
/// one that waits out a hold and stops where the cut was.
#[test]
fn a_controller_that_starts_over_forgets_its_last_congestion_cut() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut worker = Driver::new(t0);
    worker.run(&controller, 14, 0, |target| target / 4);
    let now = worker.run(&controller, 1, 5000, |target| target / 4);
    let cut = controller.snapshot(now);
    assert!(cut.congestion_cuts >= 1);
    assert_ne!(cut.connection_cap, UNLIMITED_STREAMS);

    let later = now + Duration::from_secs(6);
    let fresh = ConcurrencyController::new(conf(), "c1", later);
    assert_eq!(
        ramp_after_starting_over(&controller, later),
        ramp_after_starting_over(&fresh, later)
    );
}

#[test]
fn two_live_controllers_are_reported_as_a_conflict() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    let grant = controller.sync(usage(1, 1), t0);
    assert!(!grant.conflict);

    // The worker keeps coming back with another controller's id even
    // though this one answered it: someone else is answering too.
    let mut now = t0;
    let mut grant = grant;
    for seq in 2..14 {
        now += Duration::from_secs(1);
        grant = controller.sync(
            WorkerUsage {
                controller_id: "other".to_string(),
                ..usage(1, seq)
            },
            now,
        );
    }
    assert!(grant.conflict);
    assert_eq!(
        dispatch(&controller, &[1], price(1), now),
        Dispatch::Blocked(BlockReason::Conflict)
    );

    // The other controller goes away: the conflict clears on its own.
    for seq in 14..30 {
        now += Duration::from_secs(1);
        grant = controller.sync(usage(1, seq), now);
    }
    assert!(!grant.conflict);
    assert_eq!(
        dispatch(&controller, &[1], price(1), now),
        Dispatch::Worker(1)
    );
}

#[test]
fn limits_can_change_at_runtime() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller
        .update_limits(
            LimitsUpdate {
                paused: Some(true),
                max_connections: Some(10),
                ..LimitsUpdate::default()
            },
            t0,
        )
        .unwrap();
    assert_eq!(
        dispatch(&controller, &[1], price(1), t0),
        Dispatch::Blocked(BlockReason::Paused)
    );
    assert_eq!(controller.sync(usage(1, 2), t0).quota_streams, 10);
    controller
        .update_limits(
            LimitsUpdate {
                paused: Some(false),
                ..LimitsUpdate::default()
            },
            t0,
        )
        .unwrap();
    assert_eq!(
        dispatch(&controller, &[1], price(1), t0),
        Dispatch::Worker(1)
    );
}
