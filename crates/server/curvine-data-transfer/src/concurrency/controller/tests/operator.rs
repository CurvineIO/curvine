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

//! What an operator does to a running controller: the budget range changed
//! as a limit, and the budget itself set by hand for debugging.

use super::probe::Driver;
use super::*;

fn range(min_mib: Option<i64>, max_mib: Option<i64>) -> LimitsUpdate {
    LimitsUpdate {
        min_bytes: min_mib.map(|mib| mib * MIB),
        max_bytes: max_mib.map(|mib| mib * MIB),
        ..LimitsUpdate::default()
    }
}

fn paused(paused: bool) -> LimitsUpdate {
    LimitsUpdate {
        paused: Some(paused),
        ..LimitsUpdate::default()
    }
}

/// Worker 1 with more queued than any budget of these tests.
fn hungry(seq: u64) -> WorkerUsage {
    WorkerUsage {
        queued_bytes: 8192 * MIB,
        ..usage(1, seq)
    }
}

/// A link that carries a quarter of the budget per second, without a knee.
fn open_link(target: i64) -> i64 {
    target / 4
}

/// A link with its knee at 400 MiB of budget.
fn link(target: i64) -> i64 {
    (target / 4).min(100 * MIB)
}

#[test]
fn both_ends_of_the_budget_range_can_change_at_runtime() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    assert_eq!(controller.sync(hungry(1), t0).quota_bytes, 64 * MIB);

    // The low end rises past the budget: the budget and the quota follow.
    controller
        .update_limits(range(Some(256), Some(1024)), t0)
        .unwrap();
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.min_bytes, snapshot.max_bytes),
        (256 * MIB, 1024 * MIB)
    );
    assert_eq!(snapshot.target_bytes, 256 * MIB);
    assert_eq!(controller.sync(hungry(2), t0).quota_bytes, 256 * MIB);

    // One end alone: the other stays.
    controller
        .update_limits(range(Some(128), None), t0)
        .unwrap();
    controller
        .update_limits(range(None, Some(512)), t0)
        .unwrap();
    let snapshot = controller.snapshot(t0);
    assert_eq!(
        (snapshot.min_bytes, snapshot.max_bytes),
        (128 * MIB, 512 * MIB)
    );
    // The budget was inside the new range and stays where it was.
    assert_eq!(snapshot.target_bytes, 256 * MIB);

    // The upper end drops below the budget.
    controller
        .update_limits(range(Some(64), Some(128)), t0)
        .unwrap();
    assert_eq!(controller.snapshot(t0).target_bytes, 128 * MIB);
    assert_eq!(controller.sync(hungry(3), t0).quota_bytes, 128 * MIB);
}

#[test]
fn an_impossible_budget_range_is_refused_whole() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let before = controller.snapshot(t0);

    // conf() probes in 64..4096 MiB.
    let cases = [
        (range(Some(0), None), (0, 4096 * MIB)),
        (range(Some(-1), Some(1024)), (-MIB, 1024 * MIB)),
        (range(Some(512), Some(256)), (512 * MIB, 256 * MIB)),
        // One end alone, past the end that stays.
        (range(Some(8192), None), (8192 * MIB, 4096 * MIB)),
        (range(None, Some(32)), (64 * MIB, 32 * MIB)),
    ];
    for (update, (min_bytes, max_bytes)) in cases {
        let update = LimitsUpdate {
            max_connections: Some(7),
            paused: Some(true),
            ..update
        };
        let refused = controller.update_limits(update.clone(), t0).unwrap_err();
        assert_eq!(
            refused,
            Refused::Range {
                min_bytes,
                max_bytes
            },
            "{update:?}"
        );
        assert!(refused.to_string().contains("0 < min <= max"), "{refused}");
        // Nothing of the update was applied, the other limits neither.
        assert_eq!(controller.snapshot(t0), before, "{update:?}");
    }
}

#[test]
fn the_probe_and_the_cuts_keep_to_a_range_changed_at_runtime() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller
        .update_limits(range(None, Some(1024)), t0)
        .unwrap();

    // Goodput keeps improving, so the ramp runs into the new upper end. The
    // probe knows it is the end and goes steady there.
    let mut worker = Driver::new(t0);
    let now = worker.run(&controller, 12, 0, open_link);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.target_bytes, 1024 * MIB);
    assert_eq!(snapshot.phase, "steady");

    // Most requests are retried, window after window: the cuts stop at the
    // new low end.
    controller
        .update_limits(range(Some(128), None), now)
        .unwrap();
    let now = worker.run(&controller, 6, 5000, open_link);
    let snapshot = controller.snapshot(now);
    assert!(snapshot.congestion_cuts >= 3, "{snapshot:?}");
    assert_eq!(snapshot.target_bytes, 128 * MIB);
}

#[test]
fn a_budget_set_by_hand_must_be_inside_the_range() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    assert_eq!(controller.sync(hungry(1), t0).quota_bytes, 64 * MIB);
    controller.override_target(512 * MIB, t0).unwrap();

    for target in [i64::MIN, -1, 0, 64 * MIB - 1, 4096 * MIB + 1, i64::MAX] {
        let refused = controller.override_target(target, t0).unwrap_err();
        assert_eq!(
            refused,
            Refused::Target {
                target_bytes: target,
                min_bytes: 64 * MIB,
                max_bytes: 4096 * MIB
            }
        );
        // The message names the range the value had to be in.
        let message = refused.to_string();
        assert!(
            message.contains(&format!("{}..{} bytes", 64 * MIB, 4096 * MIB)),
            "{message}"
        );
        assert_eq!(controller.snapshot(t0).target_bytes, 512 * MIB);
    }

    // The ends of the range are inside it, and the quota follows.
    controller.override_target(4096 * MIB, t0).unwrap();
    assert_eq!(controller.snapshot(t0).target_bytes, 4096 * MIB);
    assert_eq!(controller.sync(hungry(2), t0).quota_bytes, 4096 * MIB);
    controller.override_target(64 * MIB, t0).unwrap();
    assert_eq!(controller.sync(hungry(3), t0).quota_bytes, 64 * MIB);
}

#[test]
fn the_dispatch_gate_follows_a_budget_set_by_hand() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let next = || dispatch(&controller, &[1], price(16), t0);
    // Four tasks fill the 64 MiB the budget starts at.
    for _ in 0..4 {
        assert_eq!(next(), Dispatch::Worker(1));
    }
    assert_eq!(next(), Dispatch::Blocked(BlockReason::Budget));

    controller.override_target(96 * MIB, t0).unwrap();
    for _ in 0..2 {
        assert_eq!(next(), Dispatch::Worker(1));
    }
    assert_eq!(next(), Dispatch::Blocked(BlockReason::Budget));
}

/// A cluster large enough to space out its quota recomputations answers a
/// sync inside the spacing from the last recomputation. A budget the
/// operator moved is not made to wait for the next one.
#[test]
fn quotas_follow_an_operator_at_the_next_sync_in_a_large_cluster_too() {
    let large_cluster = |change: fn(&ConcurrencyController, Instant)| {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        for id in 2..=200 {
            controller.sync(usage(id, 1), t0);
        }
        let t1 = t0 + Duration::from_secs(1);
        assert_eq!(controller.sync(hungry(1), t1).quota_bytes, 64 * MIB);
        // 200 workers recompute 720 us apart.
        change(&controller, t1 + Duration::from_micros(100));
        controller
            .sync(hungry(2), t1 + Duration::from_micros(200))
            .quota_bytes
    };
    // Unchanged, the answer inside the spacing is the earlier one.
    assert_eq!(large_cluster(|_, _| ()), 64 * MIB);
    assert_eq!(
        large_cluster(|controller, now| controller.override_target(256 * MIB, now).unwrap()),
        256 * MIB
    );
    assert_eq!(
        large_cluster(|controller, now| controller
            .update_limits(range(Some(256), None), now)
            .unwrap()),
        256 * MIB
    );
}

#[test]
fn the_probe_continues_from_a_budget_set_by_hand() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    // Still ramping, and gaining with every step.
    let mut worker = Driver::new(t0);
    let now = worker.run(&controller, 3, 0, link);
    let ramping = controller.snapshot(now);
    assert_eq!(ramping.phase, "startup");
    assert!(ramping.target_bytes < 400 * MIB, "{ramping:?}");

    // Far past the knee. The goodput there is several times what the ramp
    // last measured: read as one more gain of the ramp, it would grow the
    // budget again when the next window closes.
    controller.override_target(2048 * MIB, now).unwrap();
    for windows in 1..=5 {
        let now = worker.run(&controller, 1, 0, link);
        let held = controller.snapshot(now);
        assert_eq!(held.target_bytes, 2048 * MIB, "after {windows} windows");
        assert_eq!(held.phase, "steady", "after {windows} windows");
    }

    // Nothing pins it there. The probe's next cycle starts from it: the
    // down test waits a window for the tasks above it to finish, finds the
    // smaller budget just as good and keeps it.
    let now = worker.run(&controller, 9, 0, link);
    assert_eq!(controller.snapshot(now).target_bytes, 1536 * MIB);
}

#[test]
fn a_window_under_the_budget_before_the_jump_is_not_judged_against_the_new_one() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_bandwidth: 50 * MIB as u64,
            ..conf()
        },
        "c1",
        t0,
    );
    controller.sync(usage(1, 1), t0);
    controller.override_target(1024 * MIB, t0).unwrap();
    // Nine seconds of a ten second window at twice the bandwidth cap.
    let report = |seconds: u64| {
        controller.sync(
            WorkerUsage {
                used_bytes: 1024 * MIB,
                peak_bytes: 1024 * MIB,
                used_streams: 256,
                completed_bytes_total: seconds.min(9) as i64 * 100 * MIB,
                ..usage(1, 1 + seconds)
            },
            t0 + Duration::from_secs(seconds),
        )
    };
    for seconds in 1..=9 {
        report(seconds);
    }
    // The operator brings the budget down. The window would close a second
    // later with goodput measured under four times this budget, and the cap
    // would scale the new budget down by it.
    let t9 = t0 + Duration::from_secs(9);
    controller.override_target(256 * MIB, t9).unwrap();
    report(10);
    let t10 = t0 + Duration::from_secs(10);
    assert_eq!(controller.snapshot(t10).target_bytes, 256 * MIB);
}

#[test]
fn a_pause_or_a_conflict_does_not_refuse_a_budget_set_by_hand() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(hungry(1), t0);
    controller.update_limits(paused(true), t0).unwrap();
    controller.override_target(256 * MIB, t0).unwrap();
    // Quotas follow at once; dispatch stays held.
    assert_eq!(controller.sync(hungry(2), t0).quota_bytes, 256 * MIB);
    assert_eq!(
        dispatch(&controller, &[1], price(16), t0),
        Dispatch::Blocked(BlockReason::Paused)
    );
    assert!(controller.snapshot(t0).paused);
    controller.update_limits(paused(false), t0).unwrap();

    // The worker keeps coming back with another controller's id.
    let mut now = t0;
    for seq in 3..15 {
        now += Duration::from_secs(1);
        controller.sync(
            WorkerUsage {
                controller_id: "other".to_string(),
                ..hungry(seq)
            },
            now,
        );
    }
    assert!(controller.snapshot(now).conflict);
    controller.override_target(512 * MIB, now).unwrap();
    let snapshot = controller.snapshot(now);
    assert!(snapshot.conflict);
    assert_eq!(snapshot.target_bytes, 512 * MIB);
    let grant = controller.sync(hungry(15), now);
    assert!(grant.conflict);
    assert_eq!(grant.quota_bytes, 512 * MIB);
    assert_eq!(
        dispatch(&controller, &[1], price(16), now),
        Dispatch::Blocked(BlockReason::Conflict)
    );
}

#[test]
fn quotas_of_a_previous_controller_do_not_replace_a_budget_set_by_hand() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c2", t0);
    let inherited = |id: u32| WorkerUsage {
        controller_id: "c1".to_string(),
        quota_bytes: 300 * MIB,
        used_bytes: 300 * MIB,
        ..usage(id, 77)
    };
    // The controller has restarted and resumes from what workers hold.
    controller.sync(inherited(1), t0);
    assert_eq!(controller.snapshot(t0).target_bytes, 300 * MIB);

    controller.override_target(128 * MIB, t0).unwrap();
    // A second worker reports in, still inside the time the resume counts
    // such quotas.
    let t1 = t0 + Duration::from_secs(1);
    controller.sync(inherited(2), t1);
    assert_eq!(controller.snapshot(t1).target_bytes, 128 * MIB);
}

/// Running tasks are not preempted, so a lowered budget leaves the cluster
/// over it until they have finished. The snapshot says by how much: what
/// each worker has in flight above the quota it applies.
#[test]
fn what_runs_above_a_lowered_quota_is_reported_as_overshoot() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller.sync(usage(2, 1), t0);
    controller.override_target(512 * MIB, t0).unwrap();

    // Both workers report what they run and the quota they apply, which is
    // the one their previous report was answered with.
    let mut quota = [0i64; 2];
    let mut seq = 1u64;
    let mut report = |used_mib: [i64; 2], queued_mib: i64| {
        seq += 1;
        let now = t0 + Duration::from_secs(seq);
        for (index, used_mib) in used_mib.into_iter().enumerate() {
            let grant = controller.sync(
                WorkerUsage {
                    quota_bytes: quota[index],
                    used_bytes: used_mib * MIB,
                    peak_bytes: used_mib * MIB,
                    queued_bytes: queued_mib * MIB,
                    used_streams: used_mib / 4,
                    ..usage(index as u32 + 1, seq)
                },
                now,
            );
            quota[index] = grant.quota_bytes;
        }
        (quota, controller.snapshot(now))
    };

    assert_eq!(report([0, 0], 256).0, [256 * MIB, 256 * MIB]);
    // Every task was admitted under a quota that still stands.
    assert_eq!(report([256, 256], 0).1.overshoot_bytes, 0);

    controller
        .override_target(256 * MIB, t0 + Duration::from_secs(3))
        .unwrap();
    let (cut, snapshot) = report([256, 256], 0);
    assert_eq!(cut, [128 * MIB, 128 * MIB]);
    // These reports were made before the workers heard of the cut.
    assert_eq!(snapshot.overshoot_bytes, 0);
    // Now they apply it, and what they were running goes on.
    assert_eq!(report([256, 256], 0).1.overshoot_bytes, 256 * MIB);

    // Worker 1 drains to less than its quota. That does not make up for
    // worker 2: the cluster as a whole is 64 MiB over the budget, worker 2
    // is 128 MiB over what it may hold.
    let (_, snapshot) = report([64, 256], 0);
    assert_eq!(snapshot.used_bytes - snapshot.target_bytes, 64 * MIB);
    assert_eq!(snapshot.overshoot_bytes, 128 * MIB);

    // Worker 2 has drained as well.
    assert_eq!(report([64, 128], 0).1.overshoot_bytes, 0);
}
