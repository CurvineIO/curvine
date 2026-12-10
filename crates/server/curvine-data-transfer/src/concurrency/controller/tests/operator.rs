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
//! as a limit.

use super::probe::Driver;
use super::*;

fn range(min_mib: Option<i64>, max_mib: Option<i64>) -> LimitsUpdate {
    LimitsUpdate {
        min_bytes: min_mib.map(|mib| mib * MIB),
        max_bytes: max_mib.map(|mib| mib * MIB),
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
        large_cluster(|controller, now| controller
            .update_limits(range(Some(256), None), now)
            .unwrap()),
        256 * MIB
    );
}
