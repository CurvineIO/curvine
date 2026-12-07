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

use super::*;

/// Drive `windows` probe windows in which one worker holds everything it
/// is granted and completes `goodput(in flight)` bytes per second.
fn run_windows(
    controller: &ConcurrencyController,
    start: Instant,
    windows: u32,
    errors_per_window: u64,
    goodput: impl Fn(i64) -> i64,
) -> Instant {
    let mut now = start;
    let mut seq = 10_000;
    let mut completed = 0i64;
    let mut errors = 0u64;
    let mut quota_streams = UNLIMITED_STREAMS;
    for _ in 0..windows {
        for _ in 0..10 {
            now += Duration::from_secs(1);
            seq += 1;
            let target = controller.snapshot(now).target_bytes;
            // 4 MiB per request; a connection cap holds bytes back too.
            let mut streams = target / (4 * MIB);
            if quota_streams != UNLIMITED_STREAMS {
                streams = streams.min(quota_streams.max(1));
            }
            let in_flight = (streams * 4 * MIB).min(target);
            completed += goodput(in_flight);
            errors += errors_per_window / 10;
            quota_streams = controller
                .sync(
                    WorkerUsage {
                        used_bytes: in_flight,
                        peak_bytes: target,
                        used_streams: streams,
                        max_task_streams: 1,
                        completed_bytes_total: completed,
                        congestion_errors_total: errors,
                        ..usage(1, seq)
                    },
                    now,
                )
                .quota_streams;
        }
    }
    now
}

#[test]
fn the_budget_ramps_to_the_knee_of_cluster_goodput() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    // Goodput follows the budget up to a 100 MiB/s link (knee at 400 MiB).
    let link = |target: i64| (target / 4).min(100 * MIB);
    let now = run_windows(&controller, t0, 20, 0, link);
    let snapshot = controller.snapshot(now);
    assert!(
        // 486 MiB is where the ramp settles; a steady-state probe cycle
        // may be testing 364 or 607 MiB when the run ends.
        (300 * MIB..=620 * MIB).contains(&snapshot.target_bytes),
        "settled at {} MiB",
        snapshot.target_bytes / MIB
    );
    assert_ne!(snapshot.phase, "startup");
}

#[test]
fn max_bandwidth_holds_goodput_near_the_cap() {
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
    let link = |target: i64| (target / 4).min(100 * MIB);
    let now = run_windows(&controller, t0, 30, 0, link);
    let goodput = link(controller.snapshot(now).target_bytes);
    assert!(
        (40 * MIB..=56 * MIB).contains(&goodput),
        "goodput {} MiB/s at {} MiB",
        goodput / MIB,
        controller.snapshot(now).target_bytes / MIB
    );
}

#[test]
fn congestion_errors_cut_the_budget_and_the_connections() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let link = |target: i64| (target / 4).min(100 * MIB);
    let now = run_windows(&controller, t0, 12, 0, link);
    let before = controller.snapshot(now);
    assert_eq!(before.connection_cap, UNLIMITED_STREAMS);

    // Half the requests of every interval are retried: cut at once, not
    // at the end of the probe window, and cut hard.
    let now = run_windows(&controller, now, 1, 500, link);
    let after = controller.snapshot(now);
    assert!(after.congestion_cuts >= 1);
    assert!(after.target_bytes <= before.target_bytes / 2);
    assert!(after.connection_cap > 0);
    assert!(after.connection_cap <= before.used_streams / 2);

    // Clean windows give the connections back a tenth at a time, and the
    // cap goes away once it is no longer what holds the worker back.
    let now = run_windows(&controller, now, 3, 0, link);
    let recovering = controller.snapshot(now);
    assert_eq!(recovering.congestion_cuts, after.congestion_cuts);
    assert!(recovering.connection_cap > after.connection_cap);
    let now = run_windows(&controller, now, 80, 0, link);
    assert_eq!(controller.snapshot(now).connection_cap, UNLIMITED_STREAMS);
}
