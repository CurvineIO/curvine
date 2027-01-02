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

//! When retried requests are congestion: how many of how many requests,
//! and how far a cut takes the connections.

use super::probe::Driver;
use super::*;

/// A link of 100 MiB/s, which 400 MiB of budget fill: 50 requests of 4 MiB
/// between two congestion checks.
fn link(target: i64) -> i64 {
    (target / 4).min(100 * MIB)
}

/// A controller whose budget has settled on `link`, and its worker.
fn settled(conf: ControllerConf, link: impl Fn(i64) -> i64) -> (ConcurrencyController, Driver) {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf, "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut worker = Driver::new(t0);
    worker.run(&controller, 20, 0, link);
    (controller, worker)
}

/// One connection that is reset fails the ranges a task was reading over
/// it: four requests are retried at once, 8% of the requests of that check,
/// and four more a window later. That is not a rate of anything.
#[test]
fn a_handful_of_retried_requests_among_a_hundred_does_not_cut() {
    let (controller, mut worker) = settled(conf(), link);
    worker.retry(4);
    worker.run(&controller, 1, 0, link);
    worker.retry(4);
    let now = worker.run(&controller, 1, 0, link);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.congestion_errors, 8);
    assert_eq!(snapshot.congestion_cuts, 0);
    assert_eq!(snapshot.connection_cap, UNLIMITED_STREAMS);
}

/// Two requests are retried between any two checks, 4% of what the
/// cluster makes. No check sees ten of them. Five checks together do.
#[test]
fn retried_requests_of_several_checks_add_up_to_a_rate() {
    let (controller, mut worker) = settled(conf(), link);
    let now = worker.run(&controller, 2, 10, link);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.congestion_errors, 20);
    assert_eq!(snapshot.congestion_cuts, 1);
    assert_ne!(snapshot.connection_cap, UNLIMITED_STREAMS);
}

/// A cluster that makes two thousand requests between two checks is judged
/// at every check, on the requests of that check. Added to the clean
/// requests of the checks before, 1.2% of them would take half a minute to
/// show.
#[test]
fn a_thousand_requests_are_a_sample_of_their_own() {
    let wide = |target: i64| (target / 2).min(4000 * MIB);
    let (controller, mut worker) = settled(
        ControllerConf {
            max_bytes: 64 * 1024 * MIB,
            ..conf()
        },
        wide,
    );
    let now = worker.run(&controller, 1, 120, wide);
    let snapshot = controller.snapshot(now);
    assert!(
        snapshot.congestion_cuts >= 1,
        "{} of the requests of ten seconds were retried, and nothing was cut",
        snapshot.congestion_errors
    );
}

/// One task that copies 8 MiB/s makes four requests between two checks.
/// Nine retried requests wait in the sample for a tenth, and not for longer
/// than a minute.
#[test]
fn retried_requests_of_a_minute_ago_are_not_counted() {
    let slow = |_: i64| 8 * MIB;
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut worker = Driver::new(t0);
    worker.run(&controller, 1, 0, slow);
    worker.retry(9);
    // The sample that holds them ends a minute after the controller
    // started, one check before the next nine are seen.
    worker.run(&controller, 5, 0, slow);
    worker.retry(9);
    let now = worker.run(&controller, 1, 0, slow);
    assert_eq!(controller.snapshot(now).congestion_cuts, 0);

    // The tenth of one minute is a rate: of the few requests made, most.
    worker.retry(1);
    let now = worker.run(&controller, 1, 0, slow);
    assert_eq!(controller.snapshot(now).congestion_cuts, 1);
}

/// Within that minute they are: the tenth comes forty seconds after the
/// nine.
#[test]
fn retried_requests_of_half_a_minute_ago_are_counted() {
    let slow = |_: i64| 8 * MIB;
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut worker = Driver::new(t0);
    worker.run(&controller, 1, 0, slow);
    worker.retry(9);
    worker.run(&controller, 4, 0, slow);
    worker.retry(1);
    let now = worker.run(&controller, 1, 0, slow);
    assert_eq!(controller.snapshot(now).congestion_cuts, 1);
}

/// Nine retried requests wait in the sample of a controller that then
/// loses its worker for longer than a quota lasts and is found again by a
/// worker of another controller. It starts over, and one retried request
/// after that is the first, not the tenth.
#[test]
fn retried_requests_from_before_a_controller_started_over_are_not_counted() {
    let slow = |_: i64| 8 * MIB;
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut worker = Driver::new(t0);
    worker.retry(9);
    let now = worker.run(&controller, 1, 0, slow);
    assert_eq!(controller.snapshot(now).congestion_errors, 9);

    let later = now + Duration::from_secs(6);
    controller.sync(
        WorkerUsage {
            controller_id: "c0".to_string(),
            quota_bytes: 64 * MIB,
            ..usage(1, 9_999)
        },
        later,
    );
    assert_eq!(controller.snapshot(later).phase, "startup");
    let mut worker = Driver::new(later);
    worker.retry(1);
    let now = worker.run(&controller, 1, 0, slow);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.congestion_errors, 10);
    assert_eq!(snapshot.congestion_cuts, 0);
}

/// The low end of the range is 256 MiB: 64 ranged reads of 4 MiB, which
/// three tasks of 20 requests are within. Most of their requests fail. The
/// budget cannot go below its low end, and the connection cap does not go
/// below the connections of that budget, where it would be what decides
/// how many tasks run.
#[test]
fn a_cut_leaves_the_connections_that_the_low_end_of_the_range_holds() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            min_bytes: 256 * MIB,
            ..conf()
        },
        "c1",
        t0,
    );
    let report = |seq: u64, errors: u64| WorkerUsage {
        used_bytes: 240 * MIB,
        peak_bytes: 240 * MIB,
        max_task_bytes: 80 * MIB,
        used_streams: 60,
        max_task_streams: 20,
        congestion_errors_total: errors,
        ..usage(1, seq)
    };
    controller.sync(report(1, 0), t0);
    controller.sync(report(2, 40), t0 + Duration::from_secs(1));
    let now = t0 + Duration::from_secs(2);
    controller.sync(report(3, 40), now);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.congestion_cuts, 1);
    assert_eq!(snapshot.target_bytes, 256 * MIB);
    // The connections of the three tasks, which are what is in flight.
    assert_eq!(snapshot.connection_cap, 60);
    // Nothing was cut, and the ramp that the controller started with is
    // not over for it.
    assert_eq!(snapshot.phase, "startup");
}

/// A low end of 2 GiB, raised to skip the climb, and objects of 1 MiB: 300
/// of them in flight hold 300 connections where ranged reads of 300 MiB
/// would hold 75. The byte budget is far from what limits the cluster and
/// cannot go lower; the connection cap is what a cut has to lower, and it
/// goes where the cut takes it, not to the 512 that the low end would hold
/// in ranged reads.
#[test]
fn a_cut_lowers_the_connections_of_small_objects_under_a_raised_low_end() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            min_bytes: 2048 * MIB,
            ..conf()
        },
        "c1",
        t0,
    );
    let report = |seq: u64, errors: u64| WorkerUsage {
        used_bytes: 300 * MIB,
        peak_bytes: 300 * MIB,
        max_task_bytes: MIB,
        used_streams: 300,
        max_task_streams: 1,
        congestion_errors_total: errors,
        ..usage(1, seq)
    };
    controller.sync(report(1, 0), t0);
    controller.sync(report(2, 40), t0 + Duration::from_secs(1));
    let now = t0 + Duration::from_secs(2);
    controller.sync(report(3, 40), now);
    let snapshot = controller.snapshot(now);
    assert_eq!(snapshot.congestion_cuts, 1);
    assert_eq!(snapshot.target_bytes, 2048 * MIB);
    assert_eq!(snapshot.connection_cap, 150);
}

/// Forty requests are retried while the ramp has just begun at the low
/// end. The cut takes nothing away, and the ramp goes on: the window that
/// the cut fell into is measured again from the cut, which costs a step of
/// the ramp at most, where a hold and a return to steady state would cost
/// the climb.
#[test]
fn a_cut_at_the_low_end_leaves_the_ramp_to_go_on() {
    let open = |target: i64| target / 4;
    let ramp = |retried: u64| {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        let mut worker = Driver::new(t0);
        worker.retry(retried);
        let now = worker.run(&controller, 6, 0, open);
        let snapshot = controller.snapshot(now);
        (snapshot.congestion_cuts, snapshot.target_bytes)
    };
    let (cuts, budget) = ramp(40);
    assert_eq!(cuts, 1);
    let (_, undisturbed) = ramp(0);
    assert!(
        budget * 3 >= undisturbed * 2,
        "{} MiB after six windows, {} without the cut",
        budget / MIB,
        undisturbed / MIB
    );
}
