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

//! Where the budget goes on a whole cluster: up to the knee from wherever
//! it is, and not down again while it is what limits the cluster.

use super::cluster::{Cluster, Shape, Window};
use super::*;

/// 44 workers that each carry 24 MiB/s, objects of 288 MiB that one task
/// copies at 13 MiB/s in 22 s, a task that holds 80 MiB in flight: three
/// tasks fit the low end of the range, and 23 of them reach 300 MiB/s.
pub(super) fn large_objects() -> Shape {
    Shape {
        workers: 44,
        task_price: TaskPrice {
            bytes: 80 * MIB,
            streams: 20,
        },
        task_len: 288 * MIB,
        task_rate: 13 * MIB,
        worker_rate: 24 * MIB,
        link_rate: 4096 * MIB,
        noise_percent: 0,
        retries_above: None,
        task_noise_percent: 0,
    }
}

pub(super) fn wide_range() -> ControllerConf {
    ControllerConf {
        min_bytes: 256 * MIB,
        max_bytes: 64 * 1024 * MIB,
        ..conf()
    }
}

/// The range above with `max_bandwidth = 300 MiB/s`.
pub(super) fn capped() -> ControllerConf {
    ControllerConf {
        max_bandwidth: 300 * MIB as u64,
        ..wide_range()
    }
}

fn mean_goodput(windows: &[Window]) -> i64 {
    windows.iter().map(|window| window.goodput).sum::<i64>() / windows.len() as i64
}

fn budgets(windows: &[Window]) -> (i64, i64) {
    let targets = || windows.iter().map(|window| window.target);
    (targets().min().unwrap(), targets().max().unwrap())
}

/// The fewest workers that were busy for every hundred tasks running.
fn spread(windows: &[Window]) -> usize {
    windows
        .iter()
        .filter(|window| window.running > 0)
        .map(|window| window.busy_workers * 100 / window.running)
        .min()
        .unwrap_or(100)
}

/// One line per window, for the message of a failed assertion.
pub(super) fn trace(windows: &[Window]) -> String {
    windows
        .iter()
        .enumerate()
        .map(|(index, window)| {
            let cap = match window.connection_cap {
                UNLIMITED_STREAMS => "no".to_string(),
                cap => cap.to_string(),
            };
            format!(
                "{:4}: budget {:6} MiB, {:3} tasks on {:3} workers, {:4} MiB/s, {}, {} cuts, {} connection cap\n",
                index + 1,
                window.target / MIB,
                window.running,
                window.busy_workers,
                window.goodput / MIB,
                window.phase,
                window.cuts,
                cap
            )
        })
        .collect()
}

/// Within a tenth of the cap of 300 MiB/s.
fn assert_at_the_cap(windows: &[Window]) {
    let goodput = mean_goodput(windows);
    assert!(
        (270 * MIB..=330 * MIB).contains(&goodput),
        "{} MiB/s on average under a cap of 300\n{}",
        goodput / MIB,
        trace(windows)
    );
}

/// The cluster of a production incident. Its budget had sunk to the low end
/// of the range and stayed there for a night: three tasks on two of 44
/// workers and 40 MB/s, where 23 tasks reach the bandwidth cap.
#[test]
fn a_budget_that_limits_the_cluster_does_not_sink_to_the_low_end() {
    let mut cluster = Cluster::new(capped(), large_objects());
    // 80 minutes. The first ramp gets to the cap in either case; what
    // follows it is what sank.
    let windows = cluster.run(480);
    let tail = &windows[240..];
    let (lowest, _) = budgets(tail);
    assert!(
        lowest >= 1024 * MIB,
        "the budget sank to {} MiB\n{}",
        lowest / MIB,
        trace(&windows[..120])
    );
    assert_at_the_cap(tail);
    // The budget buys tasks on many workers, not queues on a few.
    let fewest = tail.iter().map(|window| window.busy_workers).min().unwrap();
    assert!(fewest >= 15, "{fewest} workers held every task");
}

/// A budget that sits in steady state at the low end (after a restart, a
/// cut, or a night like the one above) gets to the cap in a bounded number
/// of windows: an up test that wins goes on growing. It does not run past
/// the cap on the way, with tasks of 22 s or of ten minutes, which would
/// keep the cluster over the cap for as long as they run.
#[test]
fn a_steady_budget_at_the_low_end_climbs_to_the_bandwidth_cap() {
    for task_len in [288 * MIB, 8192 * MIB] {
        let shape = Shape {
            task_len,
            ..large_objects()
        };
        let mut cluster = Cluster::new(capped(), shape);
        cluster
            .controller
            .override_target(256 * MIB, cluster.now)
            .unwrap();
        let windows = cluster.run(60);
        assert_eq!(windows[0].phase, "steady");
        let reached = windows
            .iter()
            .position(|window| window.goodput >= 270 * MIB)
            .map(|index| index + 1);
        assert!(
            reached.is_some_and(|window| window <= 24),
            "the cap was reached in window {reached:?}\n{}",
            trace(&windows)
        );
        assert_at_the_cap(&windows[30..]);
        let highest = windows.iter().map(|window| window.goodput).max().unwrap();
        assert!(
            highest <= 330 * MIB,
            "{} MiB/s on the way to a cap of 300\n{}",
            highest / MIB,
            trace(&windows)
        );
    }
}

/// Objects of 1 GiB: a task runs for eight probe windows. A smaller budget
/// the probe tries takes that long to show in what is in flight, and is not
/// judged before it does.
#[test]
fn tasks_that_outlast_the_probe_window_do_not_ratchet_the_budget_down() {
    let shape = Shape {
        task_len: 1024 * MIB,
        ..large_objects()
    };
    let mut cluster = Cluster::new(capped(), shape);
    let windows = cluster.run(240);
    let tail = &windows[120..];
    let (lowest, _) = budgets(tail);
    assert!(
        lowest >= 1024 * MIB,
        "the budget sank to {} MiB\n{}",
        lowest / MIB,
        trace(&windows[..120])
    );
    assert_at_the_cap(tail);
}

/// Objects of 8 GiB: a task runs for ten minutes, twice as long as the
/// probe waits for a smaller budget to show in what is in flight. What the
/// tasks copy after that wait is still not the goodput of the smaller
/// budget, and the budget is not kept for it.
#[test]
fn a_smaller_budget_is_not_judged_by_tasks_that_outlast_the_wait() {
    let shape = Shape {
        task_len: 8192 * MIB,
        ..large_objects()
    };
    let mut cluster = Cluster::new(capped(), shape);
    let windows = cluster.run(240);
    let tail = &windows[60..];
    let (lowest, _) = budgets(tail);
    assert!(
        lowest >= 1024 * MIB,
        "the budget sank to {} MiB\n{}",
        lowest / MIB,
        trace(&windows)
    );
    assert_at_the_cap(tail);
}

/// The shared egress carries what three tasks copy, which is what the low
/// end admits. More budget buys nothing, and the probe does not take any:
/// one up test and one step of the ramp above it, at most.
fn knee_at_the_low_end(noise_percent: i64) -> Vec<Window> {
    let shape = Shape {
        link_rate: 40 * MIB,
        noise_percent,
        ..large_objects()
    };
    Cluster::new(wide_range(), shape).run(240)
}

#[test]
fn a_knee_at_the_low_end_is_not_run_past() {
    let windows = knee_at_the_low_end(0);
    let (_, highest) = budgets(&windows);
    assert!(
        highest <= 512 * MIB,
        "the budget reached {} MiB\n{}",
        highest / MIB,
        trace(&windows[..120])
    );
    let near = windows
        .iter()
        .filter(|window| window.target <= 336 * MIB)
        .count();
    assert!(
        near >= 200,
        "{near} of 240 windows within a task of the low end"
    );
}

/// The same when a window copies up to 30% more or less than its budget is
/// worth: an up test that follows a poor window gains that much by itself.
#[test]
fn a_knee_at_the_low_end_is_not_run_past_for_a_lucky_window() {
    let windows = knee_at_the_low_end(30);
    let (_, highest) = budgets(&windows);
    assert!(
        highest <= 640 * MIB,
        "the budget reached {} MiB\n{}",
        highest / MIB,
        trace(&windows)
    );
}

/// The shared egress carries 150 MiB/s, which twelve tasks (960 MiB) fill.
/// No bandwidth cap: the probe finds the knee by itself and stays near it.
fn knee_of_the_shared_egress(noise_percent: i64) {
    let shape = Shape {
        link_rate: 150 * MIB,
        noise_percent,
        ..large_objects()
    };
    let windows = Cluster::new(wide_range(), shape).run(240);
    let tail = &windows[60..];
    let goodput = mean_goodput(tail);
    assert!(goodput >= 130 * MIB, "{} MiB/s of 150", goodput / MIB);
    let (lowest, highest) = budgets(tail);
    assert!(
        lowest >= 512 * MIB && highest <= 1920 * MIB,
        "budget between {} and {} MiB for a knee at 960\n{}",
        lowest / MIB,
        highest / MIB,
        trace(&windows)
    );
}

#[test]
fn the_budget_settles_at_the_knee_of_the_shared_egress() {
    knee_of_the_shared_egress(0);
}

/// Goodput that is 30% off from one window to the next does not send the
/// budget to several times the knee.
#[test]
fn the_budget_stays_near_the_knee_when_windows_are_noisy() {
    knee_of_the_shared_egress(30);
}

/// Nothing limits goodput but the workers, and the store retries requests
/// once more than 28 tasks run. Every climb ends in a congestion cut, and
/// the ramp does not take the budget back to where the last one was: no
/// more cuts than the up tests alone make, a step per probe cycle.
#[test]
fn the_ramp_stops_short_of_where_requests_were_retried() {
    let shape = Shape {
        retries_above: Some(28),
        ..large_objects()
    };
    let windows = Cluster::new(wide_range(), shape).run(240);
    let cuts = windows.last().unwrap().cuts;
    assert!(
        cuts <= 14,
        "{cuts} congestion cuts in 240 windows\n{}",
        trace(&windows)
    );
    let goodput = mean_goodput(&windows[60..]);
    assert!(goodput >= 200 * MIB, "{} MiB/s", goodput / MIB);
}

/// A burst of retried requests while the budget is at the low end. The cut
/// cannot lower it and marks no budget the store did not carry, so the
/// climb that follows is the ramp's, not one step per probe cycle.
#[test]
fn a_congestion_cut_at_the_low_end_does_not_hold_the_climb() {
    let mut cluster = Cluster::new(capped(), large_objects());
    cluster
        .controller
        .override_target(256 * MIB, cluster.now)
        .unwrap();
    let mut windows = cluster.run(2);
    cluster.retry_requests(40);
    windows.extend(cluster.run(58));
    assert_eq!(windows.last().unwrap().cuts, 1, "{}", trace(&windows));
    let reached = windows
        .iter()
        .position(|window| window.goodput >= 270 * MIB)
        .map(|index| index + 1);
    assert!(
        reached.is_some_and(|window| window <= 40),
        "the cap was reached in window {reached:?}\n{}",
        trace(&windows)
    );
}

/// Objects of 4 MiB that take half a second each, on eight workers behind
/// an egress of 100 MiB/s, which a dozen of them fill.
pub(super) fn small_objects() -> Cluster {
    Cluster::new(
        ControllerConf {
            min_bytes: 16 * MIB,
            ..conf()
        },
        Shape {
            workers: 8,
            task_price: TaskPrice {
                bytes: 4 * MIB,
                streams: 1,
            },
            task_len: 4 * MIB,
            task_rate: 8 * MIB,
            worker_rate: 400 * MIB,
            link_rate: 100 * MIB,
            noise_percent: 0,
            retries_above: None,
            task_noise_percent: 0,
        },
    )
}

#[test]
fn small_objects_reach_the_knee_and_stop_there() {
    let mut cluster = small_objects();
    let windows = cluster.run(240);
    let goodput = mean_goodput(&windows[120..]);
    assert!(goodput >= 90 * MIB, "{} MiB/s of 100", goodput / MIB);
    let (_, highest) = budgets(&windows);
    assert!(
        highest <= 200 * MIB,
        "the budget reached {} MiB for a knee near 50",
        highest / MIB
    );
}

/// Above 128 workers the quotas are not recomputed for every report, and a
/// worker may be answered from a recomputation that did not know its
/// report. The tasks stay spread all the same: one for a worker, as in a
/// cluster of 44.
#[test]
fn two_hundred_workers_spread_the_tasks() {
    let shape = Shape {
        workers: 200,
        ..large_objects()
    };
    let windows = Cluster::new(capped(), shape).run(52);
    let tail = &windows[10..];
    assert!(
        spread(tail) >= 85,
        "{} workers busy for every hundred tasks\n{}",
        spread(tail),
        trace(&windows)
    );
    let (_, highest) = budgets(tail);
    assert!(
        highest <= 2048 * MIB,
        "the budget reached {} MiB\n{}",
        highest / MIB,
        trace(&windows)
    );
    assert_at_the_cap(tail);
}
