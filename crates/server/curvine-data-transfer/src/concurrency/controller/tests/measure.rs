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

//! What the probe does over many sequences of noise, printed. The tests of
//! `climb` and `lowend` each follow one sequence; these say how far the
//! others are from it. Run by hand:
//! `cargo test -p curvine-data-transfer --lib measure -- --ignored --nocapture`

use super::climb::{capped, large_objects, small_objects, wide_range};
use super::cluster::{Cluster, Shape, Window};
use super::lowend::{large_cluster, restarted_idle, wide_open};
use super::spread::{bytes_only, narrow_workers};
use super::*;

const SEEDS: u64 = 20;

/// `run` for every seed, each on a thread of its own.
fn over_seeds<T: Send>(run: impl Fn(u64) -> T + Sync) -> Vec<T> {
    std::thread::scope(|scope| {
        let handles: Vec<_> = (1..=SEEDS)
            .map(|seed| {
                let run = &run;
                scope.spawn(move || run(seed))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    })
}

/// Times an up test resumed the ramp.
fn ramps(windows: &[Window]) -> usize {
    windows
        .windows(2)
        .filter(|pair| pair[0].phase == "probe_up" && pair[1].phase == "startup")
        .count()
}

/// The windows of `cluster` up to the first that copies 7000 MiB/s, or
/// `limit` of them.
fn until_the_egress_is_full(cluster: &mut Cluster, limit: usize) -> Vec<Window> {
    let mut windows = Vec::new();
    while windows.len() < limit {
        windows.extend(cluster.run(1));
        if windows.last().unwrap().goodput >= 7000 * MIB {
            break;
        }
    }
    windows
}

/// The window in which each run did what `found` looks for, in order; 0
/// for a run that never did.
fn first(runs: &[Vec<Window>], found: impl Fn(&Window) -> bool) -> Vec<usize> {
    let mut at: Vec<usize> = runs
        .iter()
        .map(|windows| windows.iter().position(&found).map_or(0, |index| index + 1))
        .collect();
    at.sort_unstable();
    at
}

/// A knee at 960 MiB, twelve tasks, and one at the low end, three tasks,
/// with windows that copy up to 10, 20 and 30% more or less than their
/// budget is worth.
#[test]
#[ignore = "a measurement, run by hand"]
fn knees_over_many_sequences_of_noise() {
    for noise_percent in [10, 20, 30] {
        let runs = over_seeds(|seed| {
            let shape = Shape {
                link_rate: 150 * MIB,
                noise_percent,
                ..large_objects()
            };
            let windows = Cluster::new(wide_range(), shape).seeded(seed).run(360);
            windows[60..].to_vec()
        });
        let all = || runs.iter().flatten();
        println!(
            "knee at 960 MiB, +-{noise_percent}%: budget {}..{} MiB, {} MiB/s of 150, {} ramps resumed, {} of {} windows above 1440 MiB",
            all().map(|w| w.target).min().unwrap() / MIB,
            all().map(|w| w.target).max().unwrap() / MIB,
            all().map(|w| w.goodput).sum::<i64>() / all().count() as i64 / MIB,
            runs.iter().map(|windows| ramps(windows)).sum::<usize>(),
            all().filter(|w| w.target > 1440 * MIB).count(),
            all().count()
        );

        let runs = over_seeds(|seed| {
            let shape = Shape {
                link_rate: 40 * MIB,
                noise_percent,
                ..large_objects()
            };
            Cluster::new(wide_range(), shape).seeded(seed).run(240)
        });
        let all = || runs.iter().flatten();
        println!(
            "knee at the low end, +-{noise_percent}%: budget up to {} MiB, {} ramps resumed, {} of {} windows above 336 MiB, {} above 512 MiB",
            all().map(|w| w.target).max().unwrap() / MIB,
            runs.iter().map(|windows| ramps(windows)).sum::<usize>(),
            all().filter(|w| w.target > 336 * MIB).count(),
            all().count(),
            all().filter(|w| w.target > 512 * MIB).count()
        );
    }
}

/// The large cluster of `lowend`, whose windows vary because three or four
/// tasks do: from steady state at the low end, and after a restart.
#[test]
#[ignore = "a measurement, run by hand"]
fn the_large_cluster_over_many_sequences_of_tasks() {
    let runs = over_seeds(|seed| {
        let mut cluster = Cluster::new(wide_open(), large_cluster()).seeded(seed);
        cluster
            .controller
            .override_target(256 * MIB, cluster.now)
            .unwrap();
        until_the_egress_is_full(&mut cluster, 90)
    });
    println!(
        "from steady state at the low end: the ramp begins in window {:?}, 7000 MiB/s in window {:?}",
        first(&runs, |w| w.phase == "startup"),
        first(&runs, |w| w.goodput >= 7000 * MIB)
    );

    let runs = over_seeds(|seed| {
        let mut cluster = restarted_idle(wide_open(), large_cluster()).seeded(seed);
        until_the_egress_is_full(&mut cluster, 90)
    });
    println!(
        "after a restart: 7000 MiB/s in window {:?}",
        first(&runs, |w| w.goodput >= 7000 * MIB)
    );
}

/// The run of `lowend` window by window: a restart on an idle cluster, and
/// four requests retried at once after 200 and after 220 seconds, which is
/// when they were on the real cluster.
#[test]
#[ignore = "a measurement, run by hand"]
fn the_large_cluster_after_a_restart_window_by_window() {
    let mut cluster = restarted_idle(wide_open(), large_cluster());
    let mut windows = cluster.run(20);
    cluster.retry_requests(4);
    windows.extend(cluster.run(2));
    cluster.retry_requests(4);
    windows.extend(cluster.run(68));
    println!("{}", super::climb::trace(&windows));
}

/// Where the tasks run once the budget is full, and what they copy: the
/// large cluster with workers that carry three or four tasks each, the
/// same with 200 workers, and the clusters of `climb`.
#[test]
#[ignore = "a measurement, run by hand"]
fn where_the_tasks_run() {
    type Run = (&'static str, usize, Box<dyn Fn() -> Vec<Window> + Sync>);
    let runs: Vec<Run> = vec![
        (
            "six-second tasks, 78 workers of four tasks, egress of 165",
            30,
            Box::new(|| {
                let shape = Shape {
                    worker_rate: 192 * MIB,
                    ..large_cluster()
                };
                restarted_idle(wide_open(), shape).run(130)
            }),
        ),
        (
            "six-second tasks, 78 workers of three tasks, egress of 110",
            15,
            Box::new(|| restarted_idle(bytes_only(), narrow_workers()).run(115)),
        ),
        (
            "six-second tasks, 200 workers of three tasks, egress of 110",
            15,
            Box::new(|| {
                let shape = Shape {
                    workers: 200,
                    ..narrow_workers()
                };
                restarted_idle(bytes_only(), shape).run(75)
            }),
        ),
        (
            "22-second tasks, 44 workers",
            60,
            Box::new(|| Cluster::new(capped(), large_objects()).run(240)),
        ),
        (
            "ten-minute tasks, 44 workers",
            60,
            Box::new(|| {
                let shape = Shape {
                    task_len: 8192 * MIB,
                    ..large_objects()
                };
                Cluster::new(capped(), shape).run(240)
            }),
        ),
        (
            "22-second tasks, 200 workers",
            20,
            Box::new(|| {
                let shape = Shape {
                    workers: 200,
                    ..large_objects()
                };
                Cluster::new(capped(), shape).run(60)
            }),
        ),
        (
            "half-second tasks, 8 workers",
            120,
            Box::new(|| small_objects().run(240)),
        ),
    ];
    let results: Vec<Vec<Window>> = std::thread::scope(|scope| {
        let handles: Vec<_> = runs.iter().map(|(_, _, run)| scope.spawn(run)).collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    });
    for ((name, skip, _), windows) in runs.iter().zip(&results) {
        let windows = &windows[*skip..];
        let count = windows.len() as i64;
        let half = windows.len() / 2;
        let fewest = |windows: &[Window]| windows.iter().map(|w| w.busy_workers).min().unwrap();
        println!(
            "{name}: {} MiB/s, {} tasks, {} workers busy on average, at least {} in the first half and {} in the second, at most {} tasks on one",
            windows.iter().map(|w| w.goodput).sum::<i64>() / count / MIB,
            windows.iter().map(|w| w.running as i64).sum::<i64>() / count,
            windows.iter().map(|w| w.busy_workers as i64).sum::<i64>() / count,
            fewest(&windows[..half]),
            fewest(&windows[half..]),
            windows.iter().map(|w| w.busiest).max().unwrap(),
        );
    }
}
