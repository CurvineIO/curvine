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

/// One worker that holds everything it is granted and completes
/// `goodput(in flight)` bytes per second, reporting once a second. Its
/// totals go on from one run to the next.
pub(super) struct Driver {
    now: Instant,
    seq: u64,
    completed: i64,
    errors: u64,
    quota_streams: i64,
}

impl Driver {
    pub(super) fn new(start: Instant) -> Self {
        Self {
            now: start,
            seq: 10_000,
            completed: 0,
            errors: 0,
            quota_streams: UNLIMITED_STREAMS,
        }
    }

    /// Drive `windows` probe windows and return the time they end at.
    pub(super) fn run(
        &mut self,
        controller: &ConcurrencyController,
        windows: u32,
        errors_per_window: u64,
        goodput: impl Fn(i64) -> i64,
    ) -> Instant {
        for _ in 0..windows {
            for _ in 0..10 {
                self.now += Duration::from_secs(1);
                self.seq += 1;
                let target = controller.snapshot(self.now).target_bytes;
                // 4 MiB per request; a connection cap holds bytes back too.
                let mut streams = target / (4 * MIB);
                if self.quota_streams != UNLIMITED_STREAMS {
                    streams = streams.min(self.quota_streams.max(1));
                }
                let in_flight = (streams * 4 * MIB).min(target);
                self.completed += goodput(in_flight);
                self.errors += errors_per_window / 10;
                self.quota_streams = controller
                    .sync(
                        WorkerUsage {
                            used_bytes: in_flight,
                            peak_bytes: target,
                            used_streams: streams,
                            max_task_streams: 1,
                            completed_bytes_total: self.completed,
                            congestion_errors_total: self.errors,
                            ..usage(1, self.seq)
                        },
                        self.now,
                    )
                    .quota_streams;
            }
        }
        self.now
    }

    /// The worker's next report has `count` more retried requests.
    pub(super) fn retry(&mut self, count: u64) {
        self.errors += count;
    }
}

/// Drive `windows` probe windows with a [`Driver`] that starts at `start`.
fn run_windows(
    controller: &ConcurrencyController,
    start: Instant,
    windows: u32,
    errors_per_window: u64,
    goodput: impl Fn(i64) -> i64,
) -> Instant {
    Driver::new(start).run(controller, windows, errors_per_window, goodput)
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
    let mut worker = Driver::new(t0);
    // The ramp takes six windows. From then on the budget is where goodput
    // meets the cap, except while the probe tries a quarter less.
    worker.run(&controller, 6, 0, link);
    let mut total = 0;
    let mut highest = 0;
    for _ in 0..24 {
        let now = worker.run(&controller, 1, 0, link);
        let goodput = link(controller.snapshot(now).target_bytes);
        total += goodput;
        highest = highest.max(goodput);
    }
    let goodput = total / 24;
    assert!(
        (45 * MIB..=55 * MIB).contains(&goodput),
        "goodput {} MiB/s on average",
        goodput / MIB
    );
    assert!(highest <= 55 * MIB, "goodput {} MiB/s", highest / MIB);
}

/// One worker that reports `in_flight` as running, whatever the budget is,
/// and copies `rate` a second.
struct Held<'a> {
    controller: &'a ConcurrencyController,
    start: Instant,
    seconds: u64,
    completed: i64,
    /// Price of its largest task.
    max_task_bytes: i64,
}

impl<'a> Held<'a> {
    fn new(controller: &'a ConcurrencyController, start: Instant) -> Self {
        Self {
            controller,
            start,
            seconds: 0,
            completed: 0,
            max_task_bytes: 16 * MIB,
        }
    }

    fn now(&self) -> Instant {
        self.start + Duration::from_secs(self.seconds)
    }

    fn run(&mut self, windows: u32, in_flight: i64, rate: i64) -> ControllerSnapshot {
        for _ in 0..windows * 10 {
            self.seconds += 1;
            self.completed += rate;
            self.controller.sync(
                WorkerUsage {
                    used_bytes: in_flight,
                    peak_bytes: in_flight,
                    used_streams: in_flight / (4 * MIB),
                    completed_bytes_total: self.completed,
                    max_task_bytes: self.max_task_bytes,
                    ..usage(1, 1 + self.seconds)
                },
                self.now(),
            );
        }
        self.controller.snapshot(self.now())
    }
}

/// A controller with `max_bandwidth = 50 MiB/s` whose one worker has
/// 1024 MiB in flight at twice that: the cap scales the budget down to
/// about half. Returns the budget it cuts to.
fn cut_by_the_cap(worker: &mut Held) -> i64 {
    let cut = worker.run(1, 1024 * MIB, 100 * MIB).target_bytes;
    assert!(
        (500 * MIB..=600 * MIB).contains(&cut),
        "cut to {} MiB",
        cut / MIB
    );
    cut
}

fn capped_at_50(start: Instant) -> ConcurrencyController {
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_bandwidth: 50 * MIB as u64,
            ..conf()
        },
        "c1",
        start,
    );
    controller.sync(usage(1, 1), start);
    controller.override_target(1024 * MIB, start).unwrap();
    controller
}

/// Running tasks are not preempted, so a budget that was lowered is not
/// what the cluster runs at until enough of them have finished.
#[test]
fn a_lowered_budget_is_not_judged_until_the_cluster_has_drained_to_it() {
    let t0 = Instant::now();
    let controller = capped_at_50(t0);
    let mut worker = Held::new(&controller, t0);
    let cut = cut_by_the_cap(&mut worker);
    // The tasks that were running go on for three windows, at the goodput
    // they had. It is not the goodput of the new budget: the cap does not
    // cut again for it.
    assert_eq!(worker.run(3, 1024 * MIB, 100 * MIB).target_bytes, cut);
    // They finish, the cluster is at the cap, and the budget stays.
    assert_eq!(worker.run(4, cut, 50 * MIB).target_bytes, cut);
}

/// Tasks that never finish do not stop the controller for good: after
/// thirty windows it judges what it sees again. That is still the goodput
/// of what is in flight, not of the budget the cap has cut to: the cap
/// scales what is in flight, and does not cut again and again while the
/// tasks run.
#[test]
fn a_cap_does_not_cut_twice_for_tasks_that_outlast_the_wait() {
    let t0 = Instant::now();
    let controller = capped_at_50(t0);
    let mut worker = Held::new(&controller, t0);
    let cut = cut_by_the_cap(&mut worker);
    let waiting = worker.run(30, 1024 * MIB, 100 * MIB);
    assert_eq!(waiting.target_bytes, cut);
    assert_eq!(waiting.windows_evaluated, 0);
    // 1024 MiB in flight at twice the cap are worth the cap at 512 MiB,
    // whatever the budget is by now. Nor is there a cut after the next
    // wait.
    assert_eq!(worker.run(4, 1024 * MIB, 100 * MIB).target_bytes, 512 * MIB);
    assert_eq!(
        worker.run(34, 1024 * MIB, 100 * MIB).target_bytes,
        512 * MIB
    );
}

/// The probe tries a quarter less, and the tasks that were running go on
/// for longer than it waits. What they copy is no verdict on the smaller
/// budget: the probe goes back to where the test began and on to its up
/// test.
#[test]
fn a_down_test_that_running_tasks_outlast_is_abandoned() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller.override_target(1024 * MIB, t0).unwrap();
    let mut worker = Held::new(&controller, t0);
    // One window of warm-up and ten that the budget limited.
    let steady = worker.run(11, 1024 * MIB, 100 * MIB);
    assert_eq!(
        (steady.target_bytes, steady.phase),
        (768 * MIB, "probe_down")
    );

    let waiting = worker.run(29, 1024 * MIB, 100 * MIB);
    assert_eq!(
        (waiting.target_bytes, waiting.phase),
        (768 * MIB, "probe_down")
    );
    assert_eq!(waiting.windows_evaluated, steady.windows_evaluated);
    let abandoned = worker.run(1, 1024 * MIB, 100 * MIB);
    assert_eq!(
        (abandoned.target_bytes, abandoned.phase),
        (1280 * MIB, "probe_up")
    );
    // A quarter more buys nothing: back to the budget the cycle began at.
    let after = worker.run(1, 1280 * MIB, 100 * MIB);
    assert_eq!((after.target_bytes, after.phase), (1024 * MIB, "steady"));
}

/// One task runs whatever the budget. A budget below the price of a task
/// has been drained to when one task is all that runs, and is probed from
/// there like any other: with the default low end of 64 MB and tasks of
/// 80 MiB the wait would otherwise never end by itself.
#[test]
fn a_budget_below_one_task_is_drained_to_when_one_task_runs() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller.override_target(256 * MIB, t0).unwrap();
    let mut worker = Held::new(&controller, t0);
    worker.max_task_bytes = 80 * MIB;
    worker.run(1, 80 * MIB, 12 * MIB);
    controller.override_target(72 * MIB, worker.now()).unwrap();
    // One window of warm-up, ten that the budget limited, and the probe
    // tries one task more.
    let tested = (1..=14).find(|_| worker.run(1, 80 * MIB, 12 * MIB).phase == "probe_up");
    assert_eq!(tested, Some(11));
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

/// The budget after one probe window in which two workers hold all of it
/// with 128 requests each, at the given goodput per request (bytes per
/// second). `min_stream_rate` is 1 MiB/s and the budget starts at 1024 MiB.
fn budget_after_a_window_at(stream_rates: [i64; 2]) -> i64 {
    const STREAMS: i64 = 128;
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            min_stream_rate: MIB as u64,
            ..conf()
        },
        "c1",
        t0,
    );
    for worker_id in 1..=2 {
        controller.sync(usage(worker_id, 1), t0);
    }
    controller.override_target(1024 * MIB, t0).unwrap();
    for second in 1..=10u64 {
        // The last reports arrive just before the window closes.
        let now = t0 + Duration::from_secs(second) - Duration::from_millis(1);
        for (worker_id, rate) in (1..=2u32).zip(stream_rates) {
            controller.sync(
                WorkerUsage {
                    used_bytes: 512 * MIB,
                    peak_bytes: 512 * MIB,
                    used_streams: STREAMS,
                    completed_bytes_total: rate * STREAMS * second as i64,
                    ..usage(worker_id, 1 + second)
                },
                now,
            );
        }
    }
    let end = t0 + Duration::from_secs(10);
    controller.tick(end);
    controller.snapshot(end).target_bytes
}

/// `min_stream_rate` is compared with the goodput of the cluster divided by
/// its requests in flight. It is a floor under that average, not under the
/// streams of each worker.
#[test]
fn the_stream_rate_floor_reads_the_cluster_average_not_each_worker() {
    let floor = MIB;
    let budget = 1024 * MIB;

    // At the floor everywhere: nothing to cut.
    assert_eq!(budget_after_a_window_at([floor, floor]), budget);
    // Below it everywhere: the budget shrinks in proportion.
    let slow = floor * 9 / 10;
    assert_eq!(budget_after_a_window_at([slow, slow]), 1024 * slow);

    // The streams of worker 2 crawl at a tenth of the floor. Those of worker
    // 1 are fast enough to keep the average above it, so the budget stays:
    // the floor does not see the starved worker.
    assert_eq!(budget_after_a_window_at([3 * floor, floor / 10]), budget);
    // The streams of worker 1 are above the floor, but no longer make up for
    // worker 2's slow source. The budget is cut for both, by a quarter: the
    // most one window takes.
    assert_eq!(
        budget_after_a_window_at([floor * 6 / 5, floor / 10]),
        budget / 4 * 3
    );
}
