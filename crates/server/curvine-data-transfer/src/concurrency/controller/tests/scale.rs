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

/// A controller with `workers` idle workers, all reported at `now`.
fn cluster(workers: u32, now: Instant) -> ConcurrencyController {
    let controller = ConcurrencyController::new(conf(), "c1", now);
    for id in 1..=workers {
        controller.sync(usage(id, 1), now);
    }
    controller
}

/// One 16 MiB task running and `queued_mib` behind it.
fn running(id: u32, seq: u64, queued_mib: i64) -> WorkerUsage {
    WorkerUsage {
        used_bytes: 16 * MIB,
        queued_bytes: queued_mib * MIB,
        ..usage(id, seq)
    }
}

/// Nothing running and `queued_mib` waiting.
fn waiting(id: u32, seq: u64, queued_mib: i64) -> WorkerUsage {
    WorkerUsage {
        queued_bytes: queued_mib * MIB,
        ..usage(id, seq)
    }
}

/// In a cluster of `workers`, a worker that runs one task reports two more
/// queued behind it, `gap` after the quotas were last recomputed. Returns the
/// quota it is answered with: 48 MiB once that report has been taken into
/// account, the 16 MiB it held before otherwise.
fn answer_to_a_busy_worker(workers: u32, gap: Duration) -> i64 {
    let t0 = Instant::now();
    let controller = cluster(workers, t0);
    let t1 = t0 + Duration::from_secs(1);
    assert_eq!(
        controller.sync(running(100, 2, 0), t1).quota_bytes,
        16 * MIB
    );
    controller.sync(running(100, 3, 32), t1 + gap).quota_bytes
}

#[test]
fn quota_recomputations_are_spaced_by_the_workers_beyond_128() {
    let micros = Duration::from_micros;
    // Up to 128 workers, every sync recomputes.
    assert_eq!(answer_to_a_busy_worker(128, micros(0)), 48 * MIB);
    // One worker more and they are 10 us apart.
    assert_eq!(answer_to_a_busy_worker(129, micros(9)), 16 * MIB);
    assert_eq!(answer_to_a_busy_worker(129, micros(10)), 48 * MIB);
    // 72 workers more: 720 us.
    assert_eq!(answer_to_a_busy_worker(200, micros(719)), 16 * MIB);
    assert_eq!(answer_to_a_busy_worker(200, micros(720)), 48 * MIB);
}

#[test]
fn a_stale_answer_is_corrected_by_the_next_sync() {
    let t0 = Instant::now();
    let controller = cluster(200, t0);
    let t1 = t0 + Duration::from_secs(1);
    assert_eq!(
        controller.sync(running(100, 2, 0), t1).quota_bytes,
        16 * MIB
    );
    let t2 = t1 + Duration::from_micros(100);
    assert_eq!(
        controller.sync(running(100, 3, 32), t2).quota_bytes,
        16 * MIB
    );
    // A worker syncs again no sooner than 100 ms later.
    let t3 = t2 + Duration::from_millis(100);
    assert_eq!(
        controller.sync(running(100, 4, 32), t3).quota_bytes,
        48 * MIB
    );
}

/// The quota of the last recomputation, less what it was for tasks the
/// worker has finished since. Kept, it would be room for the next task on a
/// worker that already runs one, and the dispatcher would send it there
/// instead of to a worker that runs nothing.
#[test]
fn a_spaced_answer_does_not_keep_quota_for_tasks_that_have_finished() {
    let t0 = Instant::now();
    let controller = cluster(200, t0);
    let t1 = t0 + Duration::from_secs(1);
    let two_tasks = WorkerUsage {
        used_bytes: 32 * MIB,
        ..usage(100, 2)
    };
    assert_eq!(controller.sync(two_tasks, t1).quota_bytes, 32 * MIB);
    let t2 = t1 + Duration::from_micros(100);
    assert_eq!(
        controller.sync(running(100, 3, 0), t2).quota_bytes,
        16 * MIB
    );
    // Quota for work it has is not taken away between recomputations.
    let t3 = t2 + Duration::from_micros(100);
    assert_eq!(
        controller.sync(running(100, 4, 0), t3).quota_bytes,
        16 * MIB
    );
}

#[test]
fn the_spacing_stays_below_the_time_between_two_syncs_of_a_worker() {
    let t0 = Instant::now();
    // Far enough beyond 128 that the per-worker spacing alone would be
    // 200 ms, twice the time between two syncs of one worker.
    let controller = cluster(20_128, t0);
    let t1 = t0 + Duration::from_secs(1);
    assert_eq!(
        controller.sync(running(100, 2, 0), t1).quota_bytes,
        16 * MIB
    );
    let t2 = t1 + Duration::from_millis(20);
    assert_eq!(
        controller.sync(running(100, 3, 32), t2).quota_bytes,
        16 * MIB
    );
    // The same worker's next sync, even if it arrives 30 ms early.
    let t3 = t2 + Duration::from_millis(70);
    assert_eq!(
        controller.sync(running(100, 4, 32), t3).quota_bytes,
        48 * MIB
    );
}

#[test]
fn an_idle_worker_with_new_work_does_not_wait_for_a_spaced_recomputation() {
    let t0 = Instant::now();
    let controller = cluster(200, t0);
    let t1 = t0 + Duration::from_secs(1);
    assert_eq!(
        controller.sync(running(100, 2, 0), t1).quota_bytes,
        16 * MIB
    );
    // 100 us later, well inside the spacing, a worker that holds no quota
    // and runs nothing reports a task. Answered from the last recomputation
    // it would start nothing until it asks again.
    let t2 = t1 + Duration::from_micros(100);
    assert_eq!(
        controller.sync(waiting(150, 2, 16), t2).quota_bytes,
        16 * MIB
    );
    assert_eq!(controller.state.lock().allocated_at, Some(t2));
}

#[test]
fn a_worker_the_budget_has_nothing_for_does_not_force_recomputations() {
    let t0 = Instant::now();
    let controller = cluster(200, t0);
    // The 64 MiB budget holds four 16 MiB tasks. Six idle workers report
    // one each, 10 us apart: each report is new work on a worker without
    // quota, so each is recomputed for, and the last two get nothing.
    let mut now = t0 + Duration::from_secs(1);
    let mut quotas = Vec::new();
    for id in 141..=146 {
        now += Duration::from_micros(10);
        quotas.push(controller.sync(waiting(id, 2, 16), now).quota_bytes);
    }
    assert_eq!(quotas, [16 * MIB, 16 * MIB, 16 * MIB, 16 * MIB, 0, 0]);
    let recomputed_at = controller.state.lock().allocated_at;
    assert_eq!(recomputed_at, Some(now));

    // One of the two asks again with the same queue. That is not news, and
    // a recomputation would not find it anything.
    now += Duration::from_micros(10);
    assert_eq!(controller.sync(waiting(145, 3, 16), now).quota_bytes, 0);
    assert_eq!(controller.state.lock().allocated_at, recomputed_at);
    // A second task on that worker is.
    now += Duration::from_micros(10);
    controller.sync(waiting(145, 4, 32), now);
    assert_eq!(controller.state.lock().allocated_at, Some(now));
}

#[test]
fn silent_workers_leave_by_their_own_last_report() {
    let t0 = Instant::now();
    let controller = cluster(3, t0);
    // Workers 1 and 2 keep reporting; worker 3 went silent at t0.
    let mut now = t0;
    for seq in 2..=5 {
        now += Duration::from_secs(1);
        controller.sync(usage(1, seq), now);
        controller.sync(usage(2, seq), now);
        assert_eq!(controller.snapshot(now).workers, 3);
    }
    // Exactly the TTL after its last report it is still there; a moment
    // later it is gone, on a tick that no report drives.
    now += Duration::from_secs(1);
    controller.tick(now);
    assert_eq!(controller.snapshot(now).workers, 3);
    now += Duration::from_millis(1);
    controller.tick(now);
    assert_eq!(controller.snapshot(now).workers, 2);
    // The ledger is not scanned again before one of the two that remain
    // can have gone silent for that long, and then it is.
    assert_eq!(
        controller.state.lock().expiry_scan_after,
        t0 + Duration::from_secs(9)
    );
    now = t0 + Duration::from_secs(9) + Duration::from_millis(1);
    controller.tick(now);
    assert_eq!(controller.snapshot(now).workers, 0);
}

/// Not a pass/fail test: it prints how long the controller lock is held by
/// one quota recomputation, one `sync` and one `try_dispatch` at several
/// cluster sizes, the figures behind `ALLOCATION_SPACING_PER_WORKER`. The
/// `sync` and `try_dispatch` columns include building the call's arguments.
/// Run it with
/// `cargo test --release -p curvine-data-transfer --lib -- --ignored --nocapture lock_hold_time`
#[test]
#[ignore = "a measurement, run by hand"]
fn lock_hold_time_by_cluster_size() {
    let report = |id: u32, seq: u64| WorkerUsage {
        used_bytes: (16 + (id % 3) as i64 * 16) * MIB,
        queued_bytes: (id % 5) as i64 * 16 * MIB,
        used_streams: 4 + (id % 3) as i64 * 4,
        queued_streams: (id % 5) as i64 * 4,
        max_task_streams: 4,
        released_bytes_total: seq as i64 * 16 * MIB,
        released_tasks_total: seq,
        completed_bytes_total: seq as i64 * 16 * MIB,
        ..usage(id, seq)
    };
    let micros =
        |started: Instant, count: u64| started.elapsed().as_secs_f64() * 1e6 / count as f64;
    println!("workers  max_connections  recompute us  sync us  try_dispatch us");
    for workers in [50u32, 100, 200, 500, 1000, 2000, 5000] {
        for max_connections in [0i64, 30_000] {
            let mut now = Instant::now();
            let controller = ConcurrencyController::new(
                ControllerConf {
                    min_bytes: workers as i64 * 24 * MIB,
                    max_bytes: workers as i64 * 64 * MIB,
                    max_connections,
                    ..conf()
                },
                "c1",
                now,
            );
            for id in 1..=workers {
                controller.sync(report(id, 1), now);
            }
            // Every worker syncing ten times a second, for two seconds.
            let step = Duration::from_millis(100) / workers;
            let started = Instant::now();
            for seq in 2..22 {
                for id in 1..=workers {
                    now += step;
                    controller.sync(report(id, seq), now);
                }
            }
            let sync = micros(started, 20 * workers as u64);

            let started = Instant::now();
            for _ in 0..50 {
                controller.state.lock().allocate(now);
            }
            let recompute = micros(started, 50);

            let candidates: Vec<u32> = (1..=workers).collect();
            let started = Instant::now();
            for _ in 0..2000 {
                if let Dispatch::Worker(id) = controller.try_dispatch(&candidates, price(16), now) {
                    controller.undo_dispatch(id, price(16));
                }
            }
            let dispatch = micros(started, 2000);
            println!(
                "{workers:7}  {max_connections:15}  {recompute:12.1}  {sync:7.1}  {dispatch:15.1}"
            );
        }
    }
}
