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

#[test]
fn a_full_budget_blocks_dispatch_until_work_is_released() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller.sync(usage(2, 1), t0);

    // 64 MiB budget, 16 MiB tasks: four fit, the fifth does not.
    let mut placed = Vec::new();
    for _ in 0..4 {
        match dispatch(&controller, &[1, 2], price(16), t0) {
            Dispatch::Worker(id) => placed.push(id),
            other => panic!("expected a worker, got {other:?}"),
        }
    }
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    // Least-loaded placement spreads the four tasks evenly.
    assert_eq!(placed.iter().filter(|id| **id == 1).count(), 2);

    // The workers report the tasks as in flight: still full.
    let t1 = t0 + Duration::from_secs(1);
    for id in [1, 2] {
        controller.sync(
            WorkerUsage {
                used_bytes: 32 * MIB,
                peak_bytes: 32 * MIB,
                used_streams: 8,
                ..usage(id, 3)
            },
            t1,
        );
    }
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t1),
        Dispatch::Blocked(BlockReason::Budget)
    );
    assert_eq!(controller.headroom_bytes(t1), 0);

    // One task finishes on worker 1: exactly one more may go, and it goes
    // to the worker that has room.
    let t2 = t1 + Duration::from_secs(1);
    controller.sync(
        WorkerUsage {
            used_bytes: 16 * MIB,
            released_bytes_total: 16 * MIB,
            released_tasks_total: 1,
            completed_bytes_total: 64 * MIB,
            ..usage(1, 4)
        },
        t2,
    );
    // Releasing 16 MiB in one second leaves a small drain horizon, but
    // not a second task's worth.
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t2),
        Dispatch::Worker(1)
    );
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), t2),
        Dispatch::Blocked(BlockReason::Budget)
    );
}

#[test]
fn an_idle_cluster_takes_a_task_larger_than_the_budget() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    assert_eq!(
        dispatch(&controller, &[1], price(1024), t0),
        Dispatch::Worker(1)
    );
    assert_eq!(
        dispatch(&controller, &[1], price(1), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
}

#[test]
fn a_rejected_dispatch_is_given_back() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    assert_eq!(
        controller.try_dispatch(&[1], price(64), t0),
        Dispatch::Worker(1)
    );
    assert_eq!(controller.headroom_bytes(t0), 0);
    controller.undo_dispatch(1, price(64));
    assert_eq!(controller.headroom_bytes(t0), 64 * MIB);
}

#[test]
fn fast_draining_workers_keep_a_queue_and_slow_ones_do_not() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    // Worker 1 holds a full budget of 4 MiB tasks and finishes 200 MiB of
    // them per second.
    let mut released = 0;
    let mut now = t0;
    for seq in 2..12 {
        now += Duration::from_secs(1);
        released += 200 * MIB;
        controller.sync(
            WorkerUsage {
                used_bytes: 64 * MIB,
                peak_bytes: 64 * MIB,
                released_bytes_total: released,
                max_task_bytes: 4 * MIB,
                ..usage(1, seq)
            },
            now,
        );
    }
    // Two sync intervals of drain: about 400 MiB may queue behind it.
    let headroom = controller.headroom_bytes(now);
    assert!(
        (350 * MIB..=400 * MIB).contains(&headroom),
        "headroom {} MiB",
        headroom / MIB
    );

    // The same budget filled by long tasks that release nothing: no queue.
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    let mut now = t0;
    for seq in 2..12 {
        now += Duration::from_secs(1);
        controller.sync(
            WorkerUsage {
                used_bytes: 64 * MIB,
                peak_bytes: 64 * MIB,
                ..usage(1, seq)
            },
            now,
        );
    }
    assert_eq!(controller.headroom_bytes(now), 0);
    assert_eq!(
        dispatch(&controller, &[1], price(16), now),
        Dispatch::Blocked(BlockReason::Budget)
    );
}

/// The dispatch allowance is what all workers drain in two sync intervals.
/// A task goes out on it only behind a worker that drains a task's worth by
/// itself: behind any other it would wait for quota, not for a slot.
#[test]
fn a_task_is_not_queued_on_the_small_allowances_of_many_workers() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    // Four workers run one 16 MiB task each, the whole budget, and each
    // finishes `rate(worker)` MiB of tasks a second.
    let mut released = [0i64; 4];
    let mut seconds = 0u64;
    let mut run = |rate: fn(u32) -> i64| {
        for _ in 0..12 {
            seconds += 1;
            for id in 1..=4u32 {
                released[id as usize - 1] += rate(id) * MIB;
                controller.sync(
                    WorkerUsage {
                        used_bytes: 16 * MIB,
                        peak_bytes: 16 * MIB,
                        released_bytes_total: released[id as usize - 1],
                        ..usage(id, seconds)
                    },
                    t0 + Duration::from_secs(seconds),
                );
            }
        }
        t0 + Duration::from_secs(seconds)
    };

    // 4 MiB a second each: 8 MiB of allowance per worker and 32 MiB, two
    // tasks' worth, between them.
    let now = run(|_| 4);
    let headroom = controller.headroom_bytes(now);
    assert!(
        (28 * MIB..=32 * MIB).contains(&headroom),
        "headroom {} MiB",
        headroom / MIB
    );
    assert_eq!(
        dispatch(&controller, &[1, 2, 3, 4], price(16), now),
        Dispatch::Blocked(BlockReason::Budget)
    );

    // Worker 3 now finishes a task a second: one queued behind it starts
    // within its next syncs.
    let now = run(|id| if id == 3 { 16 } else { 4 });
    assert_eq!(
        dispatch(&controller, &[1, 2, 3, 4], price(16), now),
        Dispatch::Worker(3)
    );
}

/// A worker frees quota a task at a time. What it drains in two sync
/// intervals counts towards a task on the allowance in whole tasks: a
/// fraction of one, added to a fraction of a task of quota the worker has
/// spare, is no slot for a task.
#[test]
fn drain_counts_towards_the_allowance_in_whole_tasks() {
    // One worker with two 24 MiB tasks running and a third queued, which
    // finishes `rate` MiB of tasks a second. The budget of 64 MiB leaves it
    // 16 MiB that no task fits. Returns where a fourth task goes.
    let fourth = |rate: i64| {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        let mut now = t0;
        for seq in 1..=12u64 {
            now += Duration::from_secs(1);
            controller.sync(
                WorkerUsage {
                    used_bytes: 48 * MIB,
                    peak_bytes: 48 * MIB,
                    queued_bytes: 24 * MIB,
                    max_task_bytes: 24 * MIB,
                    released_bytes_total: seq as i64 * rate * MIB,
                    ..usage(1, seq)
                },
                now,
            );
        }
        dispatch(&controller, &[1], price(24), now)
    };
    // 40 MiB within the horizon: the queued task starts, and the 16 MiB
    // that are left of it and the 16 MiB to spare are not a fourth task.
    assert_eq!(fourth(20), Dispatch::Blocked(BlockReason::Budget));
    // Two tasks within the horizon: the queued one and the fourth.
    assert_eq!(fourth(36), Dispatch::Worker(1));
}

/// The whole tasks are of the size that is placed. A worker that runs one
/// task of 240 MiB and small ones that finish quickly makes room for
/// another small one within the horizon, though for no fraction of the
/// large one.
#[test]
fn drain_is_counted_in_tasks_of_the_size_that_is_placed() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            min_bytes: 256 * MIB,
            ..conf()
        },
        "c1",
        t0,
    );
    // The budget is in use: 240 MiB and four tasks of 4 MiB, of which two
    // finish every second.
    let mut now = t0;
    for seq in 1..=12u64 {
        now += Duration::from_secs(1);
        controller.sync(
            WorkerUsage {
                used_bytes: 256 * MIB,
                peak_bytes: 256 * MIB,
                max_task_bytes: 240 * MIB,
                released_bytes_total: seq as i64 * 8 * MIB,
                ..usage(1, seq)
            },
            now,
        );
    }
    assert_eq!(
        dispatch(&controller, &[1], price(4), now),
        Dispatch::Worker(1)
    );
}

/// On the allowance a task waits for a slot on its worker, and a slot is
/// bytes and connections: a worker that has the bytes and frees no
/// connection soon enough does not hold the task. The byte budget is not
/// what refuses it, and is no larger for it.
#[test]
fn a_task_is_not_queued_behind_a_worker_without_connections_for_it() {
    // Two workers run one task of 16 MiB and 4 requests each, and each
    // finishes 8 MiB of tasks a second: half a task within the horizon.
    // Returns where a third task goes under a cap of `max_connections`,
    // and whether its refusal counts as one by the byte budget.
    let third = |max_connections: i64| {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(
            ControllerConf {
                max_connections,
                ..conf()
            },
            "c1",
            t0,
        );
        let mut now = t0;
        for seq in 1..=12u64 {
            now += Duration::from_secs(1);
            for id in [1, 2] {
                controller.sync(
                    WorkerUsage {
                        used_bytes: 16 * MIB,
                        peak_bytes: 16 * MIB,
                        used_streams: 4,
                        max_task_streams: 4,
                        released_bytes_total: seq as i64 * 8 * MIB,
                        ..usage(id, seq)
                    },
                    now,
                );
            }
        }
        let outcome = dispatch(&controller, &[1, 2], price(16), now);
        let blocked = controller.state.lock().window_blocked;
        (outcome, blocked)
    };
    // The cap is in use. Each worker has quota for 32 MiB, and what the two
    // drain together passes the dispatch gate in bytes and in connections.
    assert_eq!(third(8), (Dispatch::Blocked(BlockReason::Budget), false));
    // A cap with room for the task: it goes to the worker that has it.
    assert!(matches!(third(12), (Dispatch::Worker(_), false)));
}

#[test]
fn quotas_follow_demand_and_sum_to_the_budget() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(usage(1, 1), t0);
    controller.sync(usage(2, 1), t0);
    controller.sync(usage(3, 1), t0);
    let busy = WorkerUsage {
        used_bytes: 16 * MIB,
        queued_bytes: 200 * MIB,
        ..usage(1, 2)
    };
    let light = WorkerUsage {
        used_bytes: 8 * MIB,
        ..usage(2, 2)
    };
    controller.sync(busy.clone(), t0);
    controller.sync(light.clone(), t0);
    let idle = controller.sync(usage(3, 2), t0);
    let busy = controller.sync(WorkerUsage { seq: 3, ..busy }, t0);
    let light = controller.sync(WorkerUsage { seq: 3, ..light }, t0);
    // 64 MiB against 16 + 8 MiB in flight and a 200 MiB queue of 16 MiB
    // tasks: running work keeps its bytes, the queue gets the two whole
    // tasks that fit, and the 8 MiB left, which is not a task for an
    // idle worker, is room on the busy one.
    assert_eq!(light.quota_bytes, 8 * MIB);
    assert_eq!(idle.quota_bytes, 0);
    assert_eq!(busy.quota_bytes, 56 * MIB);
    assert_eq!(busy.quota_streams, UNLIMITED_STREAMS);
}

#[test]
fn the_connection_cap_gates_dispatch_and_keeps_work_where_the_connections_are() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_connections: 8,
            ..conf()
        },
        "c1",
        t0,
    );
    for id in [1, 2, 3] {
        controller.sync(usage(id, 1), t0);
    }
    // 16 MiB tasks of 4 requests: the 64 MiB budget would take four, the
    // cap takes two.
    let first = dispatch(&controller, &[1, 2, 3], price(16), t0);
    let second = dispatch(&controller, &[1, 2, 3], price(16), t0);
    assert!(matches!(first, Dispatch::Worker(_)));
    assert!(matches!(second, Dispatch::Worker(_)));
    assert_ne!(first, second);
    assert_eq!(
        dispatch(&controller, &[1, 2, 3], price(16), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    // A cap that holds dispatch back is no reason to grow the byte budget.
    assert!(!controller.state.lock().window_blocked);
}

#[test]
fn connection_cap_is_split_like_the_budget() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_connections: 100,
            ..conf()
        },
        "c1",
        t0,
    );
    controller.sync(usage(1, 1), t0);
    let hungry = WorkerUsage {
        used_streams: 50,
        queued_streams: 500,
        max_task_streams: 4,
        ..usage(2, 1)
    };
    controller.sync(hungry.clone(), t0);
    let idle = controller.sync(usage(1, 2), t0);
    let hungry = controller.sync(WorkerUsage { seq: 2, ..hungry }, t0);
    // The worker with work gets the whole cap; the idle one has no need
    // and nothing is left over for headroom.
    assert_eq!(idle.quota_streams, 0);
    assert_eq!(hungry.quota_streams, 100);
}

#[test]
fn a_task_larger_than_the_budget_makes_the_cluster_drain_for_it() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    let running = |used_mib: i64, seq: u64| WorkerUsage {
        used_bytes: used_mib * MIB,
        peak_bytes: used_mib * MIB,
        ..usage(1, seq)
    };
    controller.sync(running(32, 1), t0);
    // 256 MiB does not fit a 64 MiB budget next to anything else.
    assert_eq!(
        dispatch(&controller, &[1], price(256), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    // Small tasks would fit, but while they keep flowing the cluster
    // never empties: they wait behind the large one.
    assert_eq!(
        dispatch(&controller, &[1], price(16), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    let t1 = t0 + Duration::from_secs(1);
    controller.sync(running(0, 2), t1);
    assert_eq!(
        dispatch(&controller, &[1], price(16), t1),
        Dispatch::Blocked(BlockReason::Budget)
    );
    assert_eq!(
        dispatch(&controller, &[1], price(256), t1),
        Dispatch::Worker(1)
    );

    // A large task nobody asks for any more does not hold the rest back.
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    controller.sync(running(32, 1), t0);
    assert_eq!(
        dispatch(&controller, &[1], price(256), t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    let later = t0 + Duration::from_secs(4);
    controller.sync(running(32, 2), later);
    let later = later + Duration::from_secs(4);
    controller.sync(running(32, 3), later);
    assert_eq!(
        dispatch(&controller, &[1], price(16), later),
        Dispatch::Worker(1)
    );
}

#[test]
fn a_task_with_more_requests_than_the_cap_makes_the_cluster_drain_for_it() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_connections: 16,
            ..conf()
        },
        "c1",
        t0,
    );
    let running = |streams: i64, seq: u64| WorkerUsage {
        used_bytes: streams * MIB,
        peak_bytes: streams * MIB,
        used_streams: streams,
        ..usage(1, seq)
    };
    let wide = TaskPrice {
        bytes: 16 * MIB,
        streams: 32,
    };
    let narrow = TaskPrice {
        bytes: 8 * MIB,
        streams: 8,
    };
    controller.sync(running(8, 1), t0);
    assert_eq!(
        dispatch(&controller, &[1], wide, t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    // Eight more requests would fit the cap, and would keep it busy.
    assert_eq!(
        dispatch(&controller, &[1], narrow, t0),
        Dispatch::Blocked(BlockReason::Budget)
    );
    let t1 = t0 + Duration::from_secs(1);
    controller.sync(running(0, 2), t1);
    assert_eq!(
        dispatch(&controller, &[1], narrow, t1),
        Dispatch::Blocked(BlockReason::Budget)
    );
    assert_eq!(dispatch(&controller, &[1], wide, t1), Dispatch::Worker(1));
}
