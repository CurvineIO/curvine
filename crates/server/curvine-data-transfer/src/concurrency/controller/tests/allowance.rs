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

//! A task that goes out on the dispatch allowance waits for room on its own
//! worker. It does not take the slot that another worker frees.

use super::*;

/// Two workers under a budget of four tasks of 16 MiB. Worker 1 runs three
/// of them and finishes one every second. Worker 2 runs the fourth.
struct Pair {
    controller: ConcurrencyController,
    now: Instant,
    seq: u64,
    released: i64,
}

impl Pair {
    fn new() -> Self {
        let now = Instant::now();
        let mut pair = Self {
            controller: ConcurrencyController::new(conf(), "c1", now),
            now,
            seq: 0,
            released: 0,
        };
        for _ in 0..12 {
            assert_eq!(pair.second(16, 0, 16), (48 * MIB, 16 * MIB));
        }
        pair
    }

    /// One second later. Worker 1 still runs three tasks, has finished
    /// `finished` MiB of tasks since and has `queued` MiB waiting; worker 2
    /// runs `other` MiB. Returns the quotas of the two.
    fn second(&mut self, finished: i64, queued: i64, other: i64) -> (i64, i64) {
        self.now += Duration::from_secs(1);
        self.seq += 1;
        self.released += finished * MIB;
        let first = WorkerUsage {
            used_bytes: 48 * MIB,
            peak_bytes: 48 * MIB,
            queued_bytes: queued * MIB,
            released_bytes_total: self.released,
            ..usage(1, self.seq)
        };
        self.controller.sync(first.clone(), self.now);
        let second = self.controller.sync(
            WorkerUsage {
                used_bytes: other * MIB,
                peak_bytes: other * MIB,
                ..usage(2, self.seq)
            },
            self.now,
        );
        // The quota of worker 1 as it is after the report of worker 2.
        let first = self.controller.sync(first, self.now);
        (first.quota_bytes, second.quota_bytes)
    }

    /// A fifth task goes out. The budget is taken, and worker 1 is the one
    /// that makes room for a task within two sync intervals.
    fn fifth_task(&self) {
        assert_eq!(
            dispatch(&self.controller, &[1, 2], price(16), self.now),
            Dispatch::Worker(1)
        );
    }
}

#[test]
fn a_task_on_the_allowance_does_not_take_the_slot_another_worker_frees() {
    let mut pair = Pair::new();
    pair.fifth_task();
    // It is worker 2 that finishes a task first. The task behind worker 1
    // waits there, in the report of worker 1 and, for two reports, in what
    // was charged to it at dispatch. The slot stays where it was freed.
    assert_eq!(pair.second(0, 16, 0), (48 * MIB, 16 * MIB));
    // Worker 1 finishes a task and starts the one that waited. The next
    // one goes to worker 2, which has the room.
    assert_eq!(pair.second(16, 0, 0), (48 * MIB, 16 * MIB));
    assert_eq!(
        dispatch(&pair.controller, &[1, 2], price(16), pair.now),
        Dispatch::Worker(2)
    );
}

/// The room the task went out for does not come: worker 1 finishes nothing
/// more. After six sync intervals the task is a queued task like any other,
/// and is given the quota that worker 2 does not use.
#[test]
fn a_task_that_has_waited_on_the_allowance_for_too_long_is_given_quota() {
    let mut pair = Pair::new();
    pair.fifth_task();
    for _ in 0..6 {
        assert_eq!(pair.second(0, 16, 0), (48 * MIB, 16 * MIB));
    }
    assert_eq!(pair.second(0, 16, 0), (64 * MIB, 0));
}

/// The dispatch does not reach worker 1 and is given back. A task that
/// worker 1 has queued otherwise is not taken for one that waits on the
/// allowance: it needs quota as soon as the running tasks do not make room
/// for it.
#[test]
fn a_dispatch_that_is_given_back_leaves_nothing_waiting() {
    let mut pair = Pair::new();
    assert_eq!(
        pair.controller.try_dispatch(&[1, 2], price(16), pair.now),
        Dispatch::Worker(1)
    );
    pair.controller.undo_dispatch(1, price(16));
    assert_eq!(pair.second(0, 16, 0), (48 * MIB, 16 * MIB));
    assert_eq!(pair.second(0, 16, 0), (64 * MIB, 0));
}

/// The task that waited has started: worker 1 has finished two tasks since,
/// and its queue is empty. A task in its queue after that is another one,
/// and needs quota once the running tasks do not make room for it.
#[test]
fn a_task_that_has_started_no_longer_waits() {
    let mut pair = Pair::new();
    pair.fifth_task();
    for _ in 0..2 {
        assert_eq!(pair.second(16, 0, 16), (48 * MIB, 16 * MIB));
    }
    assert_eq!(pair.second(0, 16, 0), (48 * MIB, 16 * MIB));
    assert_eq!(pair.second(0, 16, 0), (64 * MIB, 0));
}

/// A task that the budget has room for is not on the allowance, though it
/// is queued behind a running task: it is given the quota it went out for.
#[test]
fn a_task_the_budget_has_room_for_is_given_quota_behind_running_work() {
    let t0 = Instant::now();
    let controller = ConcurrencyController::new(conf(), "c1", t0);
    let report = |id: u32, seq: u64, used: i64, queued: i64, now: Instant| {
        let usage = WorkerUsage {
            used_bytes: used * MIB,
            peak_bytes: used * MIB,
            queued_bytes: queued * MIB,
            ..usage(id, seq)
        };
        controller.sync(usage, now).quota_bytes
    };
    // Worker 1 runs two tasks of 16 MiB and worker 2 one, and none of them
    // ends soon. Worker 3 is idle, and not a worker this job's tasks go to.
    let mut now = t0;
    for seq in 1..=3 {
        now += Duration::from_secs(1);
        report(1, seq, 32, 0, now);
        report(2, seq, 16, 0, now);
        report(3, seq, 0, 0, now);
    }
    // The budget holds four tasks: the fourth goes to the one of the two
    // that runs less.
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), now),
        Dispatch::Worker(2)
    );
    now += Duration::from_secs(1);
    assert_eq!(report(2, 4, 16, 16, now), 32 * MIB);
}

/// The connection cap is what is full, and there are bytes to spare: four
/// tasks of four requests under `max_connections = 16`. The fifth task
/// waits behind worker 1 for its connections as it does for its bytes, and
/// the four that worker 2 frees stay with worker 2.
#[test]
fn a_task_on_the_allowance_does_not_take_the_connections_another_worker_frees() {
    let mut now = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            max_connections: 16,
            min_bytes: 128 * MIB,
            ..conf()
        },
        "c1",
        now,
    );
    let mut released = 0;
    // One second later: what worker 1 has finished and has queued, in
    // tasks, and what worker 2 runs. Returns their connection quotas.
    let mut second = |now: Instant, seq: u64, finished: i64, queued: i64, other: i64| {
        released += finished * 16 * MIB;
        let first = WorkerUsage {
            used_bytes: 48 * MIB,
            peak_bytes: 48 * MIB,
            used_streams: 12,
            queued_bytes: queued * 16 * MIB,
            queued_streams: queued * 4,
            max_task_streams: 4,
            released_bytes_total: released,
            ..usage(1, seq)
        };
        controller.sync(first.clone(), now);
        let second = controller.sync(
            WorkerUsage {
                used_bytes: other * 16 * MIB,
                peak_bytes: other * 16 * MIB,
                used_streams: other * 4,
                max_task_streams: 4,
                ..usage(2, seq)
            },
            now,
        );
        let first = controller.sync(first, now);
        (first.quota_streams, second.quota_streams)
    };
    for seq in 1..=12 {
        now += Duration::from_secs(1);
        assert_eq!(second(now, seq, 1, 0, 1), (12, 4));
    }
    assert_eq!(
        dispatch(&controller, &[1, 2], price(16), now),
        Dispatch::Worker(1)
    );
    now += Duration::from_secs(1);
    assert_eq!(second(now, 13, 0, 1, 0), (12, 4));
}

/// Worker 1 runs one task of 240 MiB and has just finished small ones: its
/// drain rate says that it makes room, and a task of 1 MiB goes out behind
/// it while the budget is taken. Nothing but the large task runs there, and
/// that one ends in minutes. The small task does not wait for it: it asks
/// for quota as a queued task does, and has it when another worker's large
/// task ends, before that room goes out as headroom.
#[test]
fn a_small_task_behind_one_large_task_does_not_wait_for_it() {
    let mut now = Instant::now();
    let controller = ConcurrencyController::new(
        ControllerConf {
            min_bytes: 512 * MIB,
            ..conf()
        },
        "c1",
        now,
    );
    let small = TaskPrice {
        bytes: MIB,
        streams: 1,
    };
    let mut released = 0;
    // One second later: what worker 1 has finished and has queued, in MiB,
    // and what worker 3 runs. Worker 2 runs a task of 16 MiB and has
    // another queued. Returns the quota of worker 1.
    let mut second = |now: Instant, seq: u64, finished: i64, queued: i64, third: i64| {
        released += finished * MIB;
        let report = |id: u32, used: i64, queued: i64, largest: i64| WorkerUsage {
            used_bytes: used * MIB,
            peak_bytes: used * MIB,
            queued_bytes: queued * MIB,
            max_task_bytes: largest * MIB,
            ..usage(id, seq)
        };
        let first = WorkerUsage {
            released_bytes_total: released,
            ..report(1, 240, queued, 240)
        };
        controller.sync(first.clone(), now);
        controller.sync(report(2, 16, 16, 16), now);
        controller.sync(report(3, third, 0, 240), now);
        controller.sync(first, now).quota_bytes
    };
    for seq in 1..=12 {
        now += Duration::from_secs(1);
        assert_eq!(second(now, seq, 2, 0, 240), 240 * MIB);
    }
    assert_eq!(
        dispatch(&controller, &[1, 2, 3], small, now),
        Dispatch::Worker(1)
    );
    // The large task of worker 3 ends. Worker 1 finishes nothing more.
    let mut quota = 0;
    for seq in 13..=17 {
        now += Duration::from_secs(1);
        quota = second(now, seq, 0, 1, 0);
    }
    assert_eq!(quota, 241 * MIB);
}
