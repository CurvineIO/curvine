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

//! The ledger: what each worker last reported, what has been dispatched to it
//! since, and the load that adds up to in each dimension of the budget.

use super::allocation::need;
use super::types::{TaskPrice, WorkerUsage};
use super::State;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// A worker keeps this many sync intervals of work queued behind what is in
/// flight, so a slot freed between two syncs does not sit idle.
const HORIZON_SYNC_INTERVALS: f64 = 2.0;
/// A task that went out on the dispatch allowance waits for room that its
/// own worker frees, for up to this many sync intervals: three times what
/// the worker was expected to take. A task that still waits then is a
/// queued task like any other, and is given quota when there is some.
const ALLOWANCE_PATIENCE_SYNC_INTERVALS: u32 = 6;

/// A task charged to a worker whose reports may not include it yet.
pub(super) struct Unacked {
    pub(super) price: TaskPrice,
    pub(super) dispatched_at: Instant,
    /// The worker's sync sequence when it took the task. Until then the
    /// task is on its way and no report can include it.
    pub(super) taken_at_seq: Option<u64>,
    /// It went out on the dispatch allowance; see [`OnAllowance`].
    pub(super) on_allowance: bool,
}

/// A task that went out on the dispatch allowance: the budget was taken,
/// and the task was queued behind a worker whose running tasks make room
/// for it. That room is what it was sent out for, and until it has waited
/// for it for [`ALLOWANCE_PATIENCE_SYNC_INTERVALS`] it asks for no quota.
///
/// Without this the task is a queue like any other as soon as the worker's
/// drain rate, which is an estimate, says that the running tasks do not
/// cover it: a need, which is served before headroom, with the quota of
/// whichever worker finishes a task next. The allowance goes to workers
/// that finish a whole task within two sync intervals, which are those
/// that already run several, so every such task moved a slot from a worker
/// with one or two tasks to one with many, and with tasks of a few seconds
/// the budget gathered on a third of the workers within a minute.
pub(super) struct OnAllowance {
    pub(super) price: TaskPrice,
    pub(super) since: Instant,
}

pub(super) struct WorkerEntry {
    pub(super) session: String,
    pub(super) last_sync: Instant,
    /// Whether this session has already received a grant from this controller.
    pub(super) answered: bool,
    pub(super) usage: WorkerUsage,
    /// Tasks dispatched to the worker that its reports may not include yet.
    pub(super) unacked: Vec<Unacked>,
    /// Price released per second, smoothed.
    pub(super) drain_rate: f64,
    pub(super) window_peak_bytes: i64,
    pub(super) window_peak_streams: i64,
    /// Peak in-flight requests since the last congestion check.
    pub(super) interval_peak_streams: i64,
    pub(super) quota_bytes: i64,
    pub(super) quota_streams: i64,
    /// Quotas the worker was last told, which is what its gates enforce.
    pub(super) sent_bytes: i64,
    pub(super) sent_streams: i64,
    /// The worker refused a task (its own queue is full); no placement on it
    /// until then, so one full worker cannot absorb every attempt.
    pub(super) refusing_until: Option<Instant>,
    /// Since when the worker has had tasks waiting and nothing running.
    pub(super) starved_since: Option<Instant>,
    /// What was queued here when the quotas were last recomputed.
    pub(super) allocated_queue: i64,
    /// What the worker needed when the quotas were last recomputed.
    pub(super) allocated_need: i64,
    /// The queued tasks that went out on the allowance, oldest first.
    pub(super) on_allowance: VecDeque<OnAllowance>,
}

/// A worker's load in one dimension of the budget.
pub(super) struct Demand {
    /// Held by running tasks.
    pub(super) used: i64,
    /// Price of the tasks behind them, including those on their way.
    pub(super) queued: i64,
    /// What the running tasks release before the worker's next sync.
    pub(super) horizon: i64,
    /// Price of the worker's largest task. A task dispatched since the last
    /// report may be larger than anything the worker has told us about.
    pub(super) unit: i64,
    /// Price of the queued tasks that went out on the allowance, and wait
    /// for the running tasks to make room.
    pub(super) waiting: i64,
}

impl Demand {
    pub(super) fn outstanding(&self) -> i64 {
        self.used.saturating_add(self.queued)
    }

    /// The queue that asks for no quota: what the running tasks make room
    /// for by the next sync, or what was sent out to wait for them.
    pub(super) fn covered(&self) -> i64 {
        self.horizon.max(self.waiting)
    }

    pub(super) fn need(&self) -> i64 {
        need(self.used, self.queued, self.covered(), self.unit)
    }

    /// What the running tasks release within the horizon, in whole tasks.
    /// Quota comes back a task at a time: the fraction of a task that the
    /// smoothed rate adds up to is a chance that one finishes in time, not
    /// room for another. The tasks are counted in the size of the one to
    /// be placed, `price`, or in the worker's largest if that is smaller: a
    /// worker whose small tasks finish quickly next to one large task makes
    /// room for another small one.
    pub(super) fn released(&self, price: i64) -> i64 {
        let unit = price.min(self.unit).max(1);
        self.horizon / unit * unit
    }

    /// Whether a task of `price` that is queued here on the dispatch
    /// allowance waits for room that the running tasks free. It does when
    /// it is as large as any task the worker has, or when the worker runs
    /// that much besides its largest task. A small task behind nothing but
    /// one larger task does not: the drain rate that put it there is of
    /// tasks that have ended, and the task that runs ends when it ends, in
    /// minutes for a large object.
    pub(super) fn frees_room_for(&self, price: i64) -> bool {
        price >= self.unit || self.used - self.unit >= price
    }
}

impl WorkerEntry {
    pub(super) fn outstanding_bytes(&self) -> i64 {
        let unacked: i64 = self.unacked.iter().map(|task| task.price.bytes).sum();
        self.usage
            .used_bytes
            .saturating_add(self.usage.queued_bytes)
            .saturating_add(unacked)
    }

    pub(super) fn outstanding_streams(&self) -> i64 {
        let unacked: i64 = self.unacked.iter().map(|task| task.price.streams).sum();
        self.usage
            .used_streams
            .saturating_add(self.usage.queued_streams)
            .saturating_add(unacked)
    }

    pub(super) fn horizon_bytes(&self, sync_interval: Duration) -> i64 {
        (self.drain_rate * HORIZON_SYNC_INTERVALS * sync_interval.as_secs_f64()) as i64
    }

    pub(super) fn bytes(&self, sync_interval: Duration) -> Demand {
        let used = self.usage.used_bytes;
        Demand {
            used,
            queued: self.outstanding_bytes() - used,
            horizon: self.horizon_bytes(sync_interval),
            unit: self
                .unacked
                .iter()
                .map(|task| task.price.bytes)
                .fold(self.usage.max_task_bytes, i64::max),
            waiting: self.waiting().bytes,
        }
    }

    /// The same load counted in requests.
    pub(super) fn streams(&self, sync_interval: Duration) -> Demand {
        let used = self.usage.used_streams;
        let outstanding = self.outstanding_streams();
        let bytes = self.outstanding_bytes();
        // The same share of what is outstanding as in bytes.
        let horizon = if bytes > 0 {
            (self.horizon_bytes(sync_interval) as i128 * outstanding as i128 / bytes as i128) as i64
        } else {
            0
        };
        Demand {
            used,
            queued: outstanding - used,
            horizon,
            unit: self
                .unacked
                .iter()
                .map(|task| task.price.streams)
                .fold(self.usage.max_task_streams, i64::max),
            waiting: self.waiting().streams,
        }
    }

    /// Price of the queued tasks that wait on the allowance, as often as
    /// what is outstanding counts them. A task the worker has taken stays
    /// charged to it until two of its reports have had time to include it,
    /// and those reports may include it already: it is outstanding twice,
    /// and the second time is not a task that waits for quota either.
    fn waiting(&self) -> TaskPrice {
        let twice = self
            .unacked
            .iter()
            .filter(|task| task.on_allowance && task.taken_at_seq.is_some())
            .map(|task| task.price);
        self.on_allowance
            .iter()
            .map(|task| task.price)
            .chain(twice)
            .fold(TaskPrice::default(), |sum, price| TaskPrice {
                bytes: sum.bytes.saturating_add(price.bytes),
                streams: sum.streams.saturating_add(price.streams),
            })
    }

    /// Forget the tasks on the allowance that have started, and those that
    /// have waited for longer than they were sent out to wait.
    fn settle_allowance(&mut self, now: Instant, patience: Duration) {
        self.on_allowance
            .retain(|task| now.saturating_duration_since(task.since) <= patience);
        // What is not queued any more has started. The oldest go first.
        // Which of the queued tasks started is not reported: when it was
        // another one, the entry goes on to stand for a task that is left,
        // which then waits for room as this one would have, and no longer.
        let queued = self.outstanding_bytes() - self.usage.used_bytes;
        let mut waiting: i64 = self.on_allowance.iter().map(|task| task.price.bytes).sum();
        while waiting > queued {
            match self.on_allowance.pop_front() {
                Some(task) => waiting -= task.price.bytes,
                None => break,
            }
        }
    }
}

impl State {
    pub(super) fn record_usage(&mut self, usage: WorkerUsage, now: Instant) {
        let foreign = !usage.controller_id.is_empty() && usage.controller_id != self.id;
        let known_session = self
            .workers
            .get(&usage.worker_id)
            .is_some_and(|entry| entry.session == usage.session);
        if !known_session {
            // First report of this session. A worker that still applies a quota
            // from another controller (this one restarted, or took over from a
            // master that lost leadership) tells where the budget was: resume
            // there instead of ramping from the minimum again.
            if foreign {
                if self.workers.is_empty() {
                    // Nobody in the ledger: whatever budget this controller
                    // remembers is from another era. It starts over, and
                    // takes the budget from the quotas that the workers
                    // report from here on. The first of them need not hold
                    // one: in a cluster with fewer tasks than workers it is
                    // as often a worker without.
                    self.inherit_until = Some(now + self.conf.quota_ttl);
                    self.inherited_bytes = 0;
                    self.inherited_used = 0;
                    self.start_over();
                }
                if self.inherit_until.is_some_and(|until| now <= until) {
                    self.inherited_bytes = self
                        .inherited_bytes
                        .saturating_add(usage.quota_bytes.max(0));
                    self.inherited_used =
                        self.inherited_used.saturating_add(usage.used_bytes.max(0));
                    let resumed = self
                        .inherited_bytes
                        .clamp(self.conf.min_bytes, self.conf.max_bytes);
                    if resumed > self.target {
                        self.set_target(resumed);
                    }
                    if self.target > self.conf.min_bytes {
                        self.resume_probe();
                    }
                }
            }
            // Its totals so far were earned under someone else's windows; they
            // are the baseline, not goodput of this one.
            self.workers.insert(
                usage.worker_id,
                WorkerEntry {
                    session: usage.session.clone(),
                    last_sync: now,
                    answered: false,
                    window_peak_bytes: usage.peak_bytes.max(usage.used_bytes),
                    window_peak_streams: usage.used_streams,
                    interval_peak_streams: usage.used_streams,
                    usage,
                    unacked: Vec::new(),
                    drain_rate: 0.0,
                    quota_bytes: 0,
                    quota_streams: 0,
                    sent_bytes: 0,
                    sent_streams: 0,
                    refusing_until: None,
                    starved_since: None,
                    allocated_queue: 0,
                    allocated_need: 0,
                    on_allowance: VecDeque::new(),
                },
            );
            return;
        }

        let sync_interval = self.conf.sync_interval;
        let entry = self
            .workers
            .get_mut(&usage.worker_id)
            .expect("known session");
        let answered = entry.answered;
        let dt = now.saturating_duration_since(entry.last_sync).as_secs_f64();
        let completed = usage
            .completed_bytes_total
            .saturating_sub(entry.usage.completed_bytes_total)
            .max(0);
        let released = usage
            .released_bytes_total
            .saturating_sub(entry.usage.released_bytes_total)
            .max(0);
        let tasks = usage
            .released_tasks_total
            .saturating_sub(entry.usage.released_tasks_total);
        let errors = usage
            .congestion_errors_total
            .saturating_sub(entry.usage.congestion_errors_total);
        if dt > 0.0 {
            // Time constant of about three sync intervals: long enough to
            // smooth a burst of completions, short enough that a queue of
            // finished small files does not keep work flowing to a worker
            // that has moved on to large ones.
            let alpha = (dt / (3.0 * sync_interval.as_secs_f64().max(0.001))).min(1.0);
            entry.drain_rate += alpha * (released as f64 / dt - entry.drain_rate);
        }
        // A task the worker took after building report `seq` may be missing
        // from report `seq + 1`, which can have been built before it arrived.
        // A task that was never confirmed (the scheduler gave up on it
        // without saying so) is dropped once it is older than a quota.
        let unconfirmed_ttl = self.conf.quota_ttl;
        entry.unacked.retain(|task| match task.taken_at_seq {
            Some(seq) => usage.seq < seq + 2,
            None => now.saturating_duration_since(task.dispatched_at) <= unconfirmed_ttl,
        });
        entry.window_peak_bytes = entry
            .window_peak_bytes
            .max(usage.peak_bytes)
            .max(usage.used_bytes);
        entry.window_peak_streams = entry.window_peak_streams.max(usage.used_streams);
        entry.interval_peak_streams = entry.interval_peak_streams.max(usage.used_streams);
        entry.last_sync = now;
        entry.usage = usage;
        entry.settle_allowance(now, sync_interval * ALLOWANCE_PATIENCE_SYNC_INTERVALS);
        // Tasks are waiting and nothing runs: unless that ends by itself the
        // worker goes to the front of the next allocations.
        let waiting = entry.usage.used_bytes <= 0 && entry.outstanding_bytes() > 0;
        entry.starved_since = waiting.then(|| entry.starved_since.unwrap_or(now));

        self.window_completed += completed;
        self.congestion_completed += completed;
        self.congestion_tasks += tasks;
        self.congestion_new_errors += errors;
        self.congestion_errors += errors;
        if foreign && answered {
            self.note_conflict(now);
        }
    }

    pub(super) fn outstanding_and_horizon(&self) -> (i64, i64) {
        let sync_interval = self.conf.sync_interval;
        self.workers.values().fold((0i64, 0i64), |(o, h), entry| {
            (
                o.saturating_add(entry.outstanding_bytes()),
                h.saturating_add(entry.horizon_bytes(sync_interval)),
            )
        })
    }
}
