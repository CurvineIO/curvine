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

//! The dispatch gate: whether one more task may go out, and to which worker.

use super::ledger::{Demand, OnAllowance, Unacked};
use super::types::{BlockReason, Dispatch, TaskPrice, UNLIMITED_STREAMS};
use super::ConcurrencyController;
use std::time::Instant;

impl ConcurrencyController {
    /// Decide whether a task of `price` may be dispatched now, and to which of
    /// `candidates`. A granted dispatch is charged to the worker until its
    /// reports include the task; call [`Self::undo_dispatch`] if the worker
    /// does not accept it.
    pub fn try_dispatch(&self, candidates: &[u32], price: TaskPrice, now: Instant) -> Dispatch {
        let mut state = self.state.lock();
        state.tick(now);
        if state.paused {
            return Dispatch::Blocked(BlockReason::Paused);
        }
        if state.conflict_active(now) {
            return Dispatch::Blocked(BlockReason::Conflict);
        }
        let sync_interval = state.conf.sync_interval;
        let known = candidates
            .iter()
            .filter(|id| state.workers.contains_key(id))
            .count();
        let live: Vec<u32> = candidates
            .iter()
            .copied()
            .filter(|id| {
                state
                    .workers
                    .get(id)
                    .is_some_and(|entry| entry.refusing_until.is_none_or(|until| until <= now))
            })
            .collect();
        if live.is_empty() {
            return Dispatch::Blocked(if known == 0 {
                BlockReason::NoWorker
            } else {
                BlockReason::Busy
            });
        }
        let (outstanding, horizon) = state.outstanding_and_horizon();
        let room = state.target.saturating_add(horizon);
        if state
            .oversized_waiting
            .is_some_and(|(at, _)| now.saturating_duration_since(at) > state.conf.quota_ttl)
        {
            // Whoever asked for it has stopped asking.
            state.oversized_waiting = None;
        }
        // A task larger than the whole budget, or with more requests than
        // the connection cap, runs alone, when nothing else does. With other
        // work always flowing that moment would never come, so once such a
        // task has been refused nothing smaller is dispatched until the
        // cluster has drained and it has gone out.
        let behind_oversized = state.oversized_waiting.is_some_and(|(_, waiting)| {
            price.bytes < waiting.bytes || price.streams < waiting.streams
        });
        let bytes_full = outstanding > 0 && outstanding.saturating_add(price.bytes) > room;
        // The connection cap gates dispatch like the byte budget does: what
        // is outstanding may exceed it by what the workers drain anyway.
        let stream_cap = state.connection_cap();
        let streams: Vec<Demand> = match stream_cap {
            Some(_) => state
                .workers
                .values()
                .map(|entry| entry.streams(sync_interval))
                .collect(),
            None => Vec::new(),
        };
        let stream_room = stream_cap.map(|cap| {
            let horizon: i64 = streams.iter().map(|demand| demand.horizon).sum();
            cap.saturating_add(horizon)
        });
        let streams_full = stream_room.is_some_and(|room| {
            let outstanding: i64 = streams.iter().map(Demand::outstanding).sum();
            outstanding > 0 && outstanding.saturating_add(price.streams) > room
        });
        if behind_oversized || bytes_full || streams_full {
            let oversized =
                price.bytes > room || stream_room.is_some_and(|room| price.streams > room);
            if !behind_oversized && oversized {
                state.oversized_waiting = Some((now, price));
            }
            // Only a refusal by the byte budget itself says it may be too
            // small: not waiting for the cluster to drain, not the cap.
            state.window_blocked |= bytes_full && !behind_oversized;
            state.dispatch_blocked_budget += 1;
            return Dispatch::Blocked(BlockReason::Budget);
        }
        state.oversized_waiting = None;
        // Where the task starts soonest:
        // 1. a worker whose quota already has room for it;
        // 2. when the budget itself still has room for it, the least loaded
        //    worker: it has no quota for the task yet and gets it at its next
        //    sync, which the task's arrival triggers (in a cluster large
        //    enough to space out its quota recomputations, a sync later
        //    when the worker is already running something). This is how a
        //    growing budget spreads over the workers;
        // 3. otherwise the budget is in use and the task goes out on the
        //    dispatch allowance: behind running work on a worker that holds
        //    quota, where the local gate admits it the moment a task
        //    finishes. An idle worker would hold it without ever being owed a
        //    quota for it. The worker must itself drain what the task
        //    needs, in bytes and in connections, before its next syncs: the
        //    allowance is the sum over all workers, and many small shares of
        //    it are not a place for a task. The task holds no claim on the
        //    budget while it waits there: it starts on room that its own
        //    worker frees. With a claim it would take the quota of whoever
        //    finishes a task next, and since it is behind a worker that
        //    already runs several, task by task the budget would gather
        //    on a few workers while the others idle. While the budget
        //    covers what runs, a slot that a worker frees is headroom,
        //    which goes to whoever holds least.
        // The cursor rotates ties so equal workers share the load.
        let needed: i64 = state
            .workers
            .values()
            .map(|entry| entry.bytes(sync_interval).need())
            .sum();
        let bytes_have_room = needed.saturating_add(price.bytes) <= state.target;
        let budget_has_room = bytes_have_room
            && stream_cap.is_none_or(|cap| {
                let needed: i64 = streams.iter().map(Demand::need).sum();
                needed.saturating_add(price.streams) <= cap
            });
        // Nothing outstanding: the task runs alone, whatever its price.
        let on_allowance = !budget_has_room && outstanding > 0;
        state.cursor = state.cursor.wrapping_add(1);
        let offset = state.cursor % live.len();
        let (rank, chosen) = (0..live.len())
            .map(|i| live[(i + offset) % live.len()])
            .map(|id| {
                let entry = &state.workers[&id];
                let outstanding = entry.outstanding_bytes();
                let fits = entry.sent_bytes.saturating_sub(outstanding) >= price.bytes
                    && (entry.sent_streams == UNLIMITED_STREAMS
                        || entry
                            .sent_streams
                            .saturating_sub(entry.outstanding_streams())
                            >= price.streams);
                let rank = if fits {
                    (0, outstanding)
                } else if !on_allowance {
                    (1, outstanding)
                } else {
                    // What the worker's quotas still lack for the task
                    // once it has drained for two sync intervals.
                    let short = outstanding
                        .saturating_add(price.bytes)
                        .saturating_sub(entry.sent_bytes)
                        .saturating_sub(entry.bytes(sync_interval).released(price.bytes));
                    let short_streams = if entry.sent_streams == UNLIMITED_STREAMS {
                        0
                    } else {
                        let streams = entry.streams(sync_interval);
                        streams
                            .outstanding()
                            .saturating_add(price.streams)
                            .saturating_sub(entry.sent_streams)
                            .saturating_sub(streams.released(price.streams))
                    };
                    let holds = entry.sent_bytes > 0 && short <= 0 && short_streams <= 0;
                    (if holds { 1 } else { 2 }, short)
                };
                (rank, id)
            })
            .min_by_key(|(rank, _)| *rank)
            .expect("live is not empty");
        if rank.0 == 2 {
            // The budget is taken, and no worker makes room for the task
            // soon enough to hold it. As above, only a refusal by the byte
            // budget says that it may be too small.
            state.window_blocked |= !bytes_have_room;
            state.dispatch_blocked_budget += 1;
            return Dispatch::Blocked(BlockReason::Budget);
        }
        // On the allowance the task waits for room that this worker frees,
        // where its running tasks are such that they will; see
        // [`Demand::frees_room_for`]. Otherwise, and when it fits a quota
        // or the budget has room for it, it is given its quota at one of
        // the worker's next syncs, as a queued task is.
        let entry = state.workers.get_mut(&chosen).expect("chosen is live");
        let waits =
            on_allowance && rank.0 == 1 && entry.bytes(sync_interval).frees_room_for(price.bytes);
        entry.unacked.push(Unacked {
            price,
            dispatched_at: now,
            taken_at_seq: None,
            on_allowance: waits,
        });
        if waits {
            entry
                .on_allowance
                .push_back(OnAllowance { price, since: now });
        }
        Dispatch::Worker(chosen)
    }

    /// The worker took a dispatched task. From its next reports on the task
    /// is theirs to account for. Until this is called the charge made by
    /// [`Self::try_dispatch`] stands, for up to `quota_ttl`.
    pub fn confirm_dispatch(&self, worker_id: u32, price: TaskPrice) {
        let mut state = self.state.lock();
        if let Some(entry) = state.workers.get_mut(&worker_id) {
            let seq = entry.usage.seq;
            if let Some(task) = entry
                .unacked
                .iter_mut()
                .find(|task| task.taken_at_seq.is_none() && task.price == price)
            {
                task.taken_at_seq = Some(seq);
            }
        }
    }

    /// Give back a dispatch that did not reach the worker.
    pub fn undo_dispatch(&self, worker_id: u32, price: TaskPrice) {
        let mut state = self.state.lock();
        if let Some(entry) = state.workers.get_mut(&worker_id) {
            if let Some(index) = entry
                .unacked
                .iter()
                .rposition(|task| task.taken_at_seq.is_none() && task.price == price)
            {
                let task = entry.unacked.swap_remove(index);
                let waiting = entry
                    .on_allowance
                    .iter()
                    .rposition(|waiting| task.on_allowance && waiting.price == price);
                if let Some(index) = waiting {
                    entry.on_allowance.remove(index);
                }
            }
        }
    }

    /// Give back a dispatch the worker refused because its own queue is full,
    /// and leave that worker alone until it has had time to drain.
    pub fn reject_dispatch(&self, worker_id: u32, price: TaskPrice, now: Instant) {
        self.undo_dispatch(worker_id, price);
        let mut state = self.state.lock();
        let pause = state.conf.sync_interval;
        if let Some(entry) = state.workers.get_mut(&worker_id) {
            entry.refusing_until = Some(now + pause);
        }
    }

    /// Bytes that may still be dispatched before the budget blocks: what
    /// the budget has free and the dispatch allowance. A task goes out on
    /// the allowance only behind a worker that drains that much by itself,
    /// so [`Self::try_dispatch`] may refuse a task smaller than this.
    pub fn headroom_bytes(&self, now: Instant) -> i64 {
        let mut state = self.state.lock();
        state.tick(now);
        let (outstanding, horizon) = state.outstanding_and_horizon();
        state
            .target
            .saturating_add(horizon)
            .saturating_sub(outstanding)
            .max(0)
    }
}
