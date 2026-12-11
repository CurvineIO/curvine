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

//! What moves the budget: the probe window, the guard rails applied when it
//! closes, and the congestion check that must not wait for it.

use super::{ConcurrencyController, State};
use crate::concurrency::prober::{DropReason, ProbeOutcome, WindowSample};
use std::time::{Duration, Instant};

/// Congestion (retried UFS requests) is checked this often, in sync
/// intervals. It must not wait for a probe window: a cluster far over a
/// connection limit produces errors at once and needs several cuts.
const CONGESTION_CHECK_SYNC_INTERVALS: u32 = 2;
/// Checks skipped after a cut. Requests that were already in flight keep
/// failing and retrying for a while; cutting again on their errors would
/// undershoot.
const CONGESTION_COOLDOWN_CHECKS: u32 = 2;
/// Budget and connection cut when retried requests exceed 1% of a sample's
/// requests, and when they exceed 10%.
const CONGESTION_CUT_PERCENT: i64 = 70;
const CONGESTION_SEVERE_CUT_PERCENT: i64 = 50;
/// Windows without growth after a congestion cut.
const CONGESTION_HOLD_WINDOWS: u32 = 3;
/// Fewer retried requests than this are not a rate. They come several at a
/// time: one connection that is reset fails every range a task was reading
/// over it. At the low end of the range a check sees a hundred requests,
/// and four that were retried once are 4% of them, and no reason to cut
/// a budget of three tasks.
const CONGESTION_MIN_ERRORS: u64 = 10;
/// The requests of several checks are judged together, until a cut or until
/// they are this many: enough for 1% of them to be
/// [`CONGESTION_MIN_ERRORS`]. A cluster that makes that many between two
/// checks is judged at every check, as before; one that makes a hundred
/// is judged on up to ten checks' worth. A sample begins where the last
/// one ended, not with a retried request, so whether a burst and a request
/// retried later are judged together depends on where that boundary lies.
/// Beginning it with the first retried request was tried: a rate just
/// above 1% is then never diluted by the clean requests before it, and an
/// up test that brushes a store's limit for one window is cut every time
/// (288 to 251 MiB/s in a simulation of an egress of 23 tasks under a
/// store that takes 28).
const CONGESTION_SAMPLE_REQUESTS: u64 = 100 * CONGESTION_MIN_ERRORS;
/// A sample is not gathered over more checks than this: a request that was
/// retried a minute ago says nothing about the requests made now.
const CONGESTION_SAMPLE_CHECKS: u32 = 30;
/// Congestion cuts stop at this many connections. Requests that still fail
/// there are not failing because of concurrency (a broken endpoint, a bad
/// credential), and one connection for the whole cluster would not help.
/// They stop as well at the connections that what is in flight holds in
/// ranged reads, up to the low end of the budget range; see
/// [`State::connections_of`]. The budget does not go below that end, and a
/// cap below the connections of its tasks would take it there. Tasks of
/// objects smaller than a range hold more connections than that for their
/// bytes, and there the cap is the only thing a cut can lower: it is cut
/// in proportion, as above the low end.
const CONGESTION_MIN_CONNECTIONS: i64 = 8;
/// The ramp does not go past the budget the last congestion cut left: it
/// would be back where the requests failed within a few windows, and be cut
/// again. Past it the budget grows by up tests, a step per probe cycle, as
/// it did before there was a ramp to resume. The cut is forgotten
/// gradually: that budget counts as this fraction larger with every window,
/// twice as large after 45 of them. That is slower than up tests grow a
/// budget they win at, so after a cut the rest of a climb goes at their
/// pace; the ramp is for a budget that has come to lie below the bound.
/// A cut that leaves the budget at the low end sets no bound: requests that
/// are retried there are not retried for the budget, and a bound there
/// would keep the ramp from the whole climb.
const CONGESTION_MEMORY_DIVISOR: i64 = 64;
/// While the cluster drains to a lowered budget its windows are not judged.
/// It has arrived when what is in flight is within a sixteenth of the
/// budget: quotas move without a handshake, so that level moves by a few
/// percent on its own.
const SETTLE_TOLERANCE_DIVISOR: i64 = 16;
/// The longest the wait lasts. With tasks that run for longer, a smaller
/// budget the probe is trying cannot be measured, and the test is abandoned.
const SETTLE_WINDOWS_MAX: u32 = 30;

impl ConcurrencyController {
    /// Advance time without a worker report: expire workers, close the window.
    pub fn tick(&self, now: Instant) {
        self.state.lock().tick(now);
    }
}

impl State {
    pub(super) fn tick(&mut self, now: Instant) {
        // Reports only get newer, so nobody leaves the ledger before the
        // oldest one seen by the last scan has outlived the TTL. Until then
        // there is nothing to look for, and a tick costs the same in a
        // cluster of any size.
        if now > self.expiry_scan_after {
            let ttl = self.conf.quota_ttl;
            self.workers
                .retain(|_, entry| now.saturating_duration_since(entry.last_sync) <= ttl);
            let oldest = self.workers.values().map(|entry| entry.last_sync).min();
            self.expiry_scan_after = oldest.unwrap_or(now) + ttl;
        }
        if let Some(last) = self.conflict_last {
            if now.saturating_duration_since(last) > self.conflict_window() {
                self.conflict_first = None;
                self.conflict_last = None;
            }
        }
        let check_every = self.conf.sync_interval * CONGESTION_CHECK_SYNC_INTERVALS;
        if now.saturating_duration_since(self.congestion_start) >= check_every {
            self.congestion_start = now;
            if self.check_congestion() {
                // The probe must not judge a window that straddles the cut.
                self.restart_window(now);
            }
        }
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed >= self.conf.probe_window {
            self.close_window(elapsed);
            self.window_start = now;
        }
    }

    /// Measure from `now`: what the window has counted so far ran under a
    /// budget that is no longer in force.
    pub(super) fn restart_window(&mut self, now: Instant) {
        self.window_start = now;
        self.window_completed = 0;
        self.window_blocked = false;
        for entry in self.workers.values_mut() {
            entry.window_peak_bytes = entry.usage.used_bytes;
            entry.window_peak_streams = entry.usage.used_streams;
        }
    }

    /// The egress or the object store is refusing work when workers report
    /// retried requests. More goodput per byte of budget is not on offer then;
    /// back off the budget and the connections. Returns whether it cut.
    fn check_congestion(&mut self) -> bool {
        let mut peak_streams = 0i64;
        for entry in self.workers.values_mut() {
            peak_streams = peak_streams.saturating_add(entry.interval_peak_streams);
            entry.interval_peak_streams = entry.usage.used_streams;
        }
        if self.congestion_skip > 0 {
            self.congestion_skip -= 1;
            self.forget_congestion_sample();
            return false;
        }
        self.congestion_checks += 1;
        let errors = self.congestion_new_errors;
        // A task makes at least one request; a large one makes one per range.
        let ranges = self.congestion_completed / self.conf.read_chunk_bytes.max(1);
        let requests = self.congestion_tasks.saturating_add(ranges as u64).max(1);
        if errors < CONGESTION_MIN_ERRORS || errors.saturating_mul(100) <= requests {
            if requests >= CONGESTION_SAMPLE_REQUESTS
                || self.congestion_checks >= CONGESTION_SAMPLE_CHECKS
            {
                self.forget_congestion_sample();
            }
            return false;
        }
        self.forget_congestion_sample();
        let percent = if errors.saturating_mul(10) > requests {
            CONGESTION_SEVERE_CUT_PERCENT
        } else {
            CONGESTION_CUT_PERCENT
        };
        let target = self.target;
        // At the low end of the range a cut cannot lower the budget. The
        // probe then goes on where it was: sent back to steady state and
        // held for a cut that took nothing away, a ramp that had just
        // begun would wait ten windows for an up test instead.
        if target > self.conf.min_bytes {
            self.set_target((target as i128 * percent as i128 / 100) as i64);
            self.hold_windows = CONGESTION_HOLD_WINDOWS;
        }
        let in_flight = peak_streams.max(1);
        let cap = self.connection_cap();
        let base = cap.map_or(in_flight, |cap| cap.min(in_flight));
        let floor = self
            .connections_of(self.in_flight().min(self.conf.min_bytes))
            .max(CONGESTION_MIN_CONNECTIONS);
        self.conn_backoff = Some((base * percent / 100).max(floor));
        self.ramp_ceiling = (self.target > self.conf.min_bytes).then_some(self.target);
        self.congestion_skip = CONGESTION_COOLDOWN_CHECKS;
        self.congestion_cuts += 1;
        log::warn!(
            "transfer concurrency: {} of about {} UFS requests were retried, budget {} -> {} bytes, connections {} -> {}",
            errors,
            requests,
            target,
            self.target,
            base,
            self.connection_cap().unwrap_or(0)
        );
        true
    }

    pub(super) fn forget_congestion_sample(&mut self) {
        self.congestion_completed = 0;
        self.congestion_tasks = 0;
        self.congestion_new_errors = 0;
        self.congestion_checks = 0;
    }

    /// Connections that `bytes` of budget hold when ranged reads of large
    /// objects fill it. That is the fewest a full budget holds: tasks of
    /// objects smaller than a range hold more for their bytes.
    fn connections_of(&self, bytes: i64) -> i64 {
        bytes / self.conf.read_chunk_bytes.max(1)
    }

    /// The budget was `previous` a moment ago. Running tasks are never
    /// preempted: when the budget goes down, the cluster keeps in flight
    /// what it had until enough tasks have finished, and with tasks that
    /// outlast a probe window that takes several windows. What is copied
    /// meanwhile was earned by the old budget. Judged as the goodput of the
    /// new one it says that the cut cost nothing: a probe that tries a
    /// smaller budget would keep it every time, and a cap would cut again
    /// for goodput its last cut has yet to take away.
    pub(super) fn settle_after(&mut self, previous: i64) {
        if self.target < previous && !self.drained() {
            // The wait is bounded from the last time the budget went down.
            self.settling = Some(0);
        }
    }

    /// Price of the running tasks.
    fn in_flight(&self) -> i64 {
        self.workers.values().fold(0i64, |sum, entry| {
            sum.saturating_add(entry.usage.used_bytes)
        })
    }

    /// Whether what is in flight is down to the budget. One task runs
    /// whatever the budget, so that much in flight is never too much: a
    /// budget below the price of a task would never count as drained.
    fn drained(&self) -> bool {
        let tolerance = self.target / SETTLE_TOLERANCE_DIVISOR;
        let largest = self
            .workers
            .values()
            .map(|entry| entry.usage.max_task_bytes)
            .max()
            .unwrap_or(0);
        self.in_flight() <= self.target.saturating_add(tolerance).max(largest)
    }

    fn close_window(&mut self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64().max(0.001);
        let completed = std::mem::take(&mut self.window_completed);
        let blocked = std::mem::take(&mut self.window_blocked);
        let mut peak_bytes = 0i64;
        let mut peak_streams = 0i64;
        let mut max_task = 1i64;
        for entry in self.workers.values_mut() {
            peak_bytes = peak_bytes.saturating_add(entry.window_peak_bytes);
            peak_streams = peak_streams.saturating_add(entry.window_peak_streams);
            max_task = max_task.max(entry.usage.max_task_bytes);
            entry.window_peak_bytes = entry.usage.used_bytes;
            entry.window_peak_streams = entry.usage.used_streams;
        }
        let goodput = (completed as f64 / secs) as u64;
        self.last_goodput = goodput;
        let target = self.target;

        // A window without a congestion cut gives a tenth of the connection
        // cap back. Without a configured cap it is dropped once it is no
        // longer what holds the workers back.
        if let Some(backoff) = self.conn_backoff {
            let next = backoff + (backoff / 10).max(1);
            let max = self.conf.max_connections;
            let recovered = if max > 0 {
                next >= max
            } else {
                next >= peak_streams.saturating_mul(2)
            };
            self.conn_backoff = (!recovered).then_some(next);
        }
        if self.hold_windows > 0 {
            self.hold_windows -= 1;
        }
        if let Some(ceiling) = self.ramp_ceiling {
            let next = ceiling.saturating_add((ceiling / CONGESTION_MEMORY_DIVISOR).max(1));
            self.ramp_ceiling = (next < self.conf.max_bytes).then_some(next);
        }

        // A window that began before the cluster had drained to a lowered
        // budget is not a measurement of that budget. Nothing is decided on
        // it: not by the probe, and not by the caps below.
        if let Some(waited) = self.settling {
            self.windows_dropped[0] += 1;
            if self.drained() {
                self.settling = None;
            } else if waited + 1 < SETTLE_WINDOWS_MAX {
                self.settling = Some(waited + 1);
            } else {
                // The tasks outlast the wait. What they copy says nothing
                // about a smaller budget the probe is trying, so that test
                // ends without a verdict. Any other cut stands, and the
                // windows from here on are judged again.
                self.settling = None;
                if let Some(next) = self.prober.abandon_down(max_task) {
                    self.target = next.clamp(self.conf.min_bytes, self.conf.max_bytes);
                    log::info!(
                        "transfer concurrency: budget {} -> {} bytes, {} bytes were still in flight after {} windows",
                        target,
                        self.target,
                        self.in_flight(),
                        SETTLE_WINDOWS_MAX
                    );
                }
            }
            return;
        }

        let cap = self.conf.max_bandwidth;
        // Where the budget alone limits goodput, this much budget is worth
        // the cap: growth stops there, whatever the size of its step. In
        // whole tasks, or a budget a fraction short of one would run a task
        // less than the cap allows.
        let worth_cap = if cap > 0 && goodput > 0 {
            let bytes = (target as f64 * cap as f64 / goodput as f64) as i64;
            bytes.saturating_add(max_task - 1) / max_task * max_task
        } else {
            i64::MAX
        };
        let at_cap = cap > 0 && goodput.saturating_mul(100) >= cap.saturating_mul(90);
        if cap == 0 {
            self.bandwidth_ceiling = None;
        } else if at_cap {
            self.bandwidth_ceiling = Some(target.max(worth_cap));
        } else if self
            .bandwidth_ceiling
            .is_some_and(|ceiling| target >= ceiling)
        {
            self.bandwidth_ceiling = None;
        }
        // The budget cannot go below the low end of the range, and one task
        // always runs: if that alone is over the cap, the cap does not hold.
        if cap > 0
            && target <= self.conf.min_bytes
            && goodput.saturating_mul(10) > cap.saturating_mul(11)
        {
            self.over_cap_at_floor += 1;
            if self.over_cap_at_floor % 30 == 1 {
                log::warn!(
                    "transfer concurrency: goodput {} B/s is over max_bandwidth {} B/s with the budget at its floor of {} bytes; lower the low end of inflight_bytes_range or the task size to make the cap hold",
                    goodput,
                    cap,
                    self.conf.min_bytes
                );
            }
        } else {
            self.over_cap_at_floor = 0;
        }
        self.prober.set_ceiling(if self.hold_windows > 0 {
            target
        } else {
            self.bandwidth_ceiling.unwrap_or(i64::MAX).min(worth_cap)
        });
        self.prober
            .set_ramp_ceiling(self.ramp_ceiling.unwrap_or(i64::MAX));

        // The budget limited the window when it was (nearly) full, when one
        // more task could not fit, or when the scheduler was refused.
        let binding = peak_bytes.saturating_mul(10) >= target.saturating_mul(9)
            || peak_bytes.saturating_add(max_task) > target
            || blocked;
        match self.prober.on_window(WindowSample {
            target,
            delta: completed,
            elapsed,
            binding,
            max_permit: max_task,
        }) {
            ProbeOutcome::Dropped(reason) => {
                let index = match reason {
                    DropReason::Warmup => 0,
                    DropReason::Idle => 1,
                    DropReason::AppLimited => 2,
                };
                self.windows_dropped[index] += 1;
            }
            ProbeOutcome::Evaluated {
                target: decided, ..
            } => {
                self.windows_evaluated += 1;
                if let Some(decided) = decided {
                    self.target = decided.clamp(self.conf.min_bytes, self.conf.max_bytes);
                    self.settle_after(target);
                    if self.target > target {
                        // The cap that a congestion cut left recovers by a
                        // tenth per window and the ramp grows the budget by
                        // half: left to itself the cap is soon what limits
                        // the cluster, the windows are no longer the
                        // budget's, and the climb goes at the pace of the
                        // cap. A budget the probe has raised keeps the
                        // connections that it holds.
                        let held = self.connections_of(self.target);
                        self.conn_backoff = self.conn_backoff.map(|cap| cap.max(held));
                    }
                }
            }
        }

        // Policy caps. Concurrency is the actuator: there is no data-path rate
        // limiter, so the budget is scaled by how far goodput is over the cap.
        // What earned the goodput is what was in flight: more than the budget
        // when tasks that outlast the wait above are still running.
        if cap > 0 && goodput.saturating_mul(100) > cap.saturating_mul(105) {
            let earned_by = target.max(self.in_flight());
            let scaled = (earned_by as f64 * cap as f64 / goodput as f64) as i64;
            if scaled < self.target {
                self.set_target(scaled);
                self.bandwidth_ceiling = Some(self.target);
                self.prober.set_ceiling(self.target);
            }
        }
        let floor = self.conf.min_stream_rate;
        if floor > 0 && binding && peak_streams > 0 && goodput > 0 {
            let per_stream = goodput / peak_streams as u64;
            if per_stream < floor {
                // Streams are starving each other. Never cut by more than a
                // quarter per window: the source may simply be slow.
                let ratio = (per_stream as f64 / floor as f64).max(0.75);
                let scaled = (target as f64 * ratio) as i64;
                if scaled < self.target {
                    self.set_target(scaled);
                    self.prober.set_ceiling(self.target);
                    self.hold_windows = self.hold_windows.max(2);
                }
            }
        }
        if self.target != target {
            log::info!(
                "transfer concurrency: budget {} -> {} bytes (goodput {} B/s, peak {} bytes, {} streams, phase {})",
                target,
                self.target,
                goodput,
                peak_bytes,
                peak_streams,
                self.prober.phase().as_str()
            );
        }
    }
}
