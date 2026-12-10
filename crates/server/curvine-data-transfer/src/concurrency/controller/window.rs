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
/// Budget and connection cut when retried requests exceed 1% of an interval's
/// requests, and when they exceed 10%.
const CONGESTION_CUT_PERCENT: i64 = 70;
const CONGESTION_SEVERE_CUT_PERCENT: i64 = 50;
/// Windows without growth after a congestion cut.
const CONGESTION_HOLD_WINDOWS: u32 = 3;
/// Fewer retried requests than this in an interval are noise.
const CONGESTION_MIN_ERRORS: u64 = 3;
/// Congestion cuts stop at this many connections. Requests that still fail
/// there are not failing because of concurrency (a broken endpoint, a bad
/// credential), and one connection for the whole cluster would not help.
const CONGESTION_MIN_CONNECTIONS: i64 = 8;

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
        let completed = std::mem::take(&mut self.congestion_completed);
        let tasks = std::mem::take(&mut self.congestion_tasks);
        let errors = std::mem::take(&mut self.congestion_new_errors);
        let mut peak_streams = 0i64;
        for entry in self.workers.values_mut() {
            peak_streams = peak_streams.saturating_add(entry.interval_peak_streams);
            entry.interval_peak_streams = entry.usage.used_streams;
        }
        if self.congestion_skip > 0 {
            self.congestion_skip -= 1;
            return false;
        }
        // A task makes at least one request; a large one makes one per range.
        let requests = tasks
            .saturating_add((completed / self.conf.read_chunk_bytes.max(1)) as u64)
            .max(1);
        if errors < CONGESTION_MIN_ERRORS || errors.saturating_mul(100) <= requests {
            return false;
        }
        let percent = if errors.saturating_mul(10) > requests {
            CONGESTION_SEVERE_CUT_PERCENT
        } else {
            CONGESTION_CUT_PERCENT
        };
        let target = self.target;
        self.set_target((target as i128 * percent as i128 / 100) as i64);
        let in_flight = peak_streams.max(1);
        let cap = self.connection_cap();
        let base = cap.map_or(in_flight, |cap| cap.min(in_flight));
        let floor = cap.map_or(CONGESTION_MIN_CONNECTIONS, |cap| {
            cap.min(CONGESTION_MIN_CONNECTIONS)
        });
        self.conn_backoff = Some((base * percent / 100).max(floor));
        self.hold_windows = CONGESTION_HOLD_WINDOWS;
        self.congestion_skip = CONGESTION_COOLDOWN_CHECKS;
        self.congestion_cuts += 1;
        log::warn!(
            "transfer concurrency: {} of about {} UFS requests were retried, budget {} -> {} bytes, connections {} -> {}",
            errors,
            requests,
            target,
            self.target,
            base,
            self.conn_backoff.unwrap_or(0)
        );
        true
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

        let cap = self.conf.max_bandwidth;
        let at_cap = cap > 0 && goodput.saturating_mul(100) >= cap.saturating_mul(90);
        if cap == 0 {
            self.bandwidth_ceiling = None;
        } else if at_cap {
            self.bandwidth_ceiling = Some(target);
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
            self.bandwidth_ceiling.unwrap_or(i64::MAX)
        });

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
                }
            }
        }

        // Policy caps. Concurrency is the actuator: there is no data-path rate
        // limiter, so the budget is scaled by how far goodput is over the cap.
        if cap > 0 && goodput.saturating_mul(100) > cap.saturating_mul(105) {
            let scaled = (target as f64 * cap as f64 / goodput as f64) as i64;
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
