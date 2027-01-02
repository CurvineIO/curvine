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

//! The operator's side: limits changed at runtime, the budget set by hand
//! for debugging, and the snapshot behind the metrics, the REST endpoint and
//! the CLI.

use super::types::{ControllerSnapshot, LimitsUpdate, Refused, UNLIMITED_STREAMS};
use super::{ConcurrencyController, State};
use std::time::Instant;

impl ConcurrencyController {
    /// Change limits until the service restarts. A budget range that would
    /// not have `0 < min <= max` is refused before anything is applied. A
    /// budget outside the new range moves to its nearest end.
    pub fn update_limits(&self, update: LimitsUpdate, now: Instant) -> Result<(), Refused> {
        let mut state = self.state.lock();
        let old_range = (state.conf.min_bytes, state.conf.max_bytes);
        let (min_bytes, max_bytes) = (
            update.min_bytes.unwrap_or(old_range.0),
            update.max_bytes.unwrap_or(old_range.1),
        );
        let range_changes = (min_bytes, max_bytes) != old_range;
        if range_changes && (min_bytes <= 0 || max_bytes < min_bytes) {
            return Err(Refused::Range {
                min_bytes,
                max_bytes,
            });
        }
        if let Some(value) = update.max_connections {
            state.conf.max_connections = value.max(0);
            state.conn_backoff = None;
        }
        if let Some(value) = update.max_bandwidth {
            state.conf.max_bandwidth = value;
        }
        if let Some(value) = update.min_stream_rate {
            state.conf.min_stream_rate = value;
        }
        if range_changes {
            // Everything that reads an end of the range reads it from here:
            // the floor of a cut, the bounds of a budget resumed from what
            // workers hold, the snapshot. A budget that is still being
            // resumed goes on being resumed, inside the new range.
            state.conf.min_bytes = min_bytes;
            state.conf.max_bytes = max_bytes;
            state.prober.set_range(min_bytes, max_bytes);
            let target = state.target.clamp(min_bytes, max_bytes);
            if target != state.target {
                state.jump_to(target, now);
            }
        }
        if let Some(value) = update.paused {
            state.paused = value;
        }
        Ok(())
    }

    /// Replace the budget the probe has arrived at, once. For debugging, not
    /// configuration: nothing holds the budget there. The probe goes on from
    /// `target` in steady state, with no goodput to compare against until it
    /// has measured some at the new budget, and a congestion cut, the
    /// bandwidth cap and the stream rate floor move it as they move any
    /// budget. A pause or a conflict does not refuse it: quotas follow at
    /// once, dispatch when the pause or the conflict ends.
    ///
    /// A budget outside the range is refused rather than clamped, so a
    /// mistyped value does not pass for the one that was asked for.
    pub fn override_target(&self, target: i64, now: Instant) -> Result<(), Refused> {
        let mut state = self.state.lock();
        let (min_bytes, max_bytes) = (state.conf.min_bytes, state.conf.max_bytes);
        if target < min_bytes || target > max_bytes {
            return Err(Refused::Target {
                target_bytes: target,
                min_bytes,
                max_bytes,
            });
        }
        let previous = state.target;
        // The operator has said where the budget is. Workers that still
        // report quotas of a previous controller no longer raise it.
        state.inherit_until = None;
        state.jump_to(target, now);
        drop(state);
        log::warn!(
            "transfer concurrency: budget set by an operator for debugging, {previous} -> {target} bytes; the probe continues from there"
        );
        Ok(())
    }

    /// `overshoot_bytes` is how far the cluster is over its budget because
    /// running tasks are never preempted: for each worker, what its latest
    /// report had in flight (the peak since the report before) above the
    /// quota it was applying, summed. A worker under its quota does not
    /// offset one over it: what it leaves unused may run elsewhere. The
    /// reports are up to a sync interval apart, so this is an upper estimate
    /// of what was over at one instant.
    pub fn snapshot(&self, now: Instant) -> ControllerSnapshot {
        let state = self.state.lock();
        let (_, horizon) = state.outstanding_and_horizon();
        ControllerSnapshot {
            controller_id: state.id.clone(),
            target_bytes: state.target,
            granted_bytes: state.workers.values().map(|w| w.quota_bytes).sum(),
            used_bytes: state.workers.values().map(|w| w.usage.used_bytes).sum(),
            queued_bytes: state
                .workers
                .values()
                .map(|w| w.outstanding_bytes() - w.usage.used_bytes)
                .sum(),
            horizon_bytes: horizon,
            used_streams: state.workers.values().map(|w| w.usage.used_streams).sum(),
            connection_cap: state.connection_cap().unwrap_or(UNLIMITED_STREAMS),
            max_connections: state.conf.max_connections,
            max_bandwidth: state.conf.max_bandwidth,
            min_stream_rate: state.conf.min_stream_rate,
            min_bytes: state.conf.min_bytes,
            max_bytes: state.conf.max_bytes,
            goodput_bytes_per_sec: state.last_goodput,
            phase: state.prober.phase().as_str(),
            workers: state.workers.len(),
            conflict: state.conflict_active(now),
            paused: state.paused,
            windows_evaluated: state.windows_evaluated,
            windows_dropped_warmup: state.windows_dropped[0],
            windows_dropped_idle: state.windows_dropped[1],
            windows_dropped_app_limited: state.windows_dropped[2],
            congestion_cuts: state.congestion_cuts,
            congestion_errors: state.congestion_errors,
            dispatch_blocked_budget: state.dispatch_blocked_budget,
            overshoot_bytes: state
                .workers
                .values()
                .map(|w| {
                    let in_flight = w.usage.peak_bytes.max(w.usage.used_bytes);
                    in_flight.saturating_sub(w.usage.quota_bytes).max(0)
                })
                .fold(0i64, i64::saturating_add),
        }
    }
}

impl State {
    /// The operator moved the budget, by setting it or by moving the range
    /// past it. As after a congestion cut, the probe starts over from the
    /// new budget and the window is measured afresh: goodput and peaks
    /// counted under the old budget would be judged against the new one.
    /// The next sync recomputes the quotas, however recently they were.
    ///
    /// What the guard rails know stays: retried requests counted so far,
    /// the hold after a cut, the connection back-off and the budget at which
    /// goodput reached the bandwidth cap are about the egress, not about
    /// where the probe was, and the next window corrects that last one.
    fn jump_to(&mut self, target: i64, now: Instant) {
        self.set_target(target);
        self.restart_window(now);
        self.allocated_at = None;
    }
}
