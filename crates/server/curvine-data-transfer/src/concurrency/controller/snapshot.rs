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

//! The operator's side: limits changed at runtime and the snapshot behind
//! the metrics, the REST endpoint and the CLI.

use super::types::{ControllerSnapshot, LimitsUpdate, UNLIMITED_STREAMS};
use super::ConcurrencyController;
use std::time::Instant;

impl ConcurrencyController {
    pub fn update_limits(&self, update: LimitsUpdate) {
        let mut state = self.state.lock();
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
        if let Some(value) = update.max_bytes {
            let max_bytes = value.max(state.conf.min_bytes);
            state.conf.max_bytes = max_bytes;
            let min_bytes = state.conf.min_bytes;
            state.prober.set_range(min_bytes, max_bytes);
            if state.target > max_bytes {
                state.set_target(max_bytes);
            }
        }
        if let Some(value) = update.paused {
            state.paused = value;
        }
    }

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
        }
    }
}
