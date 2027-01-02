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

//! What the controller is configured with and what it exchanges with its
//! callers: worker reports and grants, dispatch verdicts, limits, the snapshot.

use curvine_config::ClusterConf;
use std::fmt;
use std::time::Duration;

/// Stream quota meaning "no connection limit".
pub const UNLIMITED_STREAMS: i64 = -1;

#[derive(Debug, Clone)]
pub struct ControllerConf {
    pub min_bytes: i64,
    pub max_bytes: i64,
    /// Cluster-wide cap on in-flight UFS requests. 0 = unlimited.
    pub max_connections: i64,
    /// Cluster-wide goodput cap in bytes per second. 0 = probe to the knee.
    pub max_bandwidth: u64,
    /// Lowest acceptable goodput per in-flight request, bytes per second.
    /// 0 = unconstrained.
    pub min_stream_rate: u64,
    pub probe_window: Duration,
    pub sync_interval: Duration,
    /// A worker that has not synced for this long leaves the ledger.
    pub quota_ttl: Duration,
    /// UFS range size, used to estimate how many requests a window made.
    pub read_chunk_bytes: i64,
}

impl Default for ControllerConf {
    fn default() -> Self {
        Self {
            min_bytes: 64 * 1024 * 1024,
            max_bytes: 64 * 1024 * 1024 * 1024,
            max_connections: 0,
            max_bandwidth: 0,
            min_stream_rate: 0,
            probe_window: Duration::from_secs(10),
            sync_interval: Duration::from_secs(1),
            quota_ttl: Duration::from_secs(5),
            read_chunk_bytes: 2 * 1024 * 1024,
        }
    }
}

impl ControllerConf {
    /// The settings of `[transfer.global_adaptive_concurrency]`; `None` when it is off.
    pub fn from_cluster_conf(conf: &ClusterConf) -> Option<Self> {
        let settings = &conf.transfer.global_adaptive_concurrency;
        settings.enabled.then_some(Self {
            min_bytes: settings.min_bytes,
            max_bytes: settings.max_bytes,
            max_connections: settings.max_connections as i64,
            max_bandwidth: settings.max_bandwidth,
            min_stream_rate: settings.min_stream_rate,
            probe_window: settings.probe_window,
            sync_interval: settings.sync_interval,
            quota_ttl: settings.quota_ttl,
            read_chunk_bytes: conf.job.ufs_read_chunk_size as i64,
        })
    }
}

/// What a task holds while it runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskPrice {
    pub bytes: i64,
    pub streams: i64,
}

/// One sync report from a worker. Totals are monotonic per worker session.
#[derive(Debug, Clone, Default)]
pub struct WorkerUsage {
    pub worker_id: u32,
    pub session: String,
    pub seq: u64,
    /// Id of the controller that answered this worker's previous sync.
    pub controller_id: String,
    /// Quota the worker is applying now.
    pub quota_bytes: i64,
    pub used_bytes: i64,
    /// Price of the tasks the worker accepted but has not admitted yet.
    pub queued_bytes: i64,
    /// In-flight peak since the previous sync.
    pub peak_bytes: i64,
    pub max_task_bytes: i64,
    pub completed_bytes_total: i64,
    /// Price of the tasks that have finished.
    pub released_bytes_total: i64,
    pub released_tasks_total: u64,
    pub used_streams: i64,
    pub queued_streams: i64,
    pub max_task_streams: i64,
    pub congestion_errors_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub controller_id: String,
    pub quota_bytes: i64,
    /// [`UNLIMITED_STREAMS`] when no connection limit applies.
    pub quota_streams: i64,
    pub sync_interval: Duration,
    /// Another live controller serves the same workers.
    pub conflict: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockReason {
    /// The budget, plus the work workers drain between syncs, is taken.
    Budget,
    /// None of the candidate workers is in the ledger.
    NoWorker,
    /// Every candidate in the ledger has just refused a task (its queue is
    /// full, or it could not be reached) and is left alone for a moment.
    Busy,
    /// More than one controller is alive.
    Conflict,
    Paused,
}

impl BlockReason {
    /// Label for the scheduler's dispatch counter.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Self::Budget => "blocked_budget",
            Self::NoWorker => "blocked_no_worker",
            Self::Busy => "blocked_workers_busy",
            Self::Conflict => "blocked_conflict",
            Self::Paused => "blocked_paused",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Worker(u32),
    Blocked(BlockReason),
}

/// Limits an operator may change while the controller runs. `None` leaves
/// a limit as it is.
#[derive(Debug, Clone, Default)]
pub struct LimitsUpdate {
    pub max_connections: Option<i64>,
    pub max_bandwidth: Option<u64>,
    pub min_stream_rate: Option<u64>,
    /// Upper end of the budget range.
    pub max_bytes: Option<i64>,
    pub paused: Option<bool>,
    /// Low end of the budget range.
    pub min_bytes: Option<i64>,
}

/// Why the controller refused what an operator asked for. Nothing was changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The update would leave the budget range without `0 < min <= max`.
    Range { min_bytes: i64, max_bytes: i64 },
    /// The budget asked for is outside the budget range.
    Target {
        target_bytes: i64,
        min_bytes: i64,
        max_bytes: i64,
    },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Range {
                min_bytes,
                max_bytes,
            } => write!(
                f,
                "the budget range would be {min_bytes}..{max_bytes} bytes; it must have 0 < min <= max"
            ),
            Self::Target {
                target_bytes,
                min_bytes,
                max_bytes,
            } => write!(
                f,
                "a budget of {target_bytes} bytes is outside the budget range {min_bytes}..{max_bytes} bytes; change the range first or pick a value inside it"
            ),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ControllerSnapshot {
    pub controller_id: String,
    pub target_bytes: i64,
    pub granted_bytes: i64,
    pub used_bytes: i64,
    pub queued_bytes: i64,
    pub horizon_bytes: i64,
    pub used_streams: i64,
    /// Effective connection cap, [`UNLIMITED_STREAMS`] when none applies.
    pub connection_cap: i64,
    pub max_connections: i64,
    pub max_bandwidth: u64,
    pub min_stream_rate: u64,
    pub min_bytes: i64,
    pub max_bytes: i64,
    pub goodput_bytes_per_sec: u64,
    pub phase: &'static str,
    pub workers: usize,
    pub conflict: bool,
    pub paused: bool,
    pub windows_evaluated: u64,
    pub windows_dropped_warmup: u64,
    pub windows_dropped_idle: u64,
    pub windows_dropped_app_limited: u64,
    pub congestion_cuts: u64,
    pub congestion_errors: u64,
    pub dispatch_blocked_budget: u64,
    /// In flight above the quotas the workers apply, summed over the workers;
    /// see [`super::ConcurrencyController::snapshot`].
    pub overshoot_bytes: i64,
}
