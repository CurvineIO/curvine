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

//! One in-flight byte budget for the whole cluster.
//!
//! A cluster behind a single egress shares its bandwidth and its connection
//! table. Workers that each probe their own budget cannot see that: the gain
//! one worker measures after growing is share taken from the others, so every
//! worker grows and none backs off. [`ConcurrencyController`] probes one
//! budget against the goodput of all workers instead and does two things with
//! it:
//!
//! * hands each worker a quota (its gate target), so the bytes in flight stay
//!   near the budget;
//! * tells the scheduler whether one more task may be dispatched, so work the
//!   budget cannot run does not pile up in worker queues.
//!
//! Both limits are best effort. Quotas move without waiting for the losing
//! worker to confirm and a worker runs one task even when its quota is smaller
//! than that task, so the cluster can exceed the budget for about one sync
//! interval.
//!
//! The controller keeps no durable state. Workers report what they hold, and a
//! restarted controller rebuilds its ledger and its budget from those reports.

use super::prober::{BudgetProber, DropReason, ProbeOutcome, ProbePolicy, WindowSample};
use curvine_config::ClusterConf;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Stream quota meaning "no connection limit".
pub const UNLIMITED_STREAMS: i64 = -1;

/// A worker keeps this many sync intervals of work queued behind what is in
/// flight, so a slot freed between two syncs does not sit idle.
const HORIZON_SYNC_INTERVALS: f64 = 2.0;
/// A worker whose tasks have waited this many sync intervals with nothing
/// running is starved. A fresh grant shows as running work within one.
const STARVED_SYNC_INTERVALS: u32 = 2;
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

/// A task charged to a worker whose reports may not include it yet.
struct Unacked {
    price: TaskPrice,
    dispatched_at: Instant,
    /// The worker's sync sequence when it took the task. Until then the
    /// task is on its way and no report can include it.
    taken_at_seq: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Worker(u32),
    Blocked(BlockReason),
}

/// Limits an operator may change while the controller runs.
#[derive(Debug, Clone, Default)]
pub struct LimitsUpdate {
    pub max_connections: Option<i64>,
    pub max_bandwidth: Option<u64>,
    pub min_stream_rate: Option<u64>,
    pub max_bytes: Option<i64>,
    pub paused: Option<bool>,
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
}

struct WorkerEntry {
    session: String,
    last_sync: Instant,
    /// Whether this session has already received a grant from this controller.
    answered: bool,
    usage: WorkerUsage,
    /// Tasks dispatched to the worker that its reports may not include yet.
    unacked: Vec<Unacked>,
    /// Price released per second, smoothed.
    drain_rate: f64,
    window_peak_bytes: i64,
    window_peak_streams: i64,
    /// Peak in-flight requests since the last congestion check.
    interval_peak_streams: i64,
    quota_bytes: i64,
    quota_streams: i64,
    /// Quotas the worker was last told, which is what its gates enforce.
    sent_bytes: i64,
    sent_streams: i64,
    /// The worker refused a task (its own queue is full); no placement on it
    /// until then, so one full worker cannot absorb every attempt.
    refusing_until: Option<Instant>,
    /// Since when the worker has had tasks waiting and nothing running.
    starved_since: Option<Instant>,
}

/// A worker's load in one dimension of the budget.
struct Demand {
    /// Held by running tasks.
    used: i64,
    /// Price of the tasks behind them, including those on their way.
    queued: i64,
    /// What the running tasks release before the worker's next sync.
    horizon: i64,
    /// Price of the worker's largest task. A task dispatched since the last
    /// report may be larger than anything the worker has told us about.
    unit: i64,
}

impl Demand {
    fn outstanding(&self) -> i64 {
        self.used.saturating_add(self.queued)
    }

    fn need(&self) -> i64 {
        need(self.used, self.queued, self.horizon, self.unit)
    }
}

impl WorkerEntry {
    fn outstanding_bytes(&self) -> i64 {
        let unacked: i64 = self.unacked.iter().map(|task| task.price.bytes).sum();
        self.usage
            .used_bytes
            .saturating_add(self.usage.queued_bytes)
            .saturating_add(unacked)
    }

    fn outstanding_streams(&self) -> i64 {
        let unacked: i64 = self.unacked.iter().map(|task| task.price.streams).sum();
        self.usage
            .used_streams
            .saturating_add(self.usage.queued_streams)
            .saturating_add(unacked)
    }

    fn horizon_bytes(&self, sync_interval: Duration) -> i64 {
        (self.drain_rate * HORIZON_SYNC_INTERVALS * sync_interval.as_secs_f64()) as i64
    }

    fn bytes(&self, sync_interval: Duration) -> Demand {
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
        }
    }

    /// The same load counted in requests.
    fn streams(&self, sync_interval: Duration) -> Demand {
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
        }
    }
}

struct State {
    conf: ControllerConf,
    id: String,
    target: i64,
    prober: BudgetProber,
    workers: HashMap<u32, WorkerEntry>,
    cursor: usize,
    paused: bool,

    window_start: Instant,
    window_completed: i64,
    congestion_start: Instant,
    congestion_completed: i64,
    congestion_tasks: u64,
    congestion_new_errors: u64,
    congestion_skip: u32,
    window_blocked: bool,
    /// A task larger than the whole budget, or than the connection cap, is
    /// waiting for the cluster to drain: when it was last refused, and its
    /// price.
    oversized_waiting: Option<(Instant, TaskPrice)>,

    /// Connection cap in force after a congestion cut, below the configured one.
    conn_backoff: Option<i64>,
    hold_windows: u32,
    /// Budget at which goodput reached `max_bandwidth`. Growth stops there
    /// until a window at that budget stays under the cap.
    bandwidth_ceiling: Option<i64>,
    /// Consecutive windows over `max_bandwidth` with the budget at its floor.
    over_cap_at_floor: u32,
    /// Quotas reported by workers a previous controller was serving, and until
    /// when further ones still count towards the budget to resume from.
    inherited_bytes: i64,
    inherit_until: Option<Instant>,

    conflict_first: Option<Instant>,
    conflict_last: Option<Instant>,

    last_goodput: u64,
    windows_evaluated: u64,
    windows_dropped: [u64; 3],
    congestion_cuts: u64,
    congestion_errors: u64,
    dispatch_blocked_budget: u64,
}

impl State {
    fn new(conf: ControllerConf, id: String, now: Instant) -> Self {
        let policy = ProbePolicy::new(conf.min_bytes, conf.max_bytes, conf.probe_window);
        Self {
            target: policy.min_bytes,
            prober: BudgetProber::new(policy),
            conf,
            id,
            workers: HashMap::new(),
            cursor: 0,
            paused: false,
            window_start: now,
            window_completed: 0,
            congestion_start: now,
            congestion_completed: 0,
            congestion_tasks: 0,
            congestion_new_errors: 0,
            congestion_skip: 0,
            window_blocked: false,
            oversized_waiting: None,
            conn_backoff: None,
            hold_windows: 0,
            bandwidth_ceiling: None,
            over_cap_at_floor: 0,
            inherited_bytes: 0,
            inherit_until: None,
            conflict_first: None,
            conflict_last: None,
            last_goodput: 0,
            windows_evaluated: 0,
            windows_dropped: [0; 3],
            congestion_cuts: 0,
            congestion_errors: 0,
            dispatch_blocked_budget: 0,
        }
    }
}

/// See the module documentation.
pub struct ConcurrencyController {
    state: parking_lot::Mutex<State>,
    /// The configured limits, which a restart returns to.
    configured: ControllerConf,
    instance: String,
}

impl ConcurrencyController {
    /// The controller `[transfer.global_adaptive_concurrency]` asks for, if any.
    /// `instance` names the transfer service in logs.
    pub fn from_cluster_conf(conf: &ClusterConf, instance: &str) -> Option<Arc<Self>> {
        let settings = ControllerConf::from_cluster_conf(conf)?;
        let id = Self::fresh_id(instance);
        log::info!(
            "cluster-wide transfer concurrency enabled: controller {}, budget {}..{} bytes, max_connections {}, max_bandwidth {} B/s, min_stream_rate {} B/s, probe window {:?}, sync {:?}",
            id,
            settings.min_bytes,
            settings.max_bytes,
            settings.max_connections,
            settings.max_bandwidth,
            settings.min_stream_rate,
            settings.probe_window,
            settings.sync_interval,
        );
        Some(Arc::new(Self {
            instance: instance.to_string(),
            ..Self::new(settings, id, Instant::now())
        }))
    }

    /// The controller id carries a nonce: a restarted service must look like
    /// a new controller to the workers, or it could not tell quotas it
    /// granted from quotas it inherits.
    fn fresh_id(instance: &str) -> String {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        format!("{instance}/{nonce:x}")
    }

    pub fn new(conf: ControllerConf, controller_id: impl Into<String>, now: Instant) -> Self {
        let id = controller_id.into();
        Self {
            state: parking_lot::Mutex::new(State::new(conf.clone(), id.clone(), now)),
            configured: conf,
            instance: id,
        }
    }

    /// Start over as a restarted service would: the configured limits, an
    /// empty ledger, a new controller id. The embedded service calls this
    /// when its master starts serving again, so a master that lost and
    /// regained leadership does not bring back the limits, the pause or the
    /// budget of its earlier term.
    pub fn restart(&self, now: Instant) {
        let id = Self::fresh_id(&self.instance);
        *self.state.lock() = State::new(self.configured.clone(), id, now);
    }

    /// Record a worker's report and return its quota.
    pub fn sync(&self, usage: WorkerUsage, now: Instant) -> Grant {
        let mut state = self.state.lock();
        state.tick(now);
        state.record_usage(usage.clone(), now);
        state.allocate(now);
        let conflict = state.conflict_active(now);
        let entry = state
            .workers
            .get_mut(&usage.worker_id)
            .expect("the worker was just recorded");
        entry.answered = true;
        entry.sent_bytes = entry.quota_bytes;
        entry.sent_streams = entry.quota_streams;
        let (quota_bytes, quota_streams) = (entry.quota_bytes, entry.quota_streams);
        Grant {
            controller_id: state.id.clone(),
            quota_bytes,
            quota_streams,
            sync_interval: state.conf.sync_interval,
            conflict,
        }
    }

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
        //    sync, which the task's arrival triggers. This is how a growing
        //    budget spreads over the workers;
        // 3. otherwise the budget is in use and the task goes out on the
        //    dispatch allowance: behind running work on a worker that holds
        //    quota, where the local gate admits it the moment a task
        //    finishes. An idle worker would hold it without ever being owed a
        //    quota for it.
        // The cursor rotates ties so equal workers share the load.
        let needed: i64 = state
            .workers
            .values()
            .map(|entry| entry.bytes(sync_interval).need())
            .sum();
        let budget_has_room = needed.saturating_add(price.bytes) <= state.target
            && stream_cap.is_none_or(|cap| {
                let needed: i64 = streams.iter().map(Demand::need).sum();
                needed.saturating_add(price.streams) <= cap
            });
        state.cursor = state.cursor.wrapping_add(1);
        let offset = state.cursor % live.len();
        let chosen = (0..live.len())
            .map(|i| live[(i + offset) % live.len()])
            .min_by_key(|id| {
                let entry = &state.workers[id];
                let outstanding = entry.outstanding_bytes();
                let fits = entry.sent_bytes.saturating_sub(outstanding) >= price.bytes
                    && (entry.sent_streams == UNLIMITED_STREAMS
                        || entry
                            .sent_streams
                            .saturating_sub(entry.outstanding_streams())
                            >= price.streams);
                if fits {
                    (0, false, outstanding)
                } else if budget_has_room {
                    (1, false, outstanding)
                } else {
                    (
                        1,
                        entry.sent_bytes <= 0,
                        outstanding - entry.sent_bytes - entry.horizon_bytes(sync_interval),
                    )
                }
            })
            .expect("live is not empty");
        let entry = state.workers.get_mut(&chosen).expect("chosen is live");
        entry.unacked.push(Unacked {
            price,
            dispatched_at: now,
            taken_at_seq: None,
        });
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
                entry.unacked.swap_remove(index);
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

    /// Bytes that may still be dispatched before the budget blocks.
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

    /// Evidence, from outside the worker reports, that another controller is
    /// alive (for example a job lease renewed by a different owner).
    pub fn report_foreign_controller(&self, now: Instant) {
        self.state.lock().note_conflict(now);
    }

    /// Advance time without a worker report: expire workers, close the window.
    pub fn tick(&self, now: Instant) {
        self.state.lock().tick(now);
    }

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

impl State {
    fn tick(&mut self, now: Instant) {
        let ttl = self.conf.quota_ttl;
        self.workers
            .retain(|_, entry| now.saturating_duration_since(entry.last_sync) <= ttl);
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
                self.window_start = now;
                self.window_completed = 0;
                self.window_blocked = false;
                for entry in self.workers.values_mut() {
                    entry.window_peak_bytes = entry.usage.used_bytes;
                    entry.window_peak_streams = entry.usage.used_streams;
                }
            }
        }
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed >= self.conf.probe_window {
            self.close_window(elapsed);
            self.window_start = now;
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

    fn conflict_window(&self) -> Duration {
        self.conf.quota_ttl * 2
    }

    fn note_conflict(&mut self, now: Instant) {
        if self.conflict_first.is_none() {
            self.conflict_first = Some(now);
        }
        self.conflict_last = Some(now);
    }

    /// A rolling restart briefly shows two controllers; only evidence that
    /// persists counts.
    fn conflict_active(&self, now: Instant) -> bool {
        self.conflict_first
            .is_some_and(|first| now.saturating_duration_since(first) > self.conflict_window())
    }

    fn record_usage(&mut self, usage: WorkerUsage, now: Instant) {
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
            if foreign && usage.quota_bytes > 0 {
                if self.workers.is_empty() {
                    // Nobody in the ledger: whatever budget this controller
                    // remembers is from another era.
                    self.inherit_until = Some(now + self.conf.quota_ttl);
                    self.inherited_bytes = 0;
                    self.set_target(self.conf.min_bytes);
                }
                if self.inherit_until.is_some_and(|until| now <= until) {
                    self.inherited_bytes = self.inherited_bytes.saturating_add(usage.quota_bytes);
                    let resumed = self
                        .inherited_bytes
                        .clamp(self.conf.min_bytes, self.conf.max_bytes);
                    if resumed > self.target {
                        self.set_target(resumed);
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
        let completed = (usage.completed_bytes_total - entry.usage.completed_bytes_total).max(0);
        let released = (usage.released_bytes_total - entry.usage.released_bytes_total).max(0);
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

    fn outstanding_and_horizon(&self) -> (i64, i64) {
        let sync_interval = self.conf.sync_interval;
        self.workers.values().fold((0i64, 0i64), |(o, h), entry| {
            (
                o.saturating_add(entry.outstanding_bytes()),
                h.saturating_add(entry.horizon_bytes(sync_interval)),
            )
        })
    }

    fn connection_cap(&self) -> Option<i64> {
        match (self.conf.max_connections, self.conn_backoff) {
            (0, backoff) => backoff,
            (max, Some(backoff)) => Some(backoff.min(max)),
            (max, None) => Some(max),
        }
    }

    fn set_target(&mut self, target: i64) {
        self.target = target.clamp(self.conf.min_bytes, self.conf.max_bytes);
        let target = self.target;
        self.prober.rebase(target);
    }

    /// Give every worker a quota; see [`split_in_units`].
    fn allocate(&mut self, now: Instant) {
        let mut ids: Vec<u32> = self.workers.keys().copied().collect();
        if ids.is_empty() {
            return;
        }
        ids.sort_unstable();
        let sync_interval = self.conf.sync_interval;
        let patience = sync_interval * STARVED_SYNC_INTERVALS;
        let claims = |streams: bool| -> Vec<Claim> {
            ids.iter()
                .map(|id| {
                    let entry = &self.workers[id];
                    let demand = if streams {
                        entry.streams(sync_interval)
                    } else {
                        entry.bytes(sync_interval)
                    };
                    Claim {
                        used: demand.used,
                        queued: demand.queued,
                        horizon: demand.horizon,
                        unit: demand.unit,
                        // The byte quota in both dimensions: a worker must
                        // come first in both or it holds one without the other.
                        held: entry.quota_bytes,
                        starved: entry
                            .starved_since
                            .is_some_and(|since| now.saturating_duration_since(since) >= patience),
                    }
                })
                .collect()
        };
        let idle_unit = |claims: &[Claim]| claims.iter().map(|claim| claim.unit).max().unwrap_or(1);
        let byte_claims = claims(false);
        let bytes = split_in_units(&byte_claims, self.target, idle_unit(&byte_claims));
        let streams = self.connection_cap().map(|cap| {
            let stream_claims = claims(true);
            split_in_units(&stream_claims, cap, idle_unit(&stream_claims))
        });
        for (index, id) in ids.iter().enumerate() {
            let entry = self.workers.get_mut(id).expect("id came from the map");
            entry.quota_bytes = bytes[index];
            entry.quota_streams = streams
                .as_ref()
                .map_or(UNLIMITED_STREAMS, |streams| streams[index]);
        }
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

/// Max-min share of `total` by `demand`.
fn water_fill(demand: &[i64], total: i64) -> Vec<i64> {
    let mut order: Vec<usize> = (0..demand.len()).collect();
    order.sort_by_key(|index| demand[*index]);
    let mut shares = vec![0i64; demand.len()];
    let mut remaining = total.max(0);
    let mut left = demand.len() as i64;
    for index in order {
        let share = demand[index].max(0).min(remaining / left.max(1));
        shares[index] = share;
        remaining -= share;
        left -= 1;
    }
    shares
}

/// Raise the lowest of `levels` with `budget`: what each gets when the budget
/// is poured onto whoever has least until they are level.
fn raise_lowest(levels: &[i64], budget: i64) -> Vec<i64> {
    if levels.is_empty() {
        return Vec::new();
    }
    let mut order: Vec<usize> = (0..levels.len()).collect();
    order.sort_by_key(|index| levels[*index]);
    let mut left = budget.max(0);
    let mut level = levels[order[0]];
    let mut raised = 1usize;
    while raised < order.len() {
        let next = levels[order[raised]];
        let cost = (next - level).saturating_mul(raised as i64);
        if cost > left {
            break;
        }
        left -= cost;
        level = next;
        raised += 1;
    }
    level = level.saturating_add(left / raised as i64);
    levels.iter().map(|have| (level - have).max(0)).collect()
}

/// One worker's claim on a budget.
struct Claim {
    /// Held by running tasks. Running work is never preempted: a quota below
    /// it only stops the worker from starting more until enough has finished.
    used: i64,
    /// Price of the tasks waiting behind it.
    queued: i64,
    /// What the running tasks release before the worker's next sync. Tasks
    /// queued within it start on quota the worker already has.
    horizon: i64,
    /// Price of the worker's largest task: the smallest grant that lets one
    /// more task start.
    unit: i64,
    /// Quota from the previous round; ties go to whoever already holds quota.
    held: i64,
    /// Tasks have waited here with nothing running for too long.
    starved: bool,
}

impl Claim {
    fn need(&self) -> i64 {
        need(self.used, self.queued, self.horizon, self.unit)
    }
}

/// What a worker needs granted to run what it has: its running tasks, and
/// the part of its queue they will not make room for by themselves. That
/// part counts in whole tasks: quota for a fraction of one starts nothing.
fn need(used: i64, queued: i64, horizon: i64, unit: i64) -> i64 {
    let used = used.max(0);
    let queued = queued.max(0);
    if used == 0 {
        return queued;
    }
    let unit = unit.max(1);
    let uncovered = (queued - horizon.max(0)).max(0);
    let whole = uncovered.saturating_add(unit - 1) / unit * unit;
    used.saturating_add(whole.min(queued))
}

/// Rounds of handing out what rounding to whole tasks left over.
const LEFTOVER_ROUNDS: usize = 4;

/// Split `total` into quotas of whole tasks.
///
/// A worker's gate lets a task start when the quota is at least what is in
/// flight plus that task (or when nothing is in flight: one task always
/// runs). A quota of half a task is therefore either useless or, on an idle
/// worker, a whole task: handing fractions to many workers would run many
/// tasks on a budget meant for one. So everything comes in units of a task,
/// and a worker that cannot get a whole one gets nothing.
///
/// The budget goes, in this order:
/// 1. one task to every starved worker, so no task waits forever behind
///    workers that keep their quota;
/// 2. a max-min fair share of what each worker needs for its own tasks. A
///    worker over its share is cut below what it has running, and the rest of
///    the cluster is over budget until those tasks finish;
/// 3. headroom, to whoever holds least. This is where the next dispatched
///    tasks start, so a growing budget spreads over the workers instead of
///    deepening the queues of those that already have work.
///
/// Ties go to whoever held quota before, then to the lower index, so a
/// budget smaller than the number of workers does not wander between them.
fn split_in_units(claims: &[Claim], total: i64, idle_unit: i64) -> Vec<i64> {
    let count = claims.len();
    let idle_unit = idle_unit.max(1);
    let unit = |index: usize| claims[index].unit.max(1);
    let need: Vec<i64> = claims.iter().map(Claim::need).collect();
    let mut order: Vec<usize> = (0..count).collect();
    order.sort_by_key(|index| {
        let claim = &claims[*index];
        (
            !claim.starved,
            need[*index] == 0,
            std::cmp::Reverse(claim.held),
            *index,
        )
    });
    let mut quota = vec![0i64; count];
    let mut remaining = total.max(0);

    for &index in &order {
        if claims[index].starved && need[index] > 0 {
            // Even a fraction lets an idle worker run one task.
            let grant = unit(index).min(need[index]).min(remaining);
            quota[index] = grant;
            remaining -= grant;
        }
    }

    let unmet: Vec<i64> = (0..count).map(|index| need[index] - quota[index]).collect();
    let shares = water_fill(&unmet, remaining);
    for index in 0..count {
        let grant = if shares[index] >= unmet[index] {
            unmet[index]
        } else {
            shares[index] / unit(index) * unit(index)
        };
        quota[index] += grant;
        remaining -= grant;
    }
    for _ in 0..LEFTOVER_ROUNDS {
        let mut granted = false;
        for &index in &order {
            let step = (need[index] - quota[index]).min(unit(index));
            if step > 0 && step <= remaining {
                quota[index] += step;
                remaining -= step;
                granted = true;
            }
        }
        if !granted {
            break;
        }
    }
    // A task larger than the budget must still run when nothing else does.
    let running: i64 = claims.iter().map(|claim| claim.used.max(0)).sum();
    if running == 0 && quota.iter().all(|granted| *granted == 0) {
        if let Some(&index) = order.iter().find(|index| need[**index] > 0) {
            quota[index] = need[index].min(unit(index));
            remaining = 0;
        }
    }

    if remaining >= idle_unit {
        let raise = raise_lowest(&quota, remaining);
        for index in 0..count {
            let grant = raise[index] / idle_unit * idle_unit;
            quota[index] += grant;
            remaining -= grant;
        }
        let mut lowest: Vec<usize> = (0..count).collect();
        lowest.sort_by_key(|index| {
            (
                quota[*index],
                std::cmp::Reverse(claims[*index].held),
                *index,
            )
        });
        for index in lowest {
            if remaining < idle_unit {
                break;
            }
            quota[index] += idle_unit;
            remaining -= idle_unit;
        }
    }
    // Less than a task is left. On a worker without quota it would be a
    // whole task's licence: the gate lets one task run on whatever it has.
    // On a worker that keeps what it is running and has more queued, it is
    // room that the next finished task turns into an earlier start.
    if remaining > 0 {
        let busy = (0..count)
            .filter(|index| {
                let claim = &claims[*index];
                claim.used > 0 && claim.queued > 0 && quota[*index] >= claim.used
            })
            .min_by_key(|index| (quota[*index], *index));
        if let Some(index) = busy {
            quota[index] += remaining;
        }
    }
    quota
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: i64 = 1024 * 1024;

    fn conf() -> ControllerConf {
        ControllerConf {
            min_bytes: 64 * MIB,
            max_bytes: 4096 * MIB,
            probe_window: Duration::from_secs(10),
            sync_interval: Duration::from_secs(1),
            quota_ttl: Duration::from_secs(5),
            read_chunk_bytes: 4 * MIB,
            ..ControllerConf::default()
        }
    }

    fn usage(worker_id: u32, seq: u64) -> WorkerUsage {
        WorkerUsage {
            worker_id,
            session: format!("s{worker_id}"),
            seq,
            controller_id: "c1".to_string(),
            max_task_bytes: 16 * MIB,
            ..WorkerUsage::default()
        }
    }

    fn price(mib: i64) -> TaskPrice {
        TaskPrice {
            bytes: mib * MIB,
            streams: 4,
        }
    }

    /// Dispatch as the scheduler does when the worker takes the task at once.
    fn dispatch(
        controller: &ConcurrencyController,
        candidates: &[u32],
        price: TaskPrice,
        now: Instant,
    ) -> Dispatch {
        let outcome = controller.try_dispatch(candidates, price, now);
        if let Dispatch::Worker(worker_id) = outcome {
            controller.confirm_dispatch(worker_id, price);
        }
        outcome
    }

    #[test]
    fn water_fill_is_max_min_fair() {
        assert_eq!(water_fill(&[10, 100, 100], 120), vec![10, 55, 55]);
        assert_eq!(water_fill(&[10, 20, 30], 100), vec![10, 20, 30]);
        assert_eq!(water_fill(&[0, 0], 100), vec![0, 0]);
    }

    fn claim(used: i64, queued: i64, unit: i64) -> Claim {
        Claim {
            used,
            queued,
            horizon: 0,
            unit,
            held: 0,
            starved: false,
        }
    }

    #[test]
    fn raise_lowest_levels_from_the_bottom() {
        assert_eq!(raise_lowest(&[16, 0, 0], 20), vec![0, 10, 10]);
        assert_eq!(raise_lowest(&[16, 0], 64), vec![24, 40]);
        assert_eq!(raise_lowest(&[5], 7), vec![7]);
        assert!(raise_lowest(&[], 7).is_empty());
    }

    #[test]
    fn quotas_come_in_whole_tasks() {
        // A budget of one task over eight idle workers is one task of
        // headroom, not an eighth of a task each: every idle worker would run
        // a task on its fraction.
        let idle: Vec<Claim> = (0..8).map(|_| claim(0, 0, 16)).collect();
        assert_eq!(split_in_units(&idle, 16, 16), vec![16, 0, 0, 0, 0, 0, 0, 0]);
        // Four workers queue one task each and the budget holds two.
        let queued: Vec<Claim> = (0..4).map(|_| claim(0, 16, 16)).collect();
        assert_eq!(split_in_units(&queued, 32, 16), vec![16, 16, 0, 0]);
        // Whoever already holds quota keeps it when the budget is short.
        let mut sticky: Vec<Claim> = (0..4).map(|_| claim(0, 16, 16)).collect();
        sticky[3].held = 16;
        assert_eq!(split_in_units(&sticky, 16, 16), vec![0, 0, 0, 16]);
        // A task larger than the whole budget runs when nothing else does.
        assert_eq!(
            split_in_units(&[claim(0, 0, 16), claim(0, 64, 64)], 16, 64),
            vec![0, 64]
        );
        // Spare budget is headroom, again in whole tasks, and it levels the
        // workers: the idle one gets more of it.
        assert_eq!(
            split_in_units(&[claim(16, 0, 16), claim(0, 0, 16)], 80, 16),
            vec![48, 32]
        );
    }

    #[test]
    fn a_short_budget_is_shared_by_need_not_by_who_runs_most() {
        // One worker runs three tasks, another has one waiting, and the
        // budget holds two: one each. The first starts nothing more until
        // two of its tasks have finished.
        assert_eq!(
            split_in_units(&[claim(48, 0, 16), claim(0, 16, 16)], 32, 16),
            vec![16, 16]
        );
        // Shares are whole tasks; what rounding leaves over is not enough
        // for another one here.
        assert_eq!(
            split_in_units(&[claim(60, 0, 16), claim(20, 0, 16)], 64, 16),
            vec![32, 20]
        );
    }

    #[test]
    fn a_growing_budget_goes_to_idle_workers_before_deeper_queues() {
        // Three workers run one task each with two more queued, which their
        // running tasks make room for before the next sync. A fourth task's
        // worth of budget goes to an idle worker, where the next dispatch
        // starts at once, not to one of the queues.
        let busy = || Claim {
            horizon: 48,
            held: 16,
            ..claim(16, 32, 16)
        };
        let mut claims = vec![busy(), busy(), busy()];
        claims.extend((0..5).map(|_| claim(0, 0, 16)));
        assert_eq!(
            split_in_units(&claims, 64, 16),
            vec![16, 16, 16, 16, 0, 0, 0, 0]
        );
        // A queue the running tasks will not get through is a need like any
        // other, and comes before headroom for the idle.
        claims[0].queued = 64;
        assert_eq!(
            split_in_units(&claims, 64, 16),
            vec![32, 16, 16, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn an_uncovered_queue_is_needed_in_whole_tasks() {
        // Nothing running: all of the queue.
        assert_eq!(need(0, 48, 100, 16), 48);
        // Covered by what the running tasks release before the next sync.
        assert_eq!(need(16, 32, 48, 16), 16);
        // A third of a task uncovered is a whole task to grant: quota for a
        // fraction would start nothing while the rest sits idle elsewhere.
        assert_eq!(need(16, 16, 10, 16), 32);
        // Never more than is queued.
        assert_eq!(need(16, 4, 0, 16), 20);
    }

    #[test]
    fn what_is_left_of_a_task_goes_to_a_busy_worker_with_a_queue() {
        // 40 over two workers running 16 each: 8 is left, less than a task.
        // The one with a queue gets it; an idle worker would run a whole
        // task on it.
        let queued = Claim {
            horizon: 16,
            ..claim(16, 16, 16)
        };
        assert_eq!(
            split_in_units(&[claim(16, 0, 16), queued, claim(0, 0, 16)], 40, 16),
            vec![16, 24, 0]
        );
        // Not to a worker whose share was rounded to nothing: it would run
        // its next task on the fraction, and the one after that. The worker
        // that keeps its task gets it, and still runs one task at a time.
        let holder = Claim {
            held: 64,
            ..claim(64, 64, 64)
        };
        assert_eq!(
            split_in_units(&[holder, claim(64, 64, 64)], 96, 64),
            vec![96, 0]
        );
    }

    #[test]
    fn a_starved_worker_goes_before_those_that_hold_quota() {
        let holder = || Claim {
            held: 16,
            ..claim(16, 0, 16)
        };
        let waiting = claim(0, 16, 16);
        assert_eq!(
            split_in_units(&[holder(), holder(), waiting], 32, 16),
            vec![16, 16, 0]
        );
        let starved = Claim {
            starved: true,
            ..claim(0, 16, 16)
        };
        assert_eq!(
            split_in_units(&[holder(), holder(), starved], 32, 16),
            vec![16, 0, 16]
        );
    }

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

    /// Drive `windows` probe windows in which one worker holds everything it
    /// is granted and completes `goodput(in flight)` bytes per second.
    fn run_windows(
        controller: &ConcurrencyController,
        start: Instant,
        windows: u32,
        errors_per_window: u64,
        goodput: impl Fn(i64) -> i64,
    ) -> Instant {
        let mut now = start;
        let mut seq = 10_000;
        let mut completed = 0i64;
        let mut errors = 0u64;
        let mut quota_streams = UNLIMITED_STREAMS;
        for _ in 0..windows {
            for _ in 0..10 {
                now += Duration::from_secs(1);
                seq += 1;
                let target = controller.snapshot(now).target_bytes;
                // 4 MiB per request; a connection cap holds bytes back too.
                let mut streams = target / (4 * MIB);
                if quota_streams != UNLIMITED_STREAMS {
                    streams = streams.min(quota_streams.max(1));
                }
                let in_flight = (streams * 4 * MIB).min(target);
                completed += goodput(in_flight);
                errors += errors_per_window / 10;
                quota_streams = controller
                    .sync(
                        WorkerUsage {
                            used_bytes: in_flight,
                            peak_bytes: target,
                            used_streams: streams,
                            max_task_streams: 1,
                            completed_bytes_total: completed,
                            congestion_errors_total: errors,
                            ..usage(1, seq)
                        },
                        now,
                    )
                    .quota_streams;
            }
        }
        now
    }

    #[test]
    fn the_budget_ramps_to_the_knee_of_cluster_goodput() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        // Goodput follows the budget up to a 100 MiB/s link (knee at 400 MiB).
        let link = |target: i64| (target / 4).min(100 * MIB);
        let now = run_windows(&controller, t0, 20, 0, link);
        let snapshot = controller.snapshot(now);
        assert!(
            // 486 MiB is where the ramp settles; a steady-state probe cycle
            // may be testing 364 or 607 MiB when the run ends.
            (300 * MIB..=620 * MIB).contains(&snapshot.target_bytes),
            "settled at {} MiB",
            snapshot.target_bytes / MIB
        );
        assert_ne!(snapshot.phase, "startup");
    }

    #[test]
    fn max_bandwidth_holds_goodput_near_the_cap() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(
            ControllerConf {
                max_bandwidth: 50 * MIB as u64,
                ..conf()
            },
            "c1",
            t0,
        );
        controller.sync(usage(1, 1), t0);
        let link = |target: i64| (target / 4).min(100 * MIB);
        let now = run_windows(&controller, t0, 30, 0, link);
        let goodput = link(controller.snapshot(now).target_bytes);
        assert!(
            (40 * MIB..=56 * MIB).contains(&goodput),
            "goodput {} MiB/s at {} MiB",
            goodput / MIB,
            controller.snapshot(now).target_bytes / MIB
        );
    }

    #[test]
    fn congestion_errors_cut_the_budget_and_the_connections() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        let link = |target: i64| (target / 4).min(100 * MIB);
        let now = run_windows(&controller, t0, 12, 0, link);
        let before = controller.snapshot(now);
        assert_eq!(before.connection_cap, UNLIMITED_STREAMS);

        // Half the requests of every interval are retried: cut at once, not
        // at the end of the probe window, and cut hard.
        let now = run_windows(&controller, now, 1, 500, link);
        let after = controller.snapshot(now);
        assert!(after.congestion_cuts >= 1);
        assert!(after.target_bytes <= before.target_bytes / 2);
        assert!(after.connection_cap > 0);
        assert!(after.connection_cap <= before.used_streams / 2);

        // Clean windows give the connections back a tenth at a time, and the
        // cap goes away once it is no longer what holds the worker back.
        let now = run_windows(&controller, now, 3, 0, link);
        let recovering = controller.snapshot(now);
        assert_eq!(recovering.congestion_cuts, after.congestion_cuts);
        assert!(recovering.connection_cap > after.connection_cap);
        let now = run_windows(&controller, now, 80, 0, link);
        assert_eq!(controller.snapshot(now).connection_cap, UNLIMITED_STREAMS);
    }

    #[test]
    fn a_silent_worker_leaves_the_ledger_and_frees_its_share() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(
            WorkerUsage {
                used_bytes: 64 * MIB,
                ..usage(1, 1)
            },
            t0,
        );
        controller.sync(usage(2, 1), t0);
        assert_eq!(
            dispatch(&controller, &[1, 2], price(16), t0),
            Dispatch::Blocked(BlockReason::Budget)
        );

        // Worker 1 stops syncing; worker 2 keeps going.
        let later = t0 + Duration::from_secs(6);
        controller.sync(usage(2, 2), later);
        assert_eq!(controller.snapshot(later).workers, 1);
        // The lost worker is no longer a dispatch target, and its bytes no
        // longer count against the budget.
        assert_eq!(
            dispatch(&controller, &[1], price(16), later),
            Dispatch::Blocked(BlockReason::NoWorker)
        );
        assert_eq!(
            dispatch(&controller, &[1, 2], price(16), later),
            Dispatch::Worker(2)
        );
    }

    #[test]
    fn a_worker_that_joins_gets_the_budget_a_busy_worker_no_longer_needs() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        // Worker 1 takes the whole 64 MiB budget.
        for _ in 0..4 {
            assert_eq!(
                dispatch(&controller, &[1], price(16), t0),
                Dispatch::Worker(1)
            );
        }
        let t1 = t0 + Duration::from_secs(1);
        let busy = |used_mib: i64, released_mib: i64, seq: u64| WorkerUsage {
            used_bytes: used_mib * MIB,
            peak_bytes: used_mib * MIB,
            used_streams: used_mib / 4,
            released_bytes_total: released_mib * MIB,
            completed_bytes_total: released_mib * MIB,
            ..usage(1, seq)
        };
        assert_eq!(controller.sync(busy(64, 0, 3), t1).quota_bytes, 64 * MIB);
        // Worker 2 joins: nothing is free for it yet.
        assert_eq!(controller.sync(usage(2, 1), t1).quota_bytes, 0);
        assert_eq!(
            dispatch(&controller, &[1, 2], price(16), t1),
            Dispatch::Blocked(BlockReason::Budget)
        );

        // One of worker 1's tasks finishes. The freed task's worth of budget
        // is headroom, and headroom goes to whoever holds least: the next
        // task starts on worker 2 instead of queueing behind worker 1.
        let t2 = t1 + Duration::from_secs(1);
        assert_eq!(controller.sync(busy(48, 16, 4), t2).quota_bytes, 48 * MIB);
        assert_eq!(controller.sync(usage(2, 2), t2).quota_bytes, 16 * MIB);
        assert_eq!(
            dispatch(&controller, &[1, 2], price(16), t2),
            Dispatch::Worker(2)
        );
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

    #[test]
    fn a_restart_returns_to_the_configured_limits() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        controller.update_limits(LimitsUpdate {
            max_connections: Some(7),
            paused: Some(true),
            ..LimitsUpdate::default()
        });
        let before = controller.snapshot(t0);
        assert!(before.paused);
        assert_eq!(before.max_connections, 7);

        controller.restart(t0);
        let after = controller.snapshot(t0);
        assert!(!after.paused);
        assert_eq!(after.max_connections, 0);
        assert_eq!(after.workers, 0);
        // Workers must see a new controller, or it could not tell the quotas
        // it inherits from quotas it granted.
        assert_ne!(after.controller_id, before.controller_id);
    }

    #[test]
    fn a_restarted_controller_resumes_from_the_quotas_workers_hold() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c2", t0);
        for id in [1, 2] {
            controller.sync(
                WorkerUsage {
                    controller_id: "c1".to_string(),
                    quota_bytes: 300 * MIB,
                    used_bytes: 300 * MIB,
                    ..usage(id, 77)
                },
                t0,
            );
        }
        let snapshot = controller.snapshot(t0);
        assert_eq!(snapshot.target_bytes, 600 * MIB);
        assert_eq!(snapshot.phase, "steady");
        assert!(!snapshot.conflict);
    }

    #[test]
    fn two_live_controllers_are_reported_as_a_conflict() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        let grant = controller.sync(usage(1, 1), t0);
        assert!(!grant.conflict);

        // The worker keeps coming back with another controller's id even
        // though this one answered it: someone else is answering too.
        let mut now = t0;
        let mut grant = grant;
        for seq in 2..14 {
            now += Duration::from_secs(1);
            grant = controller.sync(
                WorkerUsage {
                    controller_id: "other".to_string(),
                    ..usage(1, seq)
                },
                now,
            );
        }
        assert!(grant.conflict);
        assert_eq!(
            dispatch(&controller, &[1], price(1), now),
            Dispatch::Blocked(BlockReason::Conflict)
        );

        // The other controller goes away: the conflict clears on its own.
        for seq in 14..30 {
            now += Duration::from_secs(1);
            grant = controller.sync(usage(1, seq), now);
        }
        assert!(!grant.conflict);
        assert_eq!(
            dispatch(&controller, &[1], price(1), now),
            Dispatch::Worker(1)
        );
    }

    #[test]
    fn limits_can_change_at_runtime() {
        let t0 = Instant::now();
        let controller = ConcurrencyController::new(conf(), "c1", t0);
        controller.sync(usage(1, 1), t0);
        controller.update_limits(LimitsUpdate {
            paused: Some(true),
            max_connections: Some(10),
            ..LimitsUpdate::default()
        });
        assert_eq!(
            dispatch(&controller, &[1], price(1), t0),
            Dispatch::Blocked(BlockReason::Paused)
        );
        assert_eq!(controller.sync(usage(1, 2), t0).quota_streams, 10);
        controller.update_limits(LimitsUpdate {
            paused: Some(false),
            ..LimitsUpdate::default()
        });
        assert_eq!(
            dispatch(&controller, &[1], price(1), t0),
            Dispatch::Worker(1)
        );
    }
}
