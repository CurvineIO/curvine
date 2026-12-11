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

mod allocation;
mod conflict;
mod dispatch;
mod ledger;
mod snapshot;
mod types;
mod window;

pub use self::types::{
    BlockReason, ControllerConf, ControllerSnapshot, Dispatch, Grant, LimitsUpdate, Refused,
    TaskPrice, WorkerUsage, UNLIMITED_STREAMS,
};

use self::allocation::{split_in_units, Claim};
use self::ledger::WorkerEntry;
use crate::concurrency::prober::{BudgetProber, ProbePolicy};
use curvine_config::ClusterConf;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A worker whose tasks have waited this many sync intervals with nothing
/// running is starved. A fresh grant shows as running work within one.
const STARVED_SYNC_INTERVALS: u32 = 2;
/// Up to this many workers every sync recomputes every quota, so the answer
/// a worker gets includes what it has just reported.
const ALLOCATE_EVERY_SYNC_WORKERS: usize = 128;
/// Recomputing the quotas is one pass over the whole ledger under the
/// controller lock, and every worker may sync ten times a second: left alone
/// the lock would be held for a time that grows with the square of the
/// cluster. So recomputations are kept this far apart for every worker
/// beyond [`ALLOCATE_EVERY_SYNC_WORKERS`], and a sync in between is answered
/// with the quota the last one gave that worker.
///
/// That quota does not know what the worker has just reported. A worker
/// that runs nothing, holds no quota and reports new work is recomputed for
/// at once, see [`State::left_idle`]. Any other waits for its next sync,
/// which a worker makes within 250 ms while a task waits for quota. This
/// includes a worker that reports for the first time while it runs tasks,
/// as workers do after the controller restarts: unless a recomputation is
/// due no recomputation has seen it, and it is told to start nothing more
/// until its next sync.
///
/// The `lock_hold_time_by_cluster_size` test measures the cost. On one core
/// of an i9-11900K a recomputation takes about 0.07 us per worker, 0.15 us
/// with a connection cap: 65 to 140 us for 1000 workers, which at ten syncs
/// a second from each of them is most of that core, or more than all of it.
/// Spaced like this the recomputations take about 5% of the core at most
/// (near 180 workers) and 1 to 2% for 1000 to 5000 workers.
const ALLOCATION_SPACING_PER_WORKER: Duration = Duration::from_micros(10);
/// Recomputations are never further apart than this: half of the shortest
/// time between two syncs of one worker, so that a worker's answer includes
/// at least its previous report even when one of the two took up to 50 ms
/// longer to arrive than the other.
const ALLOCATION_SPACING_MAX: Duration = Duration::from_millis(50);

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
    /// Checks the sample of requests above has been gathered over.
    congestion_checks: u32,
    congestion_skip: u32,
    window_blocked: bool,
    /// A task larger than the whole budget, or than the connection cap, is
    /// waiting for the cluster to drain: when it was last refused, and its
    /// price.
    oversized_waiting: Option<(Instant, TaskPrice)>,

    /// Connection cap in force after a congestion cut, below the configured one.
    conn_backoff: Option<i64>,
    hold_windows: u32,
    /// Budget that a window within a tenth of `max_bandwidth` showed to be
    /// worth the cap. Growth stops there until a window at that budget
    /// stays under the cap.
    bandwidth_ceiling: Option<i64>,
    /// Consecutive windows over `max_bandwidth` with the budget at its floor.
    over_cap_at_floor: u32,
    /// Set while the cluster drains to a budget that was lowered: the
    /// windows dropped since. Windows are not judged meanwhile; see
    /// [`State::settle_after`].
    settling: Option<u32>,
    /// The budget the last congestion cut left, larger with every window
    /// since. The probe's ramp stops there.
    ramp_ceiling: Option<i64>,
    /// Quotas reported by workers a previous controller was serving, what
    /// those workers had in flight, and until when further ones still count
    /// towards the budget to resume from.
    inherited_bytes: i64,
    inherited_used: i64,
    inherit_until: Option<Instant>,

    conflict_first: Option<Instant>,
    conflict_last: Option<Instant>,

    last_goodput: u64,
    windows_evaluated: u64,
    windows_dropped: [u64; 3],
    congestion_cuts: u64,
    congestion_errors: u64,
    dispatch_blocked_budget: u64,
    /// When the quotas were last recomputed.
    allocated_at: Option<Instant>,
    /// No worker can have been silent for longer than the TTL before this.
    expiry_scan_after: Instant,
}

impl State {
    fn new(conf: ControllerConf, id: String, now: Instant) -> Self {
        let policy = ProbePolicy {
            ramp_after_gain: true,
            ..ProbePolicy::new(conf.min_bytes, conf.max_bytes, conf.probe_window)
        };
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
            congestion_checks: 0,
            congestion_skip: 0,
            window_blocked: false,
            oversized_waiting: None,
            conn_backoff: None,
            hold_windows: 0,
            bandwidth_ceiling: None,
            over_cap_at_floor: 0,
            settling: None,
            ramp_ceiling: None,
            inherited_bytes: 0,
            inherited_used: 0,
            inherit_until: None,
            conflict_first: None,
            conflict_last: None,
            last_goodput: 0,
            windows_evaluated: 0,
            windows_dropped: [0; 3],
            congestion_cuts: 0,
            congestion_errors: 0,
            dispatch_blocked_budget: 0,
            allocated_at: None,
            expiry_scan_after: now,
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
        if state.allocation_due(now) || state.left_idle(usage.worker_id) {
            state.allocate(now);
        } else {
            state.withdraw_unneeded(usage.worker_id);
        }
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
}

impl State {
    fn connection_cap(&self) -> Option<i64> {
        match (self.conf.max_connections, self.conn_backoff) {
            (0, backoff) => backoff,
            (max, Some(backoff)) => Some(backoff.min(max)),
            (max, None) => Some(max),
        }
    }

    fn set_target(&mut self, target: i64) {
        let previous = self.target;
        self.target = target.clamp(self.conf.min_bytes, self.conf.max_bytes);
        let target = self.target;
        self.prober.rebase(target);
        self.settle_after(previous);
    }

    /// Back to the low end of the range as a controller that has just
    /// started: with the ramp. Steady state is for a budget that goodput was
    /// measured at. At the low end it has no smaller budget to compare with,
    /// and all it does there is wait ten windows before it tries one task
    /// more: minutes, for a cluster that a budget of three tasks holds back.
    ///
    /// What a congestion cut left goes with the budget it was about: the
    /// bound on the ramp, the hold, the connection cap, and the wait for
    /// the cluster to drain to the cut. They were measured on workers that
    /// are no longer in the ledger, and a ramp that stopped at that bound
    /// would be the wait again. The retried requests counted towards the
    /// next cut were theirs as well.
    fn start_over(&mut self) {
        self.target = self.conf.min_bytes;
        self.prober.restart();
        self.ramp_ceiling = None;
        self.conn_backoff = None;
        self.hold_windows = 0;
        self.settling = None;
        self.forget_congestion_sample();
    }

    /// The budget has been taken over from the quotas that workers hold,
    /// above the low end. Where they run what they hold, that budget was
    /// in force a moment ago and the probe goes on from it in steady state:
    /// a ramp would put half as many tasks again onto a cluster that is
    /// at its knee. Where they run less than half of it, the cluster was
    /// idle when the controller before this one left, at whatever budget it
    /// had come to, and nothing says that this is near the knee. When work
    /// comes, the ramp finds out in a few windows what steady state takes a
    /// probe cycle a step for, as it does from the low end.
    fn resume_probe(&mut self) {
        let idle = self.inherited_used.saturating_mul(2) < self.target;
        if idle {
            self.prober.restart();
        } else {
            self.prober.rebase(self.target);
        }
    }

    /// Whether enough time has passed since the quotas were last recomputed;
    /// see [`ALLOCATION_SPACING_PER_WORKER`].
    fn allocation_due(&self, now: Instant) -> bool {
        let beyond = self
            .workers
            .len()
            .saturating_sub(ALLOCATE_EVERY_SYNC_WORKERS);
        let spacing = ALLOCATION_SPACING_PER_WORKER
            .saturating_mul(beyond as u32)
            .min(ALLOCATION_SPACING_MAX);
        self.allocated_at
            .is_none_or(|at| now.saturating_duration_since(at) >= spacing)
    }

    /// Whether the worker that has just reported cannot wait for a spaced
    /// recomputation: it has work, runs none of it, the quota it holds
    /// admits none of it, and the last recomputation did not know all of
    /// that work. This is the worker the dispatcher gives a task to when the
    /// budget has room and the worker has no quota yet; without an answer
    /// that includes the task it would sit idle until it asks again.
    ///
    /// The queue must have grown, so this happens at most twice for a
    /// dispatch that is granted (the second time while the task counts both
    /// as on its way and as reported) and once for a worker's first report.
    /// A worker that stays without quota because the budget has none for it
    /// waits for the spaced recomputations.
    fn left_idle(&self, worker_id: u32) -> bool {
        let Some(entry) = self.workers.get(&worker_id) else {
            return false;
        };
        let used = entry.usage.used_bytes;
        used <= 0
            && entry.outstanding_bytes() - used > entry.allocated_queue
            && (entry.quota_bytes <= 0 || entry.quota_streams == 0)
    }

    /// The quotas are not recomputed for this report, and the worker would
    /// be told a quota that was worked out from an earlier one. Where it
    /// has since finished tasks, or a task that counted both as on its way
    /// and as reported has stopped counting twice, that quota has room the
    /// worker was never meant to have: the dispatcher would see room for a
    /// task on a worker that already runs some, and send it there instead
    /// of where least is running. Each such task raises what the worker
    /// needs, and the budget gathers on few workers. So the worker is told
    /// only what its report still needs, and the headroom it had; what it
    /// gives up is shared out by the next recomputation. Its connection
    /// quota stays: a task is placed by both quotas, and the bytes withhold
    /// it.
    fn withdraw_unneeded(&mut self, worker_id: u32) {
        let sync_interval = self.conf.sync_interval;
        let Some(entry) = self.workers.get_mut(&worker_id) else {
            return;
        };
        let need = entry.bytes(sync_interval).need();
        let headroom = (entry.quota_bytes - entry.allocated_need).max(0);
        entry.quota_bytes = entry.quota_bytes.min(need.saturating_add(headroom));
        entry.allocated_need = entry.allocated_need.min(need);
    }

    /// Give every worker a quota; see [`split_in_units`].
    fn allocate(&mut self, now: Instant) {
        self.allocated_at = Some(now);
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
                        horizon: demand.covered(),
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
            entry.allocated_queue = byte_claims[index].queued;
            entry.allocated_need = byte_claims[index].need();
        }
    }
}

#[cfg(test)]
mod tests;
