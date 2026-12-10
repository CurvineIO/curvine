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

use super::capacity_balance::{
    plan_capacity_balance, BalancePlan, PlanOutcome, WorkerCapacity, DEFAULT_THRESHOLD_BPS,
};
use super::fs::policy::{ChooseContext, WeightedWorkerPolicy, WorkerPolicy};
use super::fs::MasterFilesystem;
use super::master_metrics::MasterMetrics;
use super::replication::master_replication_manager::{MasterReplicationManager, MoveRequest};
use curvine_error::{FsError, FsResult};
use curvine_model::WorkerInfo;
use curvine_runtime::common::LocalTime;
use curvine_runtime::sync::FastMutex;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const BLOCKS_PER_TICK: usize = 128;
const TICK: Duration = Duration::from_millis(200);
type Epoch = (u64, u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Disabled,
    #[default]
    Idle,
    Running,
    Stopping,
    Stopped,
    Balanced,
    Blocked,
    LeadershipChanged,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
            Self::Balanced => "balanced",
            Self::Blocked => "blocked",
            Self::LeadershipChanged => "leadership_changed",
        }
    }
}
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct BalanceStatus {
    phase: Phase,
    threshold_bps: Option<u16>,
    round: u64,
    round_budget_bytes: u64,
    round_admitted_bytes: u64,
    completed_moves: u64,
    inflight_block: Option<i64>,
    detail: Option<String>,
}

#[derive(Default)]
struct State {
    status: BalanceStatus,
    epoch: Option<Epoch>,
    round: Option<Round>,
    pending: Option<Pending>,
}

struct Round {
    sources: Vec<(u32, u64)>,
    targets: BTreeMap<u32, u64>,
    sessions: BTreeMap<u32, String>,
    source_index: usize,
    cursor: Option<i64>,
    remaining: u64,
}
struct Pending {
    len: u64,
    block_id: i64,
    request: MoveRequest,
    /// A successful Move has been acknowledged by metadata. The watermark is
    /// captured only then, so pre-delete heartbeats cannot satisfy settlement.
    observed_at_ms: Option<u64>,
    refresh_deadline: Option<Instant>,
}

pub(crate) struct CapacityBalancer {
    // Serializes control operations with each bounded scan/admission step.
    state: FastMutex<State>,
    metrics: &'static MasterMetrics,
}

impl CapacityBalancer {
    pub(crate) fn new(metrics: &'static MasterMetrics, enabled: bool) -> Self {
        let balancer = Self {
            state: FastMutex::new(State::default()),
            metrics,
        };
        balancer.metrics.balancer.set_state(if enabled {
            Phase::Idle.as_str()
        } else {
            Phase::Disabled.as_str()
        });
        balancer
    }

    pub(crate) fn start(
        &self,
        fs: &MasterFilesystem,
        threshold: Option<u16>,
    ) -> FsResult<BalanceStatus> {
        let mut state = self.state.lock();
        let epoch = fs.drain_delete_epoch();
        fs.master_monitor.check_serving()?;
        if !fs.conf.balancer_enabled {
            return Err(FsError::unsupported("capacity balancer is disabled"));
        }
        let threshold = threshold.unwrap_or(DEFAULT_THRESHOLD_BPS);
        if threshold > 10_000 {
            return Err(FsError::invalid_argument(
                "threshold must be between 0 and 1",
            ));
        }
        self.observe_epoch(fs, &mut state);
        if state.status.phase == Phase::Running {
            return if state.status.threshold_bps == Some(threshold) {
                Ok(state.status.clone())
            } else {
                Err(FsError::in_progress_msg(
                    "stop the current balancing run before changing its threshold",
                ))
            };
        }
        if state.pending.is_some() {
            return Err(FsError::in_progress_msg("previous Move has not settled"));
        }
        if !fs.can_dispatch_drain_deletes(epoch) {
            return Err(FsError::not_leader("balancer leadership changed"));
        }
        *state = State {
            epoch: Some(epoch),
            status: BalanceStatus {
                phase: Phase::Running,
                threshold_bps: Some(threshold),
                ..Default::default()
            },
            ..Default::default()
        };
        self.metrics.balancer.set_state(Phase::Running.as_str());
        Ok(state.status.clone())
    }

    pub(crate) fn stop(&self, fs: &MasterFilesystem) -> FsResult<BalanceStatus> {
        let mut state = self.state.lock();
        fs.master_monitor.check_serving()?;
        self.observe_epoch(fs, &mut state);
        if state.status.phase == Phase::Running {
            state.stop();
        }
        let status = if fs.conf.balancer_enabled {
            state.status.phase.as_str()
        } else {
            Phase::Disabled.as_str()
        };
        self.metrics.balancer.set_state(status);
        Ok(state.status.clone())
    }

    pub(crate) fn status(&self, fs: &MasterFilesystem) -> FsResult<BalanceStatus> {
        let mut state = self.state.lock();
        fs.master_monitor.check_serving()?;
        self.observe_epoch(fs, &mut state);
        let phase = if fs.conf.balancer_enabled {
            state.status.phase
        } else {
            Phase::Disabled
        };
        self.metrics.balancer.set_state(phase.as_str());
        Ok(if fs.conf.balancer_enabled {
            state.status.clone()
        } else {
            BalanceStatus {
                phase: Phase::Disabled,
                ..Default::default()
            }
        })
    }

    fn observe_epoch(&self, fs: &MasterFilesystem, state: &mut State) {
        if state
            .epoch
            .is_some_and(|epoch| !fs.can_dispatch_drain_deletes(epoch))
            && matches!(state.status.phase, Phase::Running | Phase::Stopping)
        {
            state.leadership_changed(&self.metrics.balancer);
        }
    }

    pub(crate) async fn run(
        self: Arc<Self>,
        fs: MasterFilesystem,
        replication: Arc<MasterReplicationManager>,
        mut stopped: tokio::sync::oneshot::Receiver<()>,
    ) {
        let mut ticker = tokio::time::interval(TICK);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => break,
                _ = ticker.tick() => {
                    let (balancer, fs, replication) = (self.clone(), fs.clone(), replication.clone());
                    if let Err(error) = tokio::task::spawn_blocking(move || balancer.tick(&fs, &replication)).await {
                        log::error!("Capacity balancer task exited: {}", error);
                        break;
                    }
                }
            }
        }
    }

    fn tick(&self, fs: &MasterFilesystem, replication: &MasterReplicationManager) {
        let mut state = self.state.lock();
        self.observe_epoch(fs, &mut state);
        self.metrics.balancer.set_state(state.status.phase.as_str());
        if let Err(error) = state.advance(fs, replication, &self.metrics.balancer) {
            self.metrics.balancer.error("internal_error");
            state.block(error.to_string());
        }
        self.metrics.balancer.set_state(state.status.phase.as_str());
    }
}

impl State {
    fn stop(&mut self) {
        self.round = None;
        self.status.phase = if self.pending.is_some() {
            Phase::Stopping
        } else {
            Phase::Stopped
        };
    }

    fn leadership_changed(&mut self, metrics: &super::master_metrics::BalancerMetrics) {
        self.round = None;
        self.pending = None;
        self.status.inflight_block = None;
        metrics.inflight_moves.set(0);
        self.status.phase = Phase::LeadershipChanged;
        self.status.detail = Some("serving epoch changed; a new manual start is required".into());
    }

    fn block(&mut self, detail: impl Into<String>) {
        self.round = None;
        self.status.phase = Phase::Blocked;
        self.status.detail = Some(detail.into());
    }

    fn advance(
        &mut self,
        fs: &MasterFilesystem,
        replication: &MasterReplicationManager,
        metrics: &super::master_metrics::BalancerMetrics,
    ) -> FsResult<()> {
        if let Some(pending) = self.pending.as_mut() {
            let Some(settlement) = pending.settled(fs, replication)? else {
                return Ok(());
            };
            let (confirmed, fresh) = settlement;
            let pending_len = pending.len;
            self.pending = None;
            self.status.inflight_block = None;
            metrics.inflight_moves.set(0);
            if confirmed {
                self.status.completed_moves = self.status.completed_moves.saturating_add(1);
                metrics.bytes_moved_total.inc_by(pending_len as i64);
            }
            if self.status.phase == Phase::Stopping {
                if !confirmed {
                    metrics.error("move_not_settled");
                }
                self.status.phase = Phase::Stopped;
            } else if self.status.phase == Phase::Running && (!confirmed || !fresh) {
                if !confirmed {
                    metrics.error("move_not_settled");
                }
                self.block(if confirmed {
                    "Move completed but fresh capacity reports were not observed"
                } else {
                    "Move did not settle with a released source and fresh capacity reports"
                });
            }
        }
        if self.status.phase != Phase::Running {
            return Ok(());
        }
        let Some(epoch) = self.epoch else {
            // Running without an epoch is a controller bug. Block instead of
            // panicking so the diagnostic lands in the status field.
            self.block("running balancer has no serving epoch");
            return Ok(());
        };
        if self.round.is_none() {
            self.begin_round(fs, metrics)?;
        }
        let Some(round) = self.round.as_mut() else {
            return Ok(());
        };
        if let Some((len, pending)) = round.scan(fs, replication, metrics, epoch)? {
            self.status.round_admitted_bytes += len;
            self.status.inflight_block = Some(pending.block_id);
            metrics.inflight_moves.set(1);
            metrics.bytes_admitted_total.inc_by(len as i64);
            self.pending = Some(pending);
        } else if round.source_index == round.sources.len() {
            if self.status.round_admitted_bytes == 0 {
                self.block("no eligible block fits the current source, target and round budgets");
                metrics.error("no_progress");
            } else {
                // All admitted Moves have settled, including fresh capacity evidence.
                self.round = None;
            }
        }
        Ok(())
    }

    fn begin_round(
        &mut self,
        fs: &MasterFilesystem,
        metrics: &super::master_metrics::BalancerMetrics,
    ) -> FsResult<()> {
        let mut samples = Vec::new();
        let mut sessions = BTreeMap::new();
        let now = LocalTime::mills();
        {
            let workers = fs.worker_manager.read();
            for worker in workers
                .worker_map
                .workers()
                .values()
                .filter(|w| fresh(fs, w, now))
            {
                if let Some(sample) = WorkerCapacity::from_live_worker(worker) {
                    samples.push(sample);
                    sessions.insert(sample.worker_id, worker.worker_session_id.clone());
                }
            }
        }
        let plan = plan_capacity_balance(
            &samples,
            self.status.threshold_bps.unwrap_or(DEFAULT_THRESHOLD_BPS),
            fs.conf.balancer_bytes_per_iteration,
        )
        .map_err(|error| FsError::invalid_argument(error.to_string()))?;
        match plan.outcome {
            PlanOutcome::Balanced => {
                self.status.phase = Phase::Balanced;
                metrics.set_state(Phase::Balanced.as_str());
            }
            PlanOutcome::Planned => {
                self.status.round = self.status.round.saturating_add(1);
                metrics.rounds_total.inc();
                metrics
                    .round_bytes_planned_total
                    .inc_by(plan.total_bytes as i64);
                self.status.round_budget_bytes = plan.total_bytes;
                self.status.round_admitted_bytes = 0;
                self.round = Some(Round::from_plan(plan, sessions));
            }
            PlanOutcome::NoEligibleWorkers => {
                self.block("no fresh Worker to plan against");
                metrics.set_state(Phase::Blocked.as_str());
                metrics.error("no_feasible_move");
            }
            PlanOutcome::NoFeasibleMove => {
                self.block("no feasible source and target byte budgets");
                metrics.set_state(Phase::Blocked.as_str());
                metrics.error("no_feasible_move");
            }
            PlanOutcome::BudgetExhausted => {
                self.block("round budget is zero; set master.balancer_bytes_per_iteration");
                metrics.set_state(Phase::Blocked.as_str());
                metrics.error("no_feasible_move");
            }
        }
        Ok(())
    }
}

fn fresh(fs: &MasterFilesystem, worker: &WorkerInfo, now: u64) -> bool {
    worker.weight > 0
        && worker.capacity > 0
        && !worker.worker_session_id.is_empty()
        && now.saturating_sub(worker.last_update) <= fs.conf.worker_lost_interval_ms()
}

impl Round {
    fn from_plan(plan: BalancePlan, sessions: BTreeMap<u32, String>) -> Self {
        Self {
            // `planned_bytes` sum to `total_bytes` on each side. Using the
            // per-Worker `limit_bytes` instead would let the round admit more
            // than its configured byte budget.
            sources: plan
                .sources
                .into_iter()
                .filter(|b| b.planned_bytes > 0)
                .map(|b| (b.worker_id, b.planned_bytes))
                .collect(),
            targets: plan
                .targets
                .into_iter()
                .filter(|b| b.planned_bytes > 0)
                .map(|b| (b.worker_id, b.planned_bytes))
                .collect(),
            sessions,
            source_index: 0,
            cursor: None,
            remaining: plan.total_bytes,
        }
    }

    /// Read at most one reverse-index page, without holding the namespace lock
    /// across ticks. Consume both budgets only when the tracker admits a Move.
    fn scan(
        &mut self,
        fs: &MasterFilesystem,
        replication: &MasterReplicationManager,
        metrics: &super::master_metrics::BalancerMetrics,
        epoch: Epoch,
    ) -> FsResult<Option<(u64, Pending)>> {
        let Some(&(source, source_left)) = self.sources.get(self.source_index) else {
            return Ok(None);
        };
        if source_left == 0 || self.remaining == 0 || self.targets.values().all(|bytes| *bytes == 0)
        {
            self.next_source();
            return Ok(None);
        }
        let now = LocalTime::mills();
        let source_session = &self.sessions[&source];
        let (ids, next) = {
            let dir = fs.fs_dir.read();
            let workers = fs.worker_manager.read();
            if !workers.get_worker(source).is_some_and(|w| {
                w.is_live() && fresh(fs, w, now) && w.worker_session_id == *source_session
            }) {
                self.next_source();
                return Ok(None);
            }
            dir.scan_worker_block_ids(source, self.cursor, BLOCKS_PER_TICK)?
        };
        for block_id in ids {
            if replication.block_copy_busy(block_id) {
                metrics.skipped("busy");
                continue;
            }
            if !fs.can_dispatch_drain_deletes(epoch) {
                metrics.skipped("leadership_changed");
                continue;
            }
            let dir = fs.fs_dir.read();
            let workers = fs.worker_manager.read();
            let Some(block) = dir.replication_block_state(block_id)? else {
                continue;
            };
            if !block.complete {
                metrics.skipped("incomplete");
                continue;
            }
            if block.len <= 0 || block.len as u64 > source_left.min(self.remaining) {
                metrics.skipped("oversized_or_invalid");
                continue;
            }
            let len = block.len as u64;
            let registered = workers.worker_map.workers();
            let excluded = registered
                .keys()
                .copied()
                .filter(|id| {
                    !self
                        .targets
                        .get(id)
                        .is_some_and(|remaining| *remaining >= len)
                        || block.locations.iter().any(|loc| loc.worker_id == *id)
                        || !registered.get(id).is_some_and(|w| {
                            fresh(fs, w, now)
                                && self.sessions.get(id) == Some(&w.worker_session_id)
                                && w.allocatable_available() >= block.len
                                && w.replication_reservations.len()
                                    < fs.conf.replication_max_inflight_per_target
                                && !w.replication_reservations.contains_key(&block_id)
                                && workers.drain_witness(block_id, *id).is_some()
                        })
                })
                .collect();
            let Ok(chosen) = WeightedWorkerPolicy::new()
                .choose(registered, ChooseContext::with_num(1, block.len, excluded))
            else {
                metrics.skipped("no_target");
                continue;
            };
            let Some(target) = chosen.first().map(|w| w.worker_id) else {
                continue;
            };
            let Some(target_worker) = registered.get(&target) else {
                continue;
            };
            let request = MoveRequest {
                source,
                target,
                source_session: source_session.clone(),
                target_session: target_worker.worker_session_id.clone(),
            };
            let eligible =
                MasterReplicationManager::eligible_move(&block, &workers, block_id, &request);
            drop(workers);
            drop(dir);
            if eligible && replication.try_queue_move_in_epoch(block_id, request.clone(), epoch) {
                self.sources[self.source_index].1 -= len;
                self.remaining -= len;
                *self
                    .targets
                    .get_mut(&target)
                    .expect("selected target has a budget") -= len;
                self.cursor = Some(block_id);
                return Ok(Some((
                    len,
                    Pending {
                        len,
                        block_id,
                        request,
                        observed_at_ms: None,
                        refresh_deadline: None,
                    },
                )));
            }
        }
        if next.is_none() {
            self.next_source();
        } else {
            self.cursor = next;
        }
        Ok(None)
    }

    fn next_source(&mut self) {
        self.source_index += 1;
        self.cursor = None;
    }
}

impl Pending {
    fn settled(
        &mut self,
        fs: &MasterFilesystem,
        replication: &MasterReplicationManager,
    ) -> FsResult<Option<(bool, bool)>> {
        if replication.block_copy_busy(self.block_id) {
            return Ok(None);
        }
        let dir = fs.fs_dir.read();
        let workers = fs.worker_manager.read();
        let (Some(source), Some(target)) = (
            workers.get_worker(self.request.source),
            workers.get_worker(self.request.target),
        ) else {
            return Ok(Some((false, false)));
        };
        if source.worker_session_id != self.request.source_session
            || target.worker_session_id != self.request.target_session
        {
            return Ok(Some((false, false)));
        }
        if workers.has_replica_release(self.block_id, self.request.source) {
            // The release is authoritative only after the Worker has reported
            // the deletion and the metadata callback has removed the source.
            return Ok(None);
        }
        let Some(state) = dir.replication_block_state(self.block_id)? else {
            return Ok(Some((false, false)));
        };
        let source_present = state
            .locations
            .iter()
            .any(|loc| loc.worker_id == self.request.source);
        let target_present = state
            .locations
            .iter()
            .any(|loc| loc.worker_id == self.request.target);
        if source_present {
            // A successful Move first commits the replacement and then queues
            // the fenced source release. Keep the single in-flight Move fenced
            // until the deletion acknowledgement removes the source metadata.
            // The early return above already ruled out a queued release.
            return Ok(Some((false, false)));
        }
        if !target_present || state.needs_replica(self.block_id, &workers) {
            return Ok(Some((false, false)));
        }
        let observed = match self.observed_at_ms {
            Some(observed) => observed,
            None => {
                self.observed_at_ms = Some(source.last_update.max(target.last_update));
                self.refresh_deadline = Some(
                    Instant::now()
                        + Duration::from_millis(fs.conf.worker_lost_interval_ms().max(1)),
                );
                return Ok(None);
            }
        };
        let deadline = self.refresh_deadline.unwrap_or_else(|| {
            Instant::now() + Duration::from_millis(fs.conf.worker_lost_interval_ms().max(1))
        });
        if source.last_update > observed && target.last_update > observed {
            Ok(Some((true, true)))
        } else if Instant::now() >= deadline {
            Ok(Some((true, false)))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::journal::JournalSystem;
    use crate::master::Master;
    use curvine_config::ClusterConf;
    use curvine_model::*;
    use curvine_runtime::common::Utils;
    use curvine_runtime::runtime::AsyncRuntime;

    fn worker_capacity(
        worker_id: u32,
        capacity_bytes: i64,
        used: i64,
        weight: u32,
    ) -> WorkerCapacity {
        WorkerCapacity {
            worker_id,
            weight,
            capacity_bytes,
            available_bytes: capacity_bytes - used,
            cache_used_bytes: used,
            allocatable_bytes: capacity_bytes - used,
        }
    }

    #[test]
    fn round_budgets_never_exceed_the_planned_round_total() {
        let plan = plan_capacity_balance(
            &[
                worker_capacity(7, 300, 150, 3),
                worker_capacity(2, 100, 100, 1),
            ],
            DEFAULT_THRESHOLD_BPS,
            60,
        )
        .unwrap();
        assert_eq!(plan.outcome, PlanOutcome::Planned);
        assert_eq!(plan.total_bytes, 60);
        assert_eq!(plan.sources[0].limit_bytes, 75);

        let round = Round::from_plan(plan, BTreeMap::new());
        assert_eq!(round.remaining, 60);
        assert_eq!(
            round.sources.iter().map(|(_, bytes)| *bytes).sum::<u64>(),
            60
        );
        assert_eq!(round.targets.values().sum::<u64>(), 60);
        assert!(round
            .sources
            .iter()
            .all(|(_, bytes)| *bytes <= round.remaining));
        assert!(round
            .targets
            .values()
            .all(|bytes| *bytes <= round.remaining));
    }

    #[test]
    fn single_fresh_worker_is_reported_as_balanced_not_blocked() {
        let (fs, _conf) = settle_fs("single-worker");
        add_move_workers(&fs, &[1]);
        let mut state = State {
            status: BalanceStatus {
                phase: Phase::Running,
                ..Default::default()
            },
            epoch: Some(fs.drain_delete_epoch()),
            ..Default::default()
        };
        let _serial = Master::metric_test_serial();
        let metrics = Master::get_metrics().unwrap();
        state.begin_round(&fs, &metrics.balancer).unwrap();
        assert_eq!(state.status.phase, Phase::Balanced);
        assert_eq!(state.status.detail, None);
    }

    fn settle_fs(name: &str) -> (MasterFilesystem, ClusterConf) {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.decommission_drain_enabled = true;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "capacity-balancer-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "capacity-balancer-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
        (fs, conf)
    }

    fn add_move_workers(fs: &MasterFilesystem, ids: &[u32]) {
        for id in ids {
            let mut worker = WorkerInfo::new(
                WorkerAddress {
                    worker_id: *id,
                    ..Default::default()
                },
                1,
            );
            worker.worker_session_id = format!("session-{id}");
            worker.last_update = LocalTime::mills();
            worker.add_storage(StorageInfo {
                dir_id: *id,
                storage_id: format!("storage-{id}"),
                capacity: 1 << 30,
                available: 1 << 30,
                ..Default::default()
            });
            fs.add_test_worker(worker);
        }
    }

    fn settle_block(fs: &MasterFilesystem, path: &str, replicas: i32, locations: &[u32]) -> i64 {
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(replicas)
            .build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())
            .unwrap();
        let block = fs
            .add_block(
                path,
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap()
            .block
            .id;
        fs.complete_file(
            path,
            None,
            4,
            vec![CommitBlock {
                block_id: block,
                block_len: 4,
                locations: locations
                    .iter()
                    .map(|worker_id| BlockLocation::with_id(*worker_id))
                    .collect(),
            }],
            "",
            false,
            None,
        )
        .unwrap();
        block
    }

    fn settle_manager(fs: &MasterFilesystem, conf: &ClusterConf) -> Arc<MasterReplicationManager> {
        let rt = Arc::new(AsyncRuntime::single());
        MasterReplicationManager::new(fs, conf, &rt, &fs.worker_manager).unwrap()
    }

    fn pending_move(block_id: i64, source: u32, target: u32) -> Pending {
        Pending {
            len: 4,
            block_id,
            request: MoveRequest {
                source,
                target,
                source_session: format!("session-{source}"),
                target_session: format!("session-{target}"),
            },
            observed_at_ms: None,
            refresh_deadline: None,
        }
    }

    #[test]
    fn settlement_keeps_a_move_fenced_until_the_source_release_is_acknowledged() {
        let (fs, conf) = settle_fs("release-pending");
        add_move_workers(&fs, &[1, 2, 3]);
        let block = settle_block(&fs, "/move", 2, &[1, 2, 3]);
        let manager = settle_manager(&fs, &conf);
        let epoch = fs.drain_delete_epoch();
        {
            let dir = fs.fs_dir.read();
            let state = dir.replication_block_state(block).unwrap().unwrap();
            fs.worker_manager
                .write()
                .queue_move_release(block, 1, &state, 2, epoch);
        }
        assert!(fs.worker_manager.read().has_replica_release(block, 1));

        let mut pending = pending_move(block, 1, 2);
        assert_eq!(pending.settled(&fs, &manager).unwrap(), None);

        // Without the queued release a source still in metadata is not settled.
        let (fs, conf) = settle_fs("source-present");
        add_move_workers(&fs, &[1, 2]);
        let block = settle_block(&fs, "/move", 2, &[1, 2]);
        let manager = settle_manager(&fs, &conf);
        let mut pending = pending_move(block, 1, 2);
        assert_eq!(
            pending.settled(&fs, &manager).unwrap(),
            Some((false, false))
        );
    }

    #[test]
    fn settlement_requires_fresh_capacity_reports_after_the_move() {
        let (fs, conf) = settle_fs("fresh-capacity");
        add_move_workers(&fs, &[1, 2]);
        let block = settle_block(&fs, "/move", 1, &[2]);
        let manager = settle_manager(&fs, &conf);
        let mut pending = pending_move(block, 1, 2);

        // The first observation captures a watermark; pre-move reports cannot
        // settle the Move.
        assert_eq!(pending.settled(&fs, &manager).unwrap(), None);
        let observed = pending.observed_at_ms.unwrap();

        {
            let mut wm = fs.worker_manager.write();
            for id in [1, 2] {
                wm.worker_map.workers.get_mut(&id).unwrap().last_update = observed + 1;
            }
        }
        assert_eq!(pending.settled(&fs, &manager).unwrap(), Some((true, true)));

        // Missing the refresh deadline reports a failed settlement.
        let mut stale = pending_move(block, 1, 2);
        assert_eq!(stale.settled(&fs, &manager).unwrap(), None);
        stale.refresh_deadline = Some(Instant::now() - Duration::from_millis(1));
        assert_eq!(stale.settled(&fs, &manager).unwrap(), Some((true, false)));
    }

    #[test]
    fn stop_keeps_a_pending_move_for_settlement_without_new_admission() {
        let mut state = State {
            status: BalanceStatus {
                phase: Phase::Running,
                ..Default::default()
            },
            pending: Some(Pending {
                len: 1_024,
                block_id: 7,
                request: MoveRequest {
                    source: 1,
                    target: 2,
                    source_session: "source".into(),
                    target_session: "target".into(),
                },
                observed_at_ms: None,
                refresh_deadline: None,
            }),
            ..Default::default()
        };
        state.stop();
        assert_eq!(state.status.phase, Phase::Stopping);
        assert!(state.pending.is_some());
        assert!(state.round.is_none());
    }

    #[test]
    fn leadership_change_clears_only_leader_local_controller_state() {
        use crate::master::Master;

        let _serial = Master::metric_test_serial();
        let metrics = Master::get_metrics().unwrap();
        metrics.balancer.inflight_moves.set(1);
        let mut state = State {
            status: BalanceStatus {
                phase: Phase::Running,
                ..Default::default()
            },
            epoch: Some((1, 2)),
            pending: Some(Pending {
                len: 1_024,
                block_id: 8,
                request: MoveRequest {
                    source: 1,
                    target: 2,
                    source_session: "source".into(),
                    target_session: "target".into(),
                },
                observed_at_ms: None,
                refresh_deadline: None,
            }),
            ..Default::default()
        };
        state.leadership_changed(&metrics.balancer);
        assert_eq!(state.status.phase, Phase::LeadershipChanged);
        assert!(state.pending.is_none());
        assert!(state.round.is_none());
        assert_eq!(state.status.inflight_block, None);
        assert_eq!(metrics.balancer.inflight_moves.get(), 0);
    }
}
