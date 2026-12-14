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

use super::replication_tracker::{
    AckDisposition, InflightSnapshot, ReplicationAttempt, ReplicationState, ReplicationTracker,
    ReportDisposition, UncertainReconciliation,
};
use crate::master::fs::{MasterFilesystem, ReplicaRole, WorkerManager};
use crate::master::meta::ReplicationBlockState;
use crate::master::{Master, MasterMetrics, SyncWorkerManager};
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_fs_api::RpcCode;
use curvine_model::{BlockLocation, ProtoUtils, WorkerAddress, WorkerInfo};
use curvine_proto::{
    PrepareReplicationRequest, PrepareReplicationResponse, ReconcileReplicationRequest,
    ReconcileReplicationResponse, ReportBlockReplicationRequest, SubmitBlockReplicationRequest,
    SubmitBlockReplicationResponse,
};
use curvine_rpc::client::ClientFactory;
use curvine_rpc::message::{Builder, RequestStatus};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_runtime::sync::FastMutex;
use log::{error, info, warn};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep, timeout, Instant};

pub type BlockId = i64;
type WorkerId = u32;

const UNCERTAIN_RECONCILIATION_BATCH_SIZE: usize = 128;
const UNCERTAIN_RECONCILIATION_MAX_BACKOFF_MULTIPLIER: u32 = 64;
const PARKED_REPAIR_PRUNE_BATCH_SIZE: usize = 128;

#[derive(Clone)]
pub struct MasterReplicationManager {
    fs: MasterFilesystem,
    worker_manager: SyncWorkerManager,

    replication_semaphore: Arc<Semaphore>,
    staging_queue_sender: Arc<Sender<BlockId>>,
    tracker: Arc<ReplicationTracker>,

    worker_client_factory: Arc<ClientFactory>,
    replication_enabled: bool,
    submit_timeout: Duration,
    job_timeout_ms: u64,
    reaper_interval: Duration,
    clock_start: Instant,

    metrics: &'static MasterMetrics,
    runtime: Arc<AsyncRuntime>,
    recovery_semaphore: Arc<Semaphore>,
    repairs: Arc<FastMutex<RepairQueue>>,
}

/// Repair demand outlives an individual attempt. One due entry per block, independent of
/// heartbeat events. Both retry queues are bounded per tick and back off independently.
#[derive(Default)]
struct RepairQueue {
    blocks: HashMap<BlockId, u64>,
    due: BinaryHeap<Reverse<(u64, BlockId, u32)>>,
    /// Demands retired while every replica was lost. Retrying cannot succeed
    /// without a source, and block reports never enqueue repairs, so the demand
    /// is parked here until a report restores a location for the block. The
    /// reaper's bounded sweep (`prune_parked_repairs`) re-checks parked ids in
    /// FIFO order (`awaiting_sweep`) so deleted or healthy blocks do not stay
    /// parked forever; the queue may hold stale entries, which membership in
    /// `awaiting_source` filters out. `queued` tracks which ids currently own
    /// an entry, so parking again after an unpark reuses the stale entry
    /// instead of appending a duplicate.
    awaiting_source: HashSet<BlockId>,
    awaiting_sweep: VecDeque<BlockId>,
    queued: HashSet<BlockId>,
}

impl RepairQueue {
    fn record(&mut self, block_id: BlockId, now_ms: u64) {
        if let Some(generation) = self.blocks.get_mut(&block_id) {
            *generation = generation.wrapping_add(1);
        } else {
            self.blocks.insert(block_id, 0);
            self.due.push(Reverse((now_ms, block_id, 0)));
        }
    }

    fn retire_if_unchanged(&mut self, block_id: BlockId, generation: Option<u64>, now_ms: u64) {
        if self.blocks.get(&block_id).copied() == generation {
            self.blocks.remove(&block_id);
        } else {
            // A new loss notification raced the healthy/deleted snapshot.
            // Preserve that demand rather than losing its only wakeup.
            self.due.push(Reverse((now_ms, block_id, 0)));
        }
    }

    /// Park a source-less demand and append it to the FIFO sweep queue, so
    /// successive bounded sweeps make progress through every parked id. Only
    /// one entry per id is kept: when an unparked id still owns an unswept
    /// entry, parking it again reuses that entry instead of appending a
    /// duplicate that would consume extra metadata reads.
    fn park(&mut self, block_id: BlockId) {
        self.awaiting_source.insert(block_id);
        if self.queued.insert(block_id) {
            self.awaiting_sweep.push_back(block_id);
        }
    }

    /// Unpark a demand. A queue entry left behind is skipped by the sweep once
    /// membership checks fail.
    fn unpark(&mut self, block_id: BlockId) -> bool {
        self.awaiting_source.remove(&block_id)
    }
}

/// Relation between a recorded repair demand and the block's current state.
enum RepairNeed {
    /// Under-replicated with at least one live source: an attempt can succeed.
    Actionable(ReplicationBlockState),
    /// Under-replicated with no live source: an attempt cannot succeed until a
    /// block report restores a location.
    SourceLess,
    /// Healthy, deleted, or unknown: the demand is satisfied.
    Satisfied,
}

#[derive(Clone)]
struct WorkerEndpoint {
    address: WorkerAddress,
    session_id: String,
}

impl WorkerEndpoint {
    fn from_worker(worker: &WorkerInfo) -> Self {
        Self {
            address: worker.address.clone(),
            session_id: worker.worker_session_id.clone(),
        }
    }
}

impl MasterReplicationManager {
    pub fn new(
        fs: &MasterFilesystem,
        conf: &ClusterConf,
        rt: &Arc<AsyncRuntime>,
        worker_manager: &SyncWorkerManager,
    ) -> CommonResult<Arc<Self>> {
        let async_runtime = rt.clone();
        let semaphore = Semaphore::new(conf.master.block_replication_concurrency_limit);
        let (send, recv) = tokio::sync::mpsc::channel(Semaphore::MAX_PERMITS);

        let manager = Self {
            fs: fs.clone(),
            worker_manager: worker_manager.clone(),
            replication_semaphore: Arc::new(semaphore),
            staging_queue_sender: Arc::new(send),
            tracker: Arc::new(ReplicationTracker::new(
                conf.master.block_replication_job_timeout_ms(),
            )),
            worker_client_factory: Arc::new(Default::default()),
            replication_enabled: conf.master.block_replication_enabled,
            submit_timeout: Duration::from_millis(
                conf.master.block_replication_submit_timeout_ms(),
            ),
            job_timeout_ms: conf.master.block_replication_job_timeout_ms(),
            reaper_interval: Duration::from_millis(
                conf.master.block_replication_retry_interval_ms().max(100),
            ),
            clock_start: Instant::now(),
            metrics: Master::get_metrics()?,
            runtime: rt.clone(),
            recovery_semaphore: Arc::new(Semaphore::new(8)),
            repairs: Arc::new(FastMutex::new(RepairQueue::default())),
        };
        let manager = Arc::new(manager);
        Self::handle(async_runtime.clone(), manager.clone(), recv);
        Self::start_reaper(async_runtime, manager.clone());

        info!("Master replication manager is initialized");
        Ok(manager)
    }

    fn handle(async_runtime: Arc<AsyncRuntime>, me: Arc<Self>, mut recv: Receiver<BlockId>) {
        async_runtime.spawn(async move {
            while let Some(block_id) = recv.recv().await {
                let permit = match me.replication_semaphore.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(e) => {
                        error!("Block replication loop stopped: semaphore closed: {}", e);
                        break;
                    }
                };
                if let Err(e) = me.replicate_block(block_id, permit).await {
                    if me.tracker.cancel_queued(block_id) {
                        me.metrics.replication_staging_number.dec();
                    }
                    error!("Failed to replicate block: {}. err: {}", block_id, e);
                }
            }
        });
    }

    fn start_reaper(async_runtime: Arc<AsyncRuntime>, me: Arc<Self>) {
        async_runtime.spawn(async move {
            loop {
                sleep(me.reaper_interval).await;
                let now_ms = me.monotonic_millis();
                me.tracker.prune_expired_quarantine(now_ms);
                me.reap_inflight_jobs(now_ms);
                me.reconcile_uncertain_jobs(now_ms);
                me.retry_repairs(now_ms);
                me.prune_parked_repairs(now_ms);
            }
        });
    }

    fn monotonic_millis(&self) -> u64 {
        self.clock_start
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn worker_endpoint(&self, worker_id: WorkerId) -> Option<WorkerEndpoint> {
        let worker_manager = self.worker_manager.read();
        worker_manager
            .get_worker(worker_id)
            .map(WorkerEndpoint::from_worker)
    }

    fn source_endpoint(
        workers: &WorkerManager,
        locations: &[BlockLocation],
    ) -> CommonResult<WorkerEndpoint> {
        let mut fallback = None;
        for worker in locations
            .iter()
            .filter_map(|loc| workers.get_worker(loc.worker_id))
        {
            match ReplicaRole::from(worker.status) {
                ReplicaRole::Counted => return Ok(WorkerEndpoint::from_worker(worker)),
                ReplicaRole::Fallback if fallback.is_none() => fallback = Some(worker),
                _ => {}
            }
        }
        match fallback {
            Some(worker) => Ok(WorkerEndpoint::from_worker(worker)),
            None => err_box!(
                "No usable replication source for locations: {:?}",
                locations
            ),
        }
    }

    /// Classify the block's current state under the usual namespace -> Worker
    /// lock order.
    fn repair_need(&self, block_id: BlockId) -> curvine_error::FsResult<RepairNeed> {
        let fs_dir = self.fs.fs_dir.read();
        let Some(state) = fs_dir.replication_block_state(block_id)? else {
            return Ok(RepairNeed::Satisfied);
        };
        let workers = self.worker_manager.read();
        if state.needs_repair(&workers) {
            Ok(RepairNeed::Actionable(state))
        } else if state.needs_replica(&workers) {
            Ok(RepairNeed::SourceLess)
        } else {
            Ok(RepairNeed::Satisfied)
        }
    }

    /// Load the current block and return it only when an attempt can succeed:
    /// the block is under-replicated and at least one live source survives.
    fn under_replicated_block(
        &self,
        block_id: BlockId,
    ) -> curvine_error::FsResult<Option<ReplicationBlockState>> {
        match self.repair_need(block_id)? {
            RepairNeed::Actionable(state) => Ok(Some(state)),
            RepairNeed::SourceLess | RepairNeed::Satisfied => Ok(None),
        }
    }

    /// Whether an uncertain attempt can be discarded safely: only when the
    /// block is satisfied (deleted or healthy). A source-less block still
    /// needs reconciliation to commit the destination copy that survived a
    /// lost report, so its attempt must be kept.
    fn uncertain_attempt_discardable(&self, block_id: BlockId) -> curvine_error::FsResult<bool> {
        Ok(matches!(self.repair_need(block_id)?, RepairNeed::Satisfied))
    }

    fn assign(&self, exclusive_worker_ids: Vec<WorkerId>) -> CommonResult<WorkerEndpoint> {
        let worker_manager = self.worker_manager.read();
        let mut assignment = worker_manager.choose_workers(1, exclusive_worker_ids)?;
        let Some(worker_id) = assignment.pop().map(|worker| worker.worker_id) else {
            return err_box!("no target worker selected for block replication");
        };
        let Some(worker) = worker_manager.get_worker(worker_id) else {
            return err_box!(
                "selected replication target worker {} no longer exists",
                worker_id
            );
        };
        Ok(WorkerEndpoint::from_worker(worker))
    }

    fn worker_session_matches(&self, worker_id: WorkerId, expected_session: &str) -> bool {
        self.worker_endpoint(worker_id)
            .is_some_and(|worker| worker.session_id == expected_session)
    }

    fn attempt_sessions_match(&self, snapshot: &InflightSnapshot) -> bool {
        self.worker_session_matches(
            snapshot.source_worker_id,
            &snapshot.source_worker_session_id,
        ) && self.worker_session_matches(
            snapshot.target_worker_id,
            &snapshot.target_worker_session_id,
        )
    }

    fn transition_to_uncertain(&self, block_id: BlockId, attempt_id: &str, reason: &str) -> bool {
        if self
            .tracker
            .mark_uncertain(block_id, attempt_id, self.monotonic_millis())
        {
            self.metrics.replication_inflight_number.dec();
            self.metrics.replication_uncertain_number.inc();
            warn!(
                "Replication attempt became uncertain: block={}, attempt={}, reason={}",
                block_id, attempt_id, reason
            );
            true
        } else {
            false
        }
    }

    fn account_removed(&self, state: ReplicationState) {
        match state {
            ReplicationState::Queued => self.metrics.replication_staging_number.dec(),
            ReplicationState::Inflight(_) => self.metrics.replication_inflight_number.dec(),
            ReplicationState::Uncertain(_) => self.metrics.replication_uncertain_number.dec(),
            ReplicationState::Completing(_) | ReplicationState::Quarantined { .. } => {}
        }
    }

    fn cancel_known_inactive_attempt(&self, block_id: BlockId, attempt_id: &str) -> bool {
        if let Some(state) = self.tracker.cancel_known_inactive(block_id, attempt_id) {
            self.account_removed(state);
            true
        } else {
            false
        }
    }

    fn remove_attempt(&self, block_id: BlockId, attempt_id: &str) -> bool {
        if let Some(state) =
            self.tracker
                .remove_matching(block_id, attempt_id, self.monotonic_millis())
        {
            self.account_removed(state);
            true
        } else {
            false
        }
    }

    fn reap_inflight_jobs(&self, now_ms: u64) {
        for snapshot in self.tracker.inflight_snapshots() {
            if now_ms >= snapshot.deadline_ms {
                if self.transition_to_uncertain(
                    snapshot.block_id,
                    &snapshot.attempt_id,
                    "job result deadline exceeded",
                ) {
                    self.metrics.replication_timeout_count.inc();
                }
            } else if !self.attempt_sessions_match(&snapshot) {
                self.transition_to_uncertain(
                    snapshot.block_id,
                    &snapshot.attempt_id,
                    "source or target worker session changed",
                );
            }
        }
    }

    fn retry_repairs(&self, now_ms: u64) {
        for _ in 0..UNCERTAIN_RECONCILIATION_BATCH_SIZE {
            let entry = {
                let mut repairs = self.repairs.lock();
                match repairs.due.peek() {
                    Some(Reverse((due, _, _))) if *due <= now_ms => repairs.due.pop(),
                    _ => None,
                }
            };
            let Some(Reverse((_, block_id, retry))) = entry else {
                break;
            };
            let generation = self.repairs.lock().blocks.get(&block_id).copied();
            // Never hold the demand mutex across filesystem reads or tracker operations.
            match self.repair_need(block_id) {
                Ok(RepairNeed::Actionable(_)) | Err(_) => {
                    self.repairs.lock().unpark(block_id);
                    self.queue_block(block_id);
                }
                Ok(need) => {
                    let mut repairs = self.repairs.lock();
                    repairs.retire_if_unchanged(block_id, generation, now_ms);
                    if repairs.blocks.contains_key(&block_id) {
                        // A new loss notification raced this snapshot; its own
                        // due entry keeps the demand alive.
                    } else if matches!(need, RepairNeed::SourceLess) {
                        // No replica can serve as the source. Retrying is
                        // useless until a block report restores a location,
                        // so park the demand instead of dropping it.
                        repairs.park(block_id);
                    } else {
                        repairs.unpark(block_id);
                    }
                    continue;
                }
            }
            let next = now_ms.saturating_add(uncertain_reconciliation_backoff_ms(
                self.reaper_interval,
                retry,
            ));
            self.repairs
                .lock()
                .due
                .push(Reverse((next, block_id, retry.saturating_add(1))));
        }
    }

    fn reconcile_uncertain_jobs(&self, now_ms: u64) {
        for reconciliation in self
            .tracker
            .take_due_uncertain(now_ms, UNCERTAIN_RECONCILIATION_BATCH_SIZE)
        {
            if !self.tracker.is_current_uncertain(&reconciliation) {
                continue;
            }
            let Ok(permit) = self.recovery_semaphore.clone().try_acquire_owned() else {
                self.reschedule_reconciliation(reconciliation);
                continue;
            };
            let me = self.clone();
            self.runtime.spawn(async move {
                let _permit = permit;
                if let Err(e) = me.reconcile_attempt(&reconciliation).await {
                    warn!(
                        "Replication reconciliation failed for block {}: {}",
                        reconciliation.block_id, e
                    );
                }
                me.reschedule_reconciliation(reconciliation);
            });
        }
    }

    fn reschedule_reconciliation(&self, reconciliation: UncertainReconciliation) {
        let next = self
            .monotonic_millis()
            .saturating_add(uncertain_reconciliation_backoff_ms(
                self.reaper_interval,
                reconciliation.retry_count,
            ));
        self.tracker.reschedule_uncertain(reconciliation, next);
    }

    async fn reconcile_attempt(&self, item: &UncertainReconciliation) -> CommonResult<()> {
        let Some(attempt) = self
            .tracker
            .uncertain_attempt(item.block_id, &item.attempt_id)
        else {
            return Ok(());
        };
        if self.uncertain_attempt_discardable(item.block_id)? {
            if self.remove_attempt(item.block_id, &item.attempt_id) {
                self.release_target(item.block_id, &attempt);
            }
            return Ok(());
        }
        // Missing heartbeats do not prove termination. A *different live session* plus
        // destination-issued tokens does: old tokens cannot survive the target's restart.
        if self
            .worker_endpoint(attempt.target_worker.worker_id)
            .is_some_and(|w| w.session_id != attempt.target_worker_session_id)
        {
            self.cancel_known_inactive_attempt(item.block_id, &item.attempt_id);
            return Ok(());
        }
        let req = ReconcileReplicationRequest {
            block_id: item.block_id,
            attempt_id: item.attempt_id.clone(),
            target_session_id: attempt.target_worker_session_id,
            release: false,
        };
        let response: ReconcileReplicationResponse = timeout(self.submit_timeout, async {
            let client = self
                .worker_client_factory
                .create_raw(&attempt.target_worker.inet_addr())
                .await?;
            let response = client
                .rpc(
                    Builder::new()
                        .code(RpcCode::ReconcileReplication)
                        .request(RequestStatus::Rpc)
                        .proto_header(req)
                        .build(),
                )
                .await?;
            response.check_error_ext::<curvine_error::FsError>()?;
            response.parse_header::<ReconcileReplicationResponse>()
        })
        .await??;
        if let Some(storage_type) = response.storage_type {
            self.finish_replicated_block(ReportBlockReplicationRequest {
                block_id: item.block_id,
                attempt_id: Some(item.attempt_id.clone()),
                storage_type,
                success: true,
                message: None,
            })?;
        } else {
            // The target has dropped/closed the old writer under its gate. Only now can
            // the independently retained repair demand schedule a successor.
            self.cancel_known_inactive_attempt(item.block_id, &item.attempt_id);
        }
        Ok(())
    }

    async fn replicate_block(
        &self,
        block_id: BlockId,
        permit: OwnedSemaphorePermit,
    ) -> CommonResult<()> {
        let Some(block_state) = self.under_replicated_block(block_id)? else {
            if self.tracker.cancel_queued(block_id) {
                self.metrics.replication_staging_number.dec();
            }
            info!(
                "Skip obsolete or already satisfied replication request for block {}",
                block_id
            );
            return Ok(());
        };
        let source = Self::source_endpoint(&self.worker_manager.read(), &block_state.locations)?;
        let target = self.assign(
            block_state
                .locations
                .iter()
                .map(|location| location.worker_id)
                .collect(),
        )?;
        info!(
            "block_id: {}. locations: {:?}, target: {}",
            block_id, block_state.locations, target.address
        );

        let submit_deadline = Instant::now() + self.submit_timeout;
        let source_addr = target_duration(submit_deadline)?;
        let source_worker_addr = source.address.inet_addr();
        let source_worker_client = match timeout(
            source_addr,
            self.worker_client_factory.create_raw(&source_worker_addr),
        )
        .await
        {
            Ok(Ok(client)) => client,
            Ok(Err(e)) => {
                return err_box!(
                    "Errors on connecting to replication source {}, err: {:?}",
                    source_worker_addr,
                    e
                );
            }
            Err(e) => {
                self.metrics.replication_timeout_count.inc();
                return err_box!(
                    "Timed out connecting to replication source {}: {}",
                    source_worker_addr,
                    e
                );
            }
        };

        let attempt_id = Utils::uuid();
        let attempt = ReplicationAttempt::new(
            attempt_id.clone(),
            source.address.worker_id,
            source.session_id,
            target.address.clone(),
            target.session_id.clone(),
        );
        let deadline_ms = self.monotonic_millis().saturating_add(self.job_timeout_ms);
        if !self.tracker.promote(block_id, attempt, deadline_ms, permit) {
            return err_box!("Replication block {} is no longer queued", block_id);
        }
        self.metrics.replication_staging_number.dec();
        self.metrics.replication_inflight_number.inc();

        let remaining = match target_duration(submit_deadline) {
            Ok(remaining) => remaining,
            Err(e) => {
                self.cancel_known_inactive_attempt(block_id, &attempt_id);
                return Err(e);
            }
        };
        let prepared = timeout(remaining, async {
            let client = self
                .worker_client_factory
                .create_raw(&target.address.inet_addr())
                .await?;
            let request = PrepareReplicationRequest {
                block_id,
                attempt_id: attempt_id.clone(),
                target_session_id: target.session_id.clone(),
                lifetime_ms: self
                    .job_timeout_ms
                    .saturating_add(self.submit_timeout.as_millis() as u64)
                    .saturating_mul(2),
            };
            let response = client
                .rpc(
                    Builder::new()
                        .code(RpcCode::PrepareReplication)
                        .request(RequestStatus::Rpc)
                        .proto_header(request)
                        .build(),
                )
                .await?;
            response.check_error_ext::<curvine_error::FsError>()?;
            response.parse_header::<PrepareReplicationResponse>()
        })
        .await;
        let prepared = match prepared {
            Ok(Ok(response)) => response,
            other => {
                if other.is_err() {
                    self.metrics.replication_timeout_count.inc();
                }
                // Prepare may have reserved the target even if its response was lost. Keep
                // cleanup ownership until reconciliation confirms revocation; Uncertain
                // releases the scheduler permit without abandoning that reservation.
                self.transition_to_uncertain(block_id, &attempt_id, "target prepare failed");
                return err_box!("Cannot prepare fenced replication target: {:?}", other);
            }
        };
        crate::fault_point! {
            async,
            name: "master.replication.prepared",
            description: "after receiving a target token but before checking the submit deadline",
            context: {"block_id" => block_id},
        }
        let request = SubmitBlockReplicationRequest {
            block_id,
            target_worker_info: ProtoUtils::worker_address_to_pb(&target.address),
            attempt_id: Some(attempt_id.clone()),
            target_token: Some(prepared.token),
            job_timeout_ms: Some(self.job_timeout_ms),
        };
        let msg = Builder::new_rpc(RpcCode::SubmitFencedReplication)
            .request(RequestStatus::Rpc)
            .proto_header(request)
            .build();

        let remaining = match target_duration(submit_deadline) {
            Ok(duration) => duration,
            Err(e) => {
                // The source was not submitted, but Prepare already reserved the target.
                // Reconciliation must revoke that token before forgetting this attempt.
                self.metrics.replication_timeout_count.inc();
                self.transition_to_uncertain(
                    block_id,
                    &attempt_id,
                    "submit deadline expired after target prepare",
                );
                return Err(e);
            }
        };
        match timeout(remaining, source_worker_client.rpc(msg)).await {
            Ok(Ok(response)) => {
                if let Err(e) = response.check_error_ext::<curvine_error::FsError>() {
                    self.transition_to_uncertain(
                        block_id,
                        &attempt_id,
                        "source returned RPC error",
                    );
                    return Err(e.into());
                }
                let response: SubmitBlockReplicationResponse = match response.parse_header() {
                    Ok(response) => response,
                    Err(e) => {
                        self.transition_to_uncertain(
                            block_id,
                            &attempt_id,
                            "submit response could not be decoded",
                        );
                        return Err(e);
                    }
                };
                let ack =
                    self.tracker
                        .acknowledge(block_id, &attempt_id, response.attempt_id.as_deref());
                if matches!(ack, AckDisposition::Mismatch) {
                    self.transition_to_uncertain(
                        block_id,
                        &attempt_id,
                        "worker acknowledged a different attempt id",
                    );
                    return err_box!(
                        "Replication source {} acknowledged unexpected attempt {:?}",
                        source_worker_addr,
                        response.attempt_id
                    );
                }
                if !response.success {
                    // Revoke the prepared destination token before scheduling another attempt.
                    self.metrics.replication_failure_count.inc();
                    self.transition_to_uncertain(block_id, &attempt_id, "source rejected submit");
                    return err_box!(
                        "Errors on submit replication job to {}. err: {:?}",
                        source_worker_addr,
                        response.message
                    );
                }
                match ack {
                    AckDisposition::Accepted(Some(report)) => {
                        self.finish_replicated_block(report)?;
                    }
                    AckDisposition::Accepted(None) | AckDisposition::Inactive => {}
                    AckDisposition::Mismatch => unreachable!("mismatch handled above"),
                }
            }
            Ok(Err(e)) => {
                self.transition_to_uncertain(
                    block_id,
                    &attempt_id,
                    "submit RPC failed after the attempt was registered",
                );
                return err_box!(
                    "Errors on sending replication job to {}, err: {:?}",
                    source_worker_addr,
                    e
                );
            }
            Err(e) => {
                if self.transition_to_uncertain(block_id, &attempt_id, "submit RPC timed out") {
                    self.metrics.replication_timeout_count.inc();
                }
                return err_box!(
                    "Timed out sending replication job to {}, err: {}",
                    source_worker_addr,
                    e
                );
            }
        }

        crate::fault_point! {
            sync,
            name: "master.replication.submit_acked",
            description: "After the source acknowledges a replication submission",
            context: { "block_id" => block_id },
            return_error: |fault| err_box!("{}", fault.message),
        }
        Ok(())
    }

    pub fn report_under_replicated_blocks(
        &self,
        _worker_id: WorkerId,
        block_ids: Vec<i64>,
    ) -> CommonResult<()> {
        if !self.replication_enabled {
            return Ok(());
        }

        for block_id in block_ids {
            self.repairs
                .lock()
                .record(block_id, self.monotonic_millis());
            self.queue_block(block_id);
        }
        Ok(())
    }

    /// Wake repair demands parked while they had no live source. Block reports
    /// only add locations and never enqueue repairs themselves, so without this
    /// a demand retired at zero sources would never be retried even after a
    /// returning worker makes replication possible again.
    pub fn rearm_restored_repairs(&self, block_ids: &[BlockId]) {
        if !self.replication_enabled {
            return;
        }
        let now_ms = self.monotonic_millis();
        let mut rearmed = Vec::new();
        {
            let mut repairs = self.repairs.lock();
            for &block_id in block_ids {
                if repairs.unpark(block_id) {
                    repairs.record(block_id, now_ms);
                    rearmed.push(block_id);
                } else if repairs.blocks.contains_key(&block_id) {
                    // A reaper pass may have classified this still-active demand
                    // as source-less against an older snapshot. Advance its
                    // generation so `retire_if_unchanged` keeps the demand (and
                    // re-pushes its wakeup) instead of parking a now-repairable
                    // block with no scheduled retry.
                    repairs.record(block_id, now_ms);
                }
            }
        }
        for block_id in rearmed {
            self.queue_block(block_id);
        }
    }

    /// Re-check parked demands in bounded batches: drop ids whose block is
    /// deleted or already healthy, and re-arm ids whose block regained a source
    /// without a block report. Deleting a block does not clear the parked set,
    /// so without this sweep dead ids would stay for the manager's lifetime.
    /// Candidates are taken from the FIFO sweep queue, so every parked id is
    /// visited within ceil(len / batch) sweeps regardless of hash order. At
    /// most one batch of entries is popped per tick, stale entries included,
    /// so a backlog of stale entries cannot pin the repair mutex.
    fn prune_parked_repairs(&self, now_ms: u64) {
        let mut candidates = Vec::new();
        {
            let mut repairs = self.repairs.lock();
            for _ in 0..PARKED_REPAIR_PRUNE_BATCH_SIZE {
                let Some(block_id) = repairs.awaiting_sweep.pop_front() else {
                    break;
                };
                repairs.queued.remove(&block_id);
                // Stale queue entries were parked, unparked and re-parked, or
                // unparked since this entry was appended.
                if repairs.awaiting_source.contains(&block_id) {
                    candidates.push(block_id);
                }
            }
        }
        for block_id in candidates {
            match self.repair_need(block_id) {
                Ok(RepairNeed::Satisfied) => {
                    self.repairs.lock().unpark(block_id);
                }
                Ok(RepairNeed::SourceLess) | Err(_) => {
                    // Still parked: give the id a fresh entry behind unvisited
                    // ids, unless parking raced this sweep and already did.
                    let mut repairs = self.repairs.lock();
                    if repairs.awaiting_source.contains(&block_id)
                        && repairs.queued.insert(block_id)
                    {
                        repairs.awaiting_sweep.push_back(block_id);
                    }
                }
                Ok(RepairNeed::Actionable(_)) => {
                    let mut repairs = self.repairs.lock();
                    repairs.unpark(block_id);
                    repairs.record(block_id, now_ms);
                    drop(repairs);
                    self.queue_block(block_id);
                }
            }
        }
    }

    /// Whether a repair demand is recorded for `block_id`.
    #[cfg(test)]
    pub(crate) fn has_pending_repair(&self, block_id: BlockId) -> bool {
        self.repairs.lock().blocks.contains_key(&block_id)
    }

    /// Whether the demand (`blocks`) and a due wakeup are recorded for `block_id`.
    /// The due check scans the heap linearly; acceptable for the small test fixtures.
    #[cfg(test)]
    pub(crate) fn pending_repair_state(&self, block_id: BlockId) -> (bool, bool) {
        let repairs = self.repairs.lock();
        (
            repairs.blocks.contains_key(&block_id),
            repairs
                .due
                .iter()
                .any(|Reverse((_, id, _))| *id == block_id),
        )
    }

    /// Generation of the recorded demand for `block_id`, if any.
    #[cfg(test)]
    pub(crate) fn repair_generation(&self, block_id: BlockId) -> Option<u64> {
        self.repairs.lock().blocks.get(&block_id).copied()
    }

    /// Run the stale-snapshot retirement a reaper pass would perform.
    #[cfg(test)]
    pub(crate) fn retire_if_unchanged_for_test(
        &self,
        block_id: BlockId,
        generation: Option<u64>,
        now_ms: u64,
    ) {
        self.repairs
            .lock()
            .retire_if_unchanged(block_id, generation, now_ms);
    }

    /// Whether the demand for `block_id` is parked until a report restores a source.
    #[cfg(test)]
    pub(crate) fn is_awaiting_source(&self, block_id: BlockId) -> bool {
        self.repairs.lock().awaiting_source.contains(&block_id)
    }

    /// Number of entries in the FIFO sweep queue, live and stale.
    #[cfg(test)]
    pub(crate) fn parked_queue_len(&self) -> usize {
        self.repairs.lock().awaiting_sweep.len()
    }

    /// Forget a recorded repair demand so a test can observe a re-queue.
    /// The due-heap entry, if any, is a no-op once the block is unknown.
    #[cfg(test)]
    pub(crate) fn clear_pending_repair_for_test(&self, block_id: BlockId) {
        self.repairs.lock().blocks.remove(&block_id);
    }

    fn queue_block(&self, block_id: BlockId) {
        if !self.tracker.queue(block_id, self.monotonic_millis()) {
            return;
        }
        self.metrics.replication_staging_number.inc();
        if let Err(e) = self.staging_queue_sender.try_send(block_id) {
            if self.tracker.cancel_queued(block_id) {
                self.metrics.replication_staging_number.dec();
            }
            error!(
                "Failed to queue replication block {} (repair demand retained): {}",
                block_id, e
            );
        }
    }

    pub fn finish_replicated_block(&self, req: ReportBlockReplicationRequest) -> CommonResult<()> {
        let block_id = req.block_id;
        let report_attempt_id = req.attempt_id.clone();
        let (req, snapshot, previous_state) = match self.tracker.accept_report(req) {
            ReportDisposition::Process(accepted) => {
                let accepted = *accepted;
                (accepted.request, accepted.snapshot, accepted.previous_state)
            }
            ReportDisposition::Deferred => {
                info!(
                    "Deferred an early legacy replication report until submit acknowledgement: block={}",
                    block_id
                );
                return Ok(());
            }
            ReportDisposition::Ignore => {
                warn!(
                    "Ignoring unknown or stale replication report: block={}, attempt={:?}",
                    block_id, report_attempt_id
                );
                return Ok(());
            }
        };

        // accept_report atomically claimed this attempt by moving it to Completing. Account the
        // previous state now so its permit and gauge are released exactly once, even if metadata
        // validation below fails.
        self.account_removed(previous_state);

        let mut metadata_result = Ok(());
        let mut success = req.success;
        if success {
            let location = BlockLocation::new(
                snapshot.attempt.target_worker.worker_id,
                req.storage_type.into(),
            );
            metadata_result = self
                .commit_replication_location(block_id, location, &snapshot.attempt.target_worker_session_id)
                .map(|added| match added {
                    Some(true) => info!("Successfully replicated {}", block_id),
                    Some(false) => info!(
                        "Replication result for block {} no longer needs a metadata update or its target is no longer Live",
                        block_id
                    ),
                    None => {
                        success = false;
                        warn!("Ignoring replication result for block {} because target worker {} session is no longer current", block_id, snapshot.attempt.target_worker.worker_id);
                    }
                });
        }
        if !success {
            error!(
                "Errors on block replication for block_id: {} to worker: {}. error: {:?}",
                block_id, snapshot.attempt.target_worker, req.message
            );
            self.metrics.replication_failure_count.inc();
        }

        let now_ms = self.monotonic_millis();
        if metadata_result.is_err() || !success {
            // Reconciliation rechecks destination evidence before retrying metadata.
            // Never replay a cached success over a later failure without that check.
            if self.tracker.restore_completing_as_uncertain(
                block_id,
                &snapshot.attempt.attempt_id,
                now_ms,
            ) {
                self.metrics.replication_uncertain_number.inc();
            } else {
                warn!(
                    "Replication attempt completion marker disappeared after metadata failure: block={}, attempt={}, previous_state={:?}",
                    block_id, snapshot.attempt.attempt_id, snapshot.kind
                );
            }
        } else if !self
            .tracker
            .finish_completing(block_id, &snapshot.attempt.attempt_id, now_ms)
        {
            warn!(
                "Replication attempt completion marker disappeared: block={}, attempt={}, previous_state={:?}",
                block_id, snapshot.attempt.attempt_id, snapshot.kind
            );
        }
        if metadata_result.is_ok() && success {
            self.release_target(block_id, &snapshot.attempt);
        }
        Ok(metadata_result?)
    }

    /// `None` means the target session is no longer current, so the attempt
    /// still needs reconciliation rather than normal completion.
    fn commit_replication_location(
        &self,
        block_id: BlockId,
        location: BlockLocation,
        target_session: &str,
    ) -> curvine_error::FsResult<Option<bool>> {
        crate::fault_point! {
            sync,
            name: "master.replication.before_metadata_commit",
            description: "Before a successful replication result is inserted into metadata",
            context: { "block_id" => block_id },
            return_error: |fault| Err(curvine_error::FsError::common(fault.message)),
        }
        let mut fs_dir = self.fs.fs_dir.write();
        let workers = self.worker_manager.read();
        if !workers
            .get_worker(location.worker_id)
            .is_some_and(|worker| worker.worker_session_id == target_session)
        {
            return Ok(None);
        }
        fs_dir
            .add_replication_location_if_needed(block_id, location, &workers)
            .map(Some)
    }

    fn release_target(&self, block_id: BlockId, attempt: &ReplicationAttempt) {
        let Ok(permit) = self.recovery_semaphore.clone().try_acquire_owned() else {
            return;
        };
        let me = self.clone();
        let attempt = attempt.clone();
        self.runtime.spawn(async move {
            let _permit = permit;
            let result = timeout(me.submit_timeout, async {
                let client = me
                    .worker_client_factory
                    .create_raw(&attempt.target_worker.inet_addr())
                    .await?;
                let response = client
                    .rpc(
                        Builder::new()
                            .code(RpcCode::ReconcileReplication)
                            .request(RequestStatus::Rpc)
                            .proto_header(ReconcileReplicationRequest {
                                block_id,
                                attempt_id: attempt.attempt_id,
                                target_session_id: attempt.target_worker_session_id,
                                release: true,
                            })
                            .build(),
                    )
                    .await?;
                response.check_error_ext::<curvine_error::FsError>()
            })
            .await;
            if !matches!(result, Ok(Ok(()))) {
                warn!(
                    "Replication target cleanup deferred to lease expiry for block {}",
                    block_id
                );
            }
        });
    }
}

fn uncertain_reconciliation_backoff_ms(interval: Duration, retry_count: u32) -> u64 {
    let interval_ms = interval.as_millis().try_into().unwrap_or(u64::MAX);
    let shift = retry_count.min(UNCERTAIN_RECONCILIATION_MAX_BACKOFF_MULTIPLIER.ilog2());
    interval_ms.saturating_mul(1_u64 << shift)
}

fn target_duration(deadline: Instant) -> CommonResult<Duration> {
    let now = Instant::now();
    if now >= deadline {
        err_box!("replication submit deadline exceeded")
    } else {
        Ok(deadline.duration_since(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replication_source_prefers_live_and_skips_unusable_locations() -> CommonResult<()> {
        use curvine_model::WorkerStatus;

        let mut workers = WorkerManager::new(&ClusterConf::default())?;
        for (id, status) in [
            (1, WorkerStatus::Blacklist),
            (2, WorkerStatus::Lost), // Passive expiry can leave a Lost registration.
            (3, WorkerStatus::Unknown),
            (4, WorkerStatus::Decommission),
            (5, WorkerStatus::Live),
        ] {
            workers.add_test_worker(WorkerInfo {
                address: WorkerAddress {
                    worker_id: id,
                    ..Default::default()
                },
                status,
                worker_session_id: format!("session-{id}"),
                ..Default::default()
            });
        }
        let locations = [6, 1, 2, 3, 4, 5].map(BlockLocation::with_id);
        assert_eq!(workers.counted_replicas(&locations), 1);
        let live = MasterReplicationManager::source_endpoint(&workers, &locations)?;
        assert_eq!(live.address.worker_id, 5);
        assert_eq!(live.session_id, "session-5");

        assert_eq!(workers.counted_replicas(&locations[..5]), 0);
        let fallback = MasterReplicationManager::source_endpoint(&workers, &locations[..5])?;
        assert_eq!(fallback.address.worker_id, 4);
        assert_eq!(fallback.session_id, "session-4");
        assert!(MasterReplicationManager::source_endpoint(&workers, &locations[..4]).is_err());

        // The lost map can retain a decommissioned host after eviction. It
        // must not be used as a fallback regardless of its displayed status.
        workers.remove_expired_worker(4).unwrap();
        assert!(workers.get_known_worker(4).is_some());
        assert!(MasterReplicationManager::source_endpoint(&workers, &locations[..5]).is_err());
        Ok(())
    }

    #[test]
    fn source_less_block_is_not_a_repair_demand() -> CommonResult<()> {
        use curvine_model::WorkerStatus;

        let mut workers = WorkerManager::new(&ClusterConf::default())?;
        workers.add_test_worker(WorkerInfo {
            address: WorkerAddress {
                worker_id: 1,
                ..Default::default()
            },
            status: WorkerStatus::Live,
            worker_session_id: "session-1".to_string(),
            ..Default::default()
        });

        // Under-replicated but at least one source remains: repairable.
        let with_source = ReplicationBlockState {
            replicas: 2,
            locations: vec![BlockLocation::with_id(1)],
        };
        assert!(with_source.needs_replica(&workers));
        assert!(with_source.needs_repair(&workers));

        // Every replica is gone: nothing can serve as the copy source, so the
        // demand must be retired instead of retried forever.
        let source_less = ReplicationBlockState {
            replicas: 2,
            locations: Vec::new(),
        };
        assert!(source_less.needs_replica(&workers));
        assert!(!source_less.needs_repair(&workers));
        Ok(())
    }

    #[test]
    fn repeated_loss_notifications_keep_one_due_entry() {
        let mut repairs = RepairQueue::default();
        for now in 0..100 {
            repairs.record(7, now);
        }
        assert_eq!(repairs.blocks.len(), 1);
        assert_eq!(repairs.due.len(), 1);
        assert_eq!(repairs.due.pop(), Some(Reverse((0, 7, 0))));
        assert_eq!(repairs.blocks.get(&7), Some(&99));
    }

    #[test]
    fn new_loss_notification_survives_retirement_of_an_old_snapshot() {
        let mut repairs = RepairQueue::default();
        repairs.record(7, 0);
        repairs.due.pop();
        let generation = repairs.blocks.get(&7).copied();
        // The filesystem snapshot says healthy, then a new loss is reported.
        repairs.record(7, 1);
        repairs.retire_if_unchanged(7, generation, 2);
        assert!(repairs.blocks.contains_key(&7));
        assert_eq!(repairs.due.pop(), Some(Reverse((2, 7, 0))));
        // With no further notification, a fresh healthy snapshot can retire it.
        let generation = repairs.blocks.get(&7).copied();
        repairs.retire_if_unchanged(7, generation, 3);
        assert!(repairs.blocks.is_empty());
        assert!(repairs.due.is_empty());
    }

    fn repair_test_manager(name: &str) -> (MasterFilesystem, Arc<MasterReplicationManager>) {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "replication-repair-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "replication-repair-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.master.block_replication_enabled = true;
        let fs = crate::master::journal::JournalSystem::fs_only_for_test(&conf).unwrap();
        let rt = Arc::new(AsyncRuntime::single());
        let manager = MasterReplicationManager::new(&fs, &conf, &rt, &fs.worker_manager).unwrap();
        (fs, manager)
    }

    /// File with `replicas = 2` whose single block lives only on `worker_id`.
    fn repair_test_block(fs: &MasterFilesystem, path: &str, worker_id: u32) -> BlockId {
        use curvine_model::{ClientAddress, CreateFileOptsBuilder, OpenFlags, WorkerStatus};

        for id in [100, 200, 300] {
            let mut worker = WorkerInfo::default();
            worker.address.worker_id = id;
            worker.status = WorkerStatus::Live;
            fs.add_test_worker(worker);
        }
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .replicas(2)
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
            .unwrap();
        let block_id = block.block.id;
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(worker_id))
            .unwrap();
        block_id
    }

    /// Loss -> demand retirement -> partial worker return. The returning
    /// worker's block report restores the only location; the repair demand
    /// must be re-armed even though reports never enqueue repairs themselves.
    #[test]
    fn returning_worker_revives_a_parked_repair_demand() {
        use crate::master::replication::master_replication_handler::MasterReplicationHandler;
        use curvine_model::{BlockReportInfo, BlockReportList, BlockReportStatus, StorageType};

        let (fs, manager) = repair_test_manager("parked-repair-revive");
        let block_id = repair_test_block(&fs, "/revive.log", 100);

        manager
            .report_under_replicated_blocks(100, vec![block_id])
            .unwrap();
        assert_eq!(manager.pending_repair_state(block_id), (true, true));
        // The only holder is lost: the recorded demand can no longer be served.
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();
        manager.retry_repairs(u64::MAX);
        assert_eq!(manager.pending_repair_state(block_id), (false, false));
        assert!(manager.is_awaiting_source(block_id));

        fs.block_report(
            BlockReportList {
                cluster_id: "curvine".into(),
                worker_id: 100,
                full_report: false,
                total_len: 0,
                report_id: 1,
                batch_index: None,
                blocks: vec![BlockReportInfo::new(
                    block_id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    4096,
                )],
            },
            Some(MasterReplicationHandler::new(manager.clone())),
        )
        .unwrap();
        assert!(!manager.is_awaiting_source(block_id));
        assert_eq!(manager.pending_repair_state(block_id), (true, true));

        // With a live source back, retries keep the demand.
        manager.retry_repairs(u64::MAX);
        assert_eq!(manager.pending_repair_state(block_id), (true, true));
        assert!(!manager.is_awaiting_source(block_id));
    }

    /// A retry pass retires a demand that has no source left (both the demand
    /// and its due entry go away) but retains an under-replicated block with a
    /// surviving source.
    #[test]
    fn retry_retires_a_source_less_demand_and_keeps_a_repairable_one() {
        let (fs, manager) = repair_test_manager("repair-need-classification");
        let source_less = repair_test_block(&fs, "/source-less.log", 100);
        let with_source = repair_test_block(&fs, "/with-source.log", 200);

        manager
            .report_under_replicated_blocks(100, vec![source_less])
            .unwrap();
        manager
            .report_under_replicated_blocks(200, vec![with_source])
            .unwrap();
        assert_eq!(manager.pending_repair_state(source_less), (true, true));
        assert_eq!(manager.pending_repair_state(with_source), (true, true));

        fs.fs_dir
            .write()
            .block_report(vec![(false, source_less, BlockLocation::with_id(100))])
            .unwrap();
        manager.retry_repairs(u64::MAX);

        assert_eq!(manager.pending_repair_state(source_less), (false, false));
        assert!(manager.is_awaiting_source(source_less));
        assert_eq!(manager.pending_repair_state(with_source), (true, true));
        assert!(!manager.is_awaiting_source(with_source));
    }

    /// Retire-vs-restore interleaving: a reaper pass classified the block as
    /// source-less, then a report restored a location before the pass retired
    /// the demand. Re-arming must advance the still-active demand's generation
    /// so the stale retire keeps it instead of parking a repairable block.
    #[test]
    fn restoration_advances_an_active_demand_so_a_stale_reaper_pass_keeps_it() {
        let (fs, manager) = repair_test_manager("restore-active-demand");
        let block_id = repair_test_block(&fs, "/active-restore.log", 100);
        manager
            .report_under_replicated_blocks(100, vec![block_id])
            .unwrap();
        let generation = manager.repair_generation(block_id);

        // The only source disappears after the reaper's snapshot ...
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();
        // ... and returns before the stale pass retires the demand.
        fs.fs_dir
            .write()
            .add_block_location(block_id, BlockLocation::with_id(100))
            .unwrap();
        manager.rearm_restored_repairs(&[block_id]);
        manager.retire_if_unchanged_for_test(block_id, generation, u64::MAX);

        assert_eq!(manager.pending_repair_state(block_id), (true, true));
        assert!(!manager.is_awaiting_source(block_id));
    }

    /// Parked ids of deleted blocks are dropped by the reaper's bounded sweep.
    #[test]
    fn deleting_a_dead_block_drops_its_parked_demand() {
        let (fs, manager) = repair_test_manager("parked-prune-delete");
        let path = "/parked-delete.log";
        let block_id = repair_test_block(&fs, path, 100);
        manager
            .report_under_replicated_blocks(100, vec![block_id])
            .unwrap();
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();
        manager.retry_repairs(u64::MAX);
        assert!(manager.is_awaiting_source(block_id));

        fs.delete(path, false).unwrap();
        manager.prune_parked_repairs(u64::MAX);

        assert!(!manager.is_awaiting_source(block_id));
        assert_eq!(manager.pending_repair_state(block_id), (false, false));
    }

    /// The bounded sweep must make progress through every parked id: with 200
    /// parked demands and the last 72 files deleted, two sweeps (128 each)
    /// visit all 200 in FIFO order, so every deleted id is dropped even though
    /// the first batch cannot reach it.
    #[test]
    fn bounded_sweeps_visit_every_parked_id_beyond_the_first_batch() {
        let (fs, manager) = repair_test_manager("parked-prune-rotation");
        let total = 200usize;
        let deleted = 72usize;
        let kept = total - deleted;
        let mut ids = Vec::new();
        for i in 0..total {
            ids.push(repair_test_block(&fs, &format!("/bulk-{i}.log"), 100));
        }
        manager
            .report_under_replicated_blocks(100, ids.clone())
            .unwrap();
        let removals: Vec<(bool, i64, BlockLocation)> = ids
            .iter()
            .map(|id| (false, *id, BlockLocation::with_id(100)))
            .collect();
        fs.fs_dir.write().block_report(removals).unwrap();
        // retry_repairs parks at most one batch of due entries per call.
        for _ in 0..(total / PARKED_REPAIR_PRUNE_BATCH_SIZE + 1) {
            manager.retry_repairs(u64::MAX);
        }
        for id in &ids[..kept] {
            assert!(manager.is_awaiting_source(*id));
        }

        for i in kept..total {
            fs.delete(format!("/bulk-{i}.log"), false).unwrap();
        }
        for _ in 0..2 {
            manager.prune_parked_repairs(u64::MAX);
        }

        for id in &ids[..kept] {
            assert!(manager.is_awaiting_source(*id));
        }
        for id in &ids[kept..] {
            assert!(!manager.is_awaiting_source(*id));
            assert_eq!(manager.pending_repair_state(*id), (false, false));
        }
    }

    /// Parking again while an unswept entry from the previous park is still in
    /// the FIFO must reuse that entry: a park -> unpark -> park cycle must not
    /// append a duplicate that consumes extra metadata reads every sweep.
    #[test]
    fn reparking_before_a_sweep_reuses_the_pending_sweep_entry() {
        let (fs, manager) = repair_test_manager("parked-repark-dedup");
        let block_id = repair_test_block(&fs, "/repark.log", 100);
        manager
            .report_under_replicated_blocks(100, vec![block_id])
            .unwrap();
        let removals = vec![(false, block_id, BlockLocation::with_id(100))];
        for _ in 0..5 {
            fs.fs_dir.write().block_report(removals.clone()).unwrap();
            manager.retry_repairs(u64::MAX);
            assert!(manager.is_awaiting_source(block_id));
            // Stands in for a report restoring the block: unpark, but leave
            // the sweep entry behind.
            manager.rearm_restored_repairs(&[block_id]);
            assert!(!manager.is_awaiting_source(block_id));
        }
        fs.fs_dir.write().block_report(removals).unwrap();
        manager.retry_repairs(u64::MAX);
        assert!(manager.is_awaiting_source(block_id));
        assert_eq!(manager.parked_queue_len(), 1);

        manager.prune_parked_repairs(u64::MAX);
        assert!(manager.is_awaiting_source(block_id));
        assert_eq!(manager.parked_queue_len(), 1);
    }

    /// The sweep's bound must cover popped entries, not only accepted
    /// candidates: a backlog of stale entries (parked then re-armed, so
    /// membership fails) must not be drained in a single tick while holding
    /// the repair mutex.
    #[test]
    fn a_sweep_pops_at_most_one_batch_of_entries_even_when_all_are_stale() {
        let (fs, manager) = repair_test_manager("parked-stale-bound");
        let total = 200usize;
        let mut ids = Vec::new();
        for i in 0..total {
            ids.push(repair_test_block(&fs, &format!("/stale-{i}.log"), 100));
        }
        manager
            .report_under_replicated_blocks(100, ids.clone())
            .unwrap();
        let removals: Vec<(bool, i64, BlockLocation)> = ids
            .iter()
            .map(|id| (false, *id, BlockLocation::with_id(100)))
            .collect();
        fs.fs_dir.write().block_report(removals).unwrap();
        for _ in 0..(total / PARKED_REPAIR_PRUNE_BATCH_SIZE + 1) {
            manager.retry_repairs(u64::MAX);
        }
        for id in &ids {
            assert!(manager.is_awaiting_source(*id));
        }
        // Re-arm every id without consuming its sweep entry, so the whole
        // queue goes stale.
        for id in &ids {
            manager.rearm_restored_repairs(std::slice::from_ref(id));
        }
        assert_eq!(manager.parked_queue_len(), total);

        manager.prune_parked_repairs(u64::MAX);
        assert_eq!(
            manager.parked_queue_len(),
            total - PARKED_REPAIR_PRUNE_BATCH_SIZE
        );
    }

    /// A copy whose report was lost leaves an uncertain attempt; losing the
    /// last recorded source afterwards must not discard it. Reconciliation is
    /// the only path that can commit the surviving destination copy, so the
    /// attempt must stay until the block is satisfied (deleted or healthy).
    #[test]
    fn lost_report_and_last_source_loss_keep_the_uncertain_attempt() {
        let (fs, manager) = repair_test_manager("uncertain-source-loss");
        let block_id = repair_test_block(&fs, "/lost-result.log", 100);

        // The copy to worker 200 succeeded but its report was lost.
        let attempt = ReplicationAttempt::new(
            "attempt-1".to_string(),
            100,
            "session-100".to_string(),
            WorkerAddress {
                worker_id: 200,
                ..Default::default()
            },
            "session-200".to_string(),
        );
        assert!(manager.tracker.queue(block_id, 0));
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        assert!(manager.tracker.promote(block_id, attempt, u64::MAX, permit));
        assert!(manager.tracker.mark_uncertain(block_id, "attempt-1", 10));

        // The last recorded source is lost as well: only the destination copy
        // behind the uncertain attempt can still serve the block.
        fs.fs_dir
            .write()
            .block_report(vec![(false, block_id, BlockLocation::with_id(100))])
            .unwrap();

        // The source gate for new copies still holds...
        assert!(manager.under_replicated_block(block_id).unwrap().is_none());
        // ...but the uncertain attempt must survive the discard check.
        assert!(!manager.uncertain_attempt_discardable(block_id).unwrap());
        assert!(manager
            .tracker
            .uncertain_attempt(block_id, "attempt-1")
            .is_some());

        // Once the block is satisfied, discarding the attempt is safe.
        fs.delete("/lost-result.log", false).unwrap();
        assert!(manager.uncertain_attempt_discardable(block_id).unwrap());
    }
}
