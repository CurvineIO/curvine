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
use crate::master::fs::{BlockInodeState, MasterFilesystem, ReplicaRole, WorkerManager};
use crate::master::meta::ReplicationBlockState;
use crate::master::{Master, MasterMetrics, SyncWorkerManager};
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, CommonError, CommonResult};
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
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep, timeout, Instant};

pub type BlockId = i64;
type WorkerId = u32;

const UNCERTAIN_RECONCILIATION_BATCH_SIZE: usize = 128;
const UNCERTAIN_RECONCILIATION_MAX_BACKOFF_MULTIPLIER: u32 = 64;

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
    /// Test-only: parks a replication commit just before it takes `fs_dir`.
    #[cfg(test)]
    commit_gate: Arc<FastMutex<Option<std::sync::mpsc::Receiver<()>>>>,
}

/// What a replication commit did under `fs_dir`.
#[derive(Debug, PartialEq, Eq)]
enum CommitOutcome {
    Added,
    /// Already a location, block gone, or replicas already met.
    NotNeeded,
    /// The target holds the block `Quarantined`: an unreadable copy is never
    /// published. Checked first, so it is also returned when the block is gone
    /// or already fully replicated; reconcile resolves the parked attempt either way.
    Quarantined,
}

/// Repair demand outlives an individual attempt. One due entry per block, independent of
/// heartbeat events. Both retry queues are bounded per tick and back off independently.
#[derive(Default)]
struct RepairQueue {
    blocks: HashMap<BlockId, u64>,
    due: BinaryHeap<Reverse<(u64, BlockId, u32)>>,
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
}

#[derive(Clone)]
struct WorkerEndpoint {
    address: WorkerAddress,
    session_id: String,
}

struct QuarantineEpochWatchGuard {
    worker_manager: SyncWorkerManager,
    worker_id: WorkerId,
    block_id: BlockId,
}

impl Drop for QuarantineEpochWatchGuard {
    fn drop(&mut self) {
        self.worker_manager
            .write()
            .unwatch_quarantine_epoch(self.worker_id, self.block_id);
    }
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
            #[cfg(test)]
            commit_gate: Arc::new(FastMutex::new(None)),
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

    /// Load the current block and check its Live count under the usual
    /// namespace -> Worker lock order. A deleted or healthy block needs no repair.
    fn under_replicated_block(
        &self,
        block_id: BlockId,
    ) -> curvine_error::FsResult<Option<ReplicationBlockState>> {
        let fs_dir = self.fs.fs_dir.read();
        let state = fs_dir.replication_block_state(block_id)?;
        Ok(state.filter(|state| state.needs_replica(&self.worker_manager.read())))
    }

    /// Current locations plus workers holding a quarantined replica (they refuse the open).
    pub(crate) fn excluded_targets(
        &self,
        block_id: BlockId,
        locations: &[BlockLocation],
    ) -> Vec<WorkerId> {
        let mut excluded: Vec<WorkerId> = locations.iter().map(|l| l.worker_id).collect();
        excluded.extend(self.worker_manager.read().quarantined_workers(block_id));
        excluded.sort_unstable();
        excluded.dedup();
        excluded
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
            if matches!(self.under_replicated_block(block_id), Ok(None)) {
                self.repairs
                    .lock()
                    .retire_if_unchanged(block_id, generation, now_ms);
                continue;
            }
            self.queue_block(block_id);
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
        if self.under_replicated_block(item.block_id)?.is_none() {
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
        // Captured before asking: a marker set or removed while the answer is
        // in flight makes the pair epoch newer than the answer and must survive it.
        let _watch_guard = QuarantineEpochWatchGuard {
            worker_manager: self.worker_manager.clone(),
            worker_id: attempt.target_worker.worker_id,
            block_id: item.block_id,
        };
        let quarantine_epoch = {
            let mut wm = self.worker_manager.write();
            wm.watch_quarantine_epoch(attempt.target_worker.worker_id, item.block_id)
        };
        let req = ReconcileReplicationRequest {
            block_id: item.block_id,
            attempt_id: item.attempt_id.clone(),
            target_session_id: attempt.target_worker_session_id.clone(),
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
            self.confirm_final_replica(
                item.block_id,
                &item.attempt_id,
                attempt.target_worker.worker_id,
                &attempt.target_worker_session_id,
                quarantine_epoch,
                storage_type,
            )?;
        } else {
            // The target has dropped/closed the old writer under its gate. Only now can
            // the independently retained repair demand schedule a successor.
            self.cancel_known_inactive_attempt(item.block_id, &item.attempt_id);
        }
        Ok(())
    }

    /// Handle a Prepare refusal for the matching worker session.
    /// Check the inode and apply marker/location changes under `fs_dir -> worker_manager`.
    pub(crate) fn on_prepare_refused(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        target_worker_id: WorkerId,
        target_session_id: &str,
    ) -> CommonResult<()> {
        // Reject stale sessions before invalidating current full-report state.
        if !self
            .worker_manager
            .read()
            .get_worker(target_worker_id)
            .is_some_and(|worker| worker.worker_session_id == target_session_id)
        {
            warn!(
                "prepare refusal for block {} by worker {} ignored: target session changed",
                block_id, target_worker_id
            );
            self.cancel_known_inactive_attempt(block_id, attempt_id);
            return Ok(());
        }

        // Do this before fs_dir/worker_manager locks. reconcile_full_block_report
        // holds full_block_reconciles first and may acquire those locks afterward.
        self.fs.invalidate_full_block_state(target_worker_id);

        let (live, removed_location) = {
            let mut fs_dir = self.fs.fs_dir.write();
            let mut wm = self.worker_manager.write();
            if !wm
                .get_worker(target_worker_id)
                .is_some_and(|worker| worker.worker_session_id == target_session_id)
            {
                drop(wm);
                drop(fs_dir);
                warn!(
                    "prepare refusal for block {} by worker {} ignored: target session changed",
                    block_id, target_worker_id
                );
                self.cancel_known_inactive_attempt(block_id, attempt_id);
                return Ok(());
            }

            // The worker may re-register while invalidation waits for the reconcile lock.
            let live = match fs_dir.block_inode_state(block_id) {
                Ok(BlockInodeState::File) => Some(true),
                Ok(_) => Some(false),
                Err(e) => {
                    warn!(
                        "prepare refusal for block {} by worker {}: inode lookup failed, not marking: {}",
                        block_id, target_worker_id, e
                    );
                    None
                }
            };
            let mut removed_location = false;
            match live {
                Some(true) => {
                    wm.quarantine_block(target_worker_id, block_id);
                    if fs_dir
                        .get_block_locations(block_id)?
                        .iter()
                        .any(|l| l.worker_id == target_worker_id)
                    {
                        fs_dir.block_report(vec![(
                            false,
                            block_id,
                            BlockLocation::with_id(target_worker_id),
                        )])?;
                        removed_location = true;
                    }
                }
                Some(false) => {
                    // File gone: keep the delete for the pinned extent.
                    wm.release_quarantine(target_worker_id, block_id);
                    wm.remove_block(target_worker_id, block_id);
                }
                None => {}
            }
            (live, removed_location)
        };
        self.cancel_known_inactive_attempt(block_id, attempt_id);
        if live == Some(true) {
            if removed_location {
                let repair_blocks = self
                    .fs
                    .recover_removed_locations(target_worker_id, &[block_id]);
                if !repair_blocks.is_empty() {
                    self.report_under_replicated_blocks(target_worker_id, vec![block_id])?;
                }
            } else {
                self.report_under_replicated_blocks(target_worker_id, vec![block_id])?;
            }
        }
        // An inode-lookup failure (live == None) leaves the retained repair
        // demand to retry with backoff instead of creating an immediate loop.
        Ok(())
    }

    /// The worker's current registration session, as `confirm_final_replica`
    /// receives it from the attempt.
    #[cfg(test)]
    pub(crate) fn worker_session_for_test(&self, worker_id: WorkerId) -> String {
        self.worker_endpoint(worker_id)
            .expect("worker registered")
            .session_id
    }

    /// Whether a target can be assigned with these workers excluded.
    #[cfg(test)]
    pub(crate) fn can_assign_for_test(&self, exclusive_worker_ids: Vec<WorkerId>) -> bool {
        self.assign(exclusive_worker_ids).is_ok()
    }

    /// Whether `block_id` is queued for a (re)pick.
    #[cfg(test)]
    pub(crate) fn is_queued_for_test(&self, block_id: BlockId) -> bool {
        self.tracker.is_queued(block_id)
    }

    /// Confirm a live finalized replica unless its session or quarantine epoch changed.
    /// Marker/session changes keep the attempt Uncertain; release is attempted before commit.
    pub(crate) fn confirm_final_replica(
        &self,
        block_id: BlockId,
        attempt_id: &str,
        target_worker_id: WorkerId,
        target_session_id: &str,
        quarantine_epoch: u64,
        storage_type: i32,
    ) -> CommonResult<()> {
        {
            let mut wm = self.worker_manager.write();
            let same_session = wm
                .get_worker(target_worker_id)
                .is_some_and(|w| w.worker_session_id == target_session_id);
            let current_epoch = wm.quarantine_epoch(target_worker_id, block_id);
            if !same_session || current_epoch != quarantine_epoch {
                warn!(
                    "block {} on worker {}: quarantine evidence or session changed while the reconcile was in flight; keeping the attempt uncertain",
                    block_id, target_worker_id
                );
                return Ok(());
            }
            wm.release_quarantine(target_worker_id, block_id);
        }
        self.finish_replicated_block(ReportBlockReplicationRequest {
            block_id,
            attempt_id: Some(attempt_id.to_string()),
            storage_type,
            success: true,
            message: None,
        })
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
        if block_state.locations.is_empty() {
            return err_box!("missing source location for block {}", block_id);
        }

        let source = Self::source_endpoint(&self.worker_manager.read(), &block_state.locations)?;
        let target = match self.assign(self.excluded_targets(block_id, &block_state.locations)) {
            Ok(target) => target,
            Err(e) => {
                // Attribution for operators; repeats on every retry pass, so info.
                let quarantined = self.worker_manager.read().quarantined_workers(block_id);
                if !quarantined.is_empty() {
                    info!(
                        "no replication target for block {}: workers {:?} hold it quarantined",
                        block_id, quarantined
                    );
                }
                return Err(e);
            }
        };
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
            Ok(Err(e)) if is_quarantined_refusal(&e) => {
                warn!(
                    "replication target {} holds block {} quarantined, picking another: {}",
                    target.address.worker_id, block_id, e
                );
                if let Err(e) = self.on_prepare_refused(
                    block_id,
                    &attempt_id,
                    target.address.worker_id,
                    &target.session_id,
                ) {
                    warn!(
                        "prepare refusal bookkeeping for block {} failed: {}",
                        block_id, e
                    );
                }
                // Ok, not Err: the caller would cancel the fresh queue entry.
                return Ok(());
            }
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

    /// Whether a repair demand is recorded for `block_id`.
    #[cfg(test)]
    pub(crate) fn has_pending_repair(&self, block_id: BlockId) -> bool {
        self.repairs.lock().blocks.contains_key(&block_id)
    }

    /// Put an acknowledged attempt for `block_id` in flight to `target_worker_id`.
    #[cfg(test)]
    pub(crate) fn seed_inflight_attempt_for_test(
        &self,
        block_id: BlockId,
        source_worker_id: WorkerId,
        target_worker_id: WorkerId,
    ) -> String {
        let source = self
            .worker_endpoint(source_worker_id)
            .expect("source worker");
        let target = self
            .worker_endpoint(target_worker_id)
            .expect("target worker");
        let attempt_id = Utils::uuid();
        let attempt = ReplicationAttempt::new(
            attempt_id.clone(),
            source.address.worker_id,
            source.session_id,
            target.address,
            target.session_id,
        );
        // Own permit, so a test can run the manager with zero concurrency
        // (nothing dequeues) and still seed an attempt.
        let permit = Arc::new(Semaphore::new(1))
            .try_acquire_owned()
            .expect("permit");
        let now = self.monotonic_millis();
        assert!(self.tracker.queue(block_id, now));
        assert!(self
            .tracker
            .promote(block_id, attempt, now.saturating_add(60_000), permit));
        assert!(matches!(
            self.tracker
                .acknowledge(block_id, &attempt_id, Some(&attempt_id)),
            AckDisposition::Accepted(_)
        ));
        attempt_id
    }

    /// Whether `attempt_id` is parked as Uncertain.
    #[cfg(test)]
    pub(crate) fn is_uncertain_attempt_for_test(
        &self,
        block_id: BlockId,
        attempt_id: &str,
    ) -> bool {
        self.tracker.is_uncertain_attempt(block_id, attempt_id)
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
        // A quarantined target is a benign race, warned above; not a failure.
        let mut quarantined = false;
        if success {
            let location = BlockLocation::new(
                snapshot.attempt.target_worker.worker_id,
                req.storage_type.into(),
            );
            match self.commit_replication_location(
                block_id,
                location,
                &snapshot.attempt.target_worker_session_id,
            ) {
                Ok(Some(CommitOutcome::Added)) => info!("Successfully replicated {}", block_id),
                Ok(Some(CommitOutcome::NotNeeded)) => info!(
                    "Replication result for block {} no longer needs a metadata update or its target is no longer Live",
                    block_id
                ),
                // Quarantined after Complete: unreadable, so park as on a
                // session change instead of finishing as a success.
                Ok(Some(CommitOutcome::Quarantined)) => {
                    success = false;
                    quarantined = true;
                    warn!(
                        "Ignoring successful replication result for block {} because target worker {} holds it quarantined",
                        block_id, snapshot.attempt.target_worker.worker_id
                    );
                }
                Ok(None) => {
                    success = false;
                    warn!(
                        "Ignoring replication result for block {} because target worker {} session is no longer current",
                        block_id, snapshot.attempt.target_worker.worker_id
                    );
                }
                Err(e) => metadata_result = Err(e),
            }
        }
        if !success && !quarantined {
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

    /// The marker is read under `fs_dir` (order `fs_dir` -> `worker_manager`,
    /// as the client commit paths take their locks), so a `Quarantined` report cannot land
    /// between the check and the publish: it either set the marker before
    /// this lock, or it finds the location afterwards and removes it.
    /// `None` means the target session is no longer current, so the attempt
    /// still needs reconciliation rather than normal completion.
    fn commit_replication_location(
        &self,
        block_id: BlockId,
        location: BlockLocation,
        target_session: &str,
    ) -> curvine_error::FsResult<Option<CommitOutcome>> {
        crate::fault_point! {
            sync,
            name: "master.replication.before_metadata_commit",
            description: "Before a successful replication result is inserted into metadata",
            context: { "block_id" => block_id },
            return_error: |fault| Err(curvine_error::FsError::common(fault.message)),
        }
        #[cfg(test)]
        {
            let gate = self.commit_gate.lock().take();
            if let Some(gate) = gate {
                let _ = gate.recv_timeout(Duration::from_secs(5));
            }
        }
        let mut fs_dir = self.fs.fs_dir.write();
        let workers = self.worker_manager.read();
        if !workers
            .get_worker(location.worker_id)
            .is_some_and(|worker| worker.worker_session_id == target_session)
        {
            return Ok(None);
        }
        if workers
            .quarantined_workers(block_id)
            .contains(&location.worker_id)
        {
            return Ok(Some(CommitOutcome::Quarantined));
        }
        Ok(Some(
            if fs_dir.add_replication_location_if_needed(block_id, location, &workers)? {
                CommitOutcome::Added
            } else {
                CommitOutcome::NotNeeded
            },
        ))
    }

    /// Test-only: the next commit parks before `fs_dir` until the sender fires.
    #[cfg(test)]
    pub(crate) fn park_next_commit_for_test(&self, gate: std::sync::mpsc::Receiver<()>) {
        *self.commit_gate.lock() = Some(gate);
    }

    /// Test-only: true while a gate is armed and no commit has taken it yet.
    #[cfg(test)]
    pub(crate) fn is_commit_gate_armed_for_test(&self) -> bool {
        self.commit_gate.lock().is_some()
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

/// The worker's prepare refusal for a quarantined block (`REPLICATION_TARGET_QUARANTINED`).
fn is_quarantined_refusal(e: &CommonError) -> bool {
    e.to_string()
        .contains(curvine_model::REPLICATION_TARGET_QUARANTINED)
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

    /// The worker's refusal is recognised by its shared marker, wrapped or not.
    #[test]
    fn quarantined_refusal_is_recognised_by_shared_marker() {
        let refusal: CommonResult<()> = curvine_core_error::err_box!(
            "{}: block 7 is quarantined on this worker",
            curvine_model::REPLICATION_TARGET_QUARANTINED
        );
        assert!(is_quarantined_refusal(&refusal.unwrap_err()));
        let other: CommonResult<()> = curvine_core_error::err_box!("block 7 is fenced");
        assert!(!is_quarantined_refusal(&other.unwrap_err()));

        // As received by `replicate_block`: the worker's FsError, encoded on
        // the wire, decoded by `check_error_ext`, then converted by `?`.
        use curvine_core_error::ErrorExt;
        let worker_err: curvine_error::FsError = curvine_error::FsError::common(format!(
            "{}: block 7 is quarantined on this worker",
            curvine_model::REPLICATION_TARGET_QUARANTINED
        ));
        let decoded = curvine_error::FsError::decode(worker_err.encode());
        let as_common: CommonError = decoded.into();
        assert!(is_quarantined_refusal(&as_common));
    }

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
}
