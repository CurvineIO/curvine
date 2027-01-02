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

use super::SchedulingPriority;
use crate::common::UfsFactory;
use crate::concurrency::{BlockReason, ConcurrencyController, Dispatch, TaskPrice};
use crate::transfer::store::{failed_task_can_retry, RETRY_REQUEUE_SCAN_PAGE};
use crate::transfer::{
    is_store_unavailable_error, transfer_failure_message, PlanningProgress, PlanningProgressSink,
    StaleTaskDeferral, TaskDispatchContext, TaskPayloadBuilder, TransferPlanBatch,
    TransferPlannedTasks, TransferPlanner, TransferRequeueUpdate, TransferStore,
    TransferTaskOutcome, TransferTaskStateUpdate,
};
use crate::JobWorkerClient;
use curvine_config::TransferConf;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_model::{
    TaskAttemptStart, TransferJobRecord, TransferKind, TransferLease, TransferPlanningProgress,
    TransferProgress, TransferState, TransferStateUpdate, TransferTaskRecord, TransferTaskReport,
    TransferTaskState, WorkerInfo,
};
use curvine_proto::SubmitTaskRequest;
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::RpcRuntime;
use futures::future;
use futures::stream::{self, Stream, StreamExt};
use log::{debug, error, info, warn};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

const PLANNING_REQUEUE_DELAY_MS: i64 = 1_000;

fn probe_now(base_now: i64, started: std::time::Instant) -> i64 {
    base_now.saturating_add(i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX))
}
/// Planned-task rows written per metadata-store transaction. A million-file
/// plan is thousands of short transactions instead of one huge one.
const PLAN_PERSIST_BATCH: usize = 5_000;
/// Task rows read per page when a whole-job scan (finalize, cancel) cannot
/// avoid walking every task. Bounds the scan memory for large jobs.
/// Test-only: generate jobs larger than one store page. The store owns the
/// real page size (`STORE_SCAN_PAGE`).
#[cfg(test)]
const TASK_SCAN_PAGE: usize = 5_000;
/// Pending-task batches one dispatch pass may claim. A million-task job then
/// yields to the other work instead of holding the store and its workers for
/// the whole run; the next tick continues where this pass stopped.
const MAX_DISPATCH_BATCHES_PER_PASS: usize = 8;

fn terminal_state_for_outcome(outcome: &TransferTaskOutcome) -> TransferState {
    if outcome.failed == 0 {
        TransferState::Completed
    } else if outcome.completed > 0 {
        TransferState::PartialSuccess
    } else {
        TransferState::Failed
    }
}

/// Delay between two ticks of a scheduler worker loop.
const SCHEDULER_TICK_INTERVAL: Duration = Duration::from_millis(200);
/// Jobs examined per state when looking for another transfer service.
const FOREIGN_LEASE_SCAN_LIMIT: usize = 1_000;
/// A job that was held back by the budget counts as waiting for it this long
/// after its last dispatch pass.
const BUDGET_WAIT_TTL: Duration = Duration::from_secs(30);
/// Spacing of the warning that no worker can take controlled tasks.
const NO_WORKER_WARN_INTERVAL: Duration = Duration::from_secs(30);

/// What one dispatch pass over one job may take from the cluster-wide budget.
#[derive(Default)]
struct DispatchPass {
    /// This job's share of the headroom, fixed when the pass places its
    /// first controlled task.
    share: Option<i64>,
    spent: i64,
}

impl DispatchPass {
    /// Whether `price` would take the job past its share. The first task of a
    /// pass is never refused here, so a job always progresses when the budget
    /// itself has room.
    fn exhausted(
        &mut self,
        controller: &ConcurrencyController,
        price: TaskPrice,
        now: Instant,
        sharers: impl FnOnce() -> usize,
    ) -> bool {
        let share = *self
            .share
            .get_or_insert_with(|| controller.headroom_bytes(now) / sharers().max(1) as i64);
        self.spent > 0 && self.spent.saturating_add(price.bytes) > share
    }
}

/// Jobs that had controlled tasks left over when the budget, or their share
/// of it, ran out. They are the ones the headroom is divided between: a job
/// whose tasks are all dispatched takes none of it, so it must not shrink the
/// share of a job that is still waiting.
#[derive(Default)]
struct BudgetWaiters {
    since: HashMap<String, Instant>,
    no_worker_warned: Option<Instant>,
}

impl BudgetWaiters {
    /// How many jobs share the headroom, `job_id` among them.
    fn sharers(&mut self, job_id: &str, now: Instant) -> usize {
        self.since
            .retain(|_, seen| now.saturating_duration_since(*seen) <= BUDGET_WAIT_TTL);
        self.since.len() + usize::from(!self.since.contains_key(job_id))
    }
}

/// Job leases held by other transfer services, as of the previous check.
#[derive(Default)]
struct ForeignLeaseWatch {
    checked: Option<Instant>,
    /// job id -> (owner, lease expiry)
    seen: HashMap<String, (String, i64)>,
    reported: bool,
}

use crate::transfer::{ClusterMetadataCache, TransferMetrics};

const TRANSFER_CLEANUP_INTERVAL_MS: u64 = 60_000;

/// Upper bound on purge rounds per scheduler tick. Each round removes up to
/// `cleanup_batch_size()` jobs, so one tick drains at most
/// `MAX_CLEANUP_ROUNDS * cleanup_batch_size()` terminal jobs and leaves the rest
/// to the next tick. Without the loop a backlog only shrank by one batch every
/// tick, which is a memory leak in slow motion for the embedded store sharing
/// the master heap.
const MAX_CLEANUP_ROUNDS: usize = 16;

pub struct TransferScheduler<S> {
    store: Arc<S>,
    planner: TransferPlanner,
    cache: ClusterMetadataCache,
    factory: Arc<UfsFactory>,
    owner: String,
    report_endpoints: Vec<String>,
    conf: TransferConf,
    worker_cursor: Arc<AtomicUsize>,
    admission_turn: Arc<AtomicBool>,
    drain_batch_load: bool,
    last_cleanup_ms: Arc<AtomicU64>,
    failed_scan_watermarks: Arc<Mutex<HashMap<(String, u64), i64>>>,
    /// Cluster-wide in-flight budget; `None` when workers admit on their own.
    concurrency: Option<Arc<ConcurrencyController>>,
    foreign_leases: Arc<Mutex<ForeignLeaseWatch>>,
    budget_waiters: Arc<Mutex<BudgetWaiters>>,
    /// Resume cursor of the bulk failed-retry scan, per `(job_id, run_id)`.
    /// The scan examines one bounded chunk of the failed set per call; the
    /// cursor is what makes the next tick continue instead of walking the set
    /// from the start inside one 30s worker call.
    failed_requeue_cursors: Arc<Mutex<HashMap<(String, u64), String>>>,
}

impl<S> Clone for TransferScheduler<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            planner: self.planner.clone(),
            cache: self.cache.clone(),
            factory: self.factory.clone(),
            owner: self.owner.clone(),
            report_endpoints: self.report_endpoints.clone(),
            conf: self.conf.clone(),
            worker_cursor: self.worker_cursor.clone(),
            admission_turn: self.admission_turn.clone(),
            drain_batch_load: self.drain_batch_load,
            last_cleanup_ms: self.last_cleanup_ms.clone(),
            failed_scan_watermarks: self.failed_scan_watermarks.clone(),
            concurrency: self.concurrency.clone(),
            foreign_leases: self.foreign_leases.clone(),
            budget_waiters: self.budget_waiters.clone(),
            failed_requeue_cursors: self.failed_requeue_cursors.clone(),
        }
    }
}

/// Completion signal shared by the worker loops of one scheduler generation.
///
/// Each loop reports its exit; the last one flips the flag so a host can wait
/// for the whole generation to drain instead of racing with it.
struct WorkerCompletion {
    remaining: AtomicUsize,
    stopped: watch::Sender<bool>,
}

impl WorkerCompletion {
    fn new(workers: usize) -> Arc<Self> {
        let (stopped, _rx) = watch::channel(false);
        Arc::new(Self {
            remaining: AtomicUsize::new(workers),
            stopped,
        })
    }

    fn worker_exited(&self) {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) == 1 {
            // `send_replace` keeps the flag readable even when the host has
            // not subscribed yet (or dropped its receiver).
            self.stopped.send_replace(true);
        }
    }

    fn stopped(&self) -> watch::Receiver<bool> {
        self.stopped.subscribe()
    }
}

/// Handle to one running generation of scheduler worker loops.
///
/// Dropping the handle does not stop the workers: it only stops the caller from
/// observing their completion, which is what a host that never demotes the
/// scheduler wants.
pub struct SchedulerRun {
    stop: Arc<AtomicBool>,
    stopped: tokio::sync::Mutex<watch::Receiver<bool>>,
}

impl SchedulerRun {
    /// Asks every worker loop of this generation to stop after its current tick.
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// True once this generation has been asked to stop, whether or not its
    /// worker loops have finished the current tick. A supervisor must keep
    /// draining a stopping generation no matter what the write gate says, so it
    /// needs to distinguish "running and idle" from "running its last tick".
    pub fn is_stopping(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    /// Waits for every worker loop of this generation to exit, giving up after
    /// `timeout`. Returns false when the deadline elapsed first, so the caller
    /// can at least log the overlap instead of hanging the host.
    pub async fn wait_stopped(&self, timeout: Duration) -> bool {
        let wait = async {
            let mut stopped = self.stopped.lock().await;
            loop {
                let done = *stopped.borrow();
                if done {
                    return;
                }
                // Senders gone without the flag set means no worker is left.
                if stopped.changed().await.is_err() {
                    return;
                }
            }
        };
        tokio::time::timeout(timeout, wait).await.is_ok()
    }
}

async fn run_batch_loop<F: std::future::Future<Output = FsResult<bool>>>(
    stop: &AtomicBool,
    mut tick: impl FnMut() -> F,
) {
    while !stop.load(Ordering::Relaxed) {
        match tick().await {
            Ok(true) => tokio::task::yield_now().await,
            result => {
                if let Err(err) = result {
                    warn!("batch Load tick failed: {}", err);
                }
                tokio::time::sleep(SCHEDULER_TICK_INTERVAL).await;
            }
        }
    }
}

// A synchronous store call blocks its entire task. Give each loop its own task
// and drain both current ticks before reporting this generation's exit.
async fn run_batch_loops(
    maintain: impl std::future::Future<Output = ()> + Send + 'static,
    dispatch: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let (maintenance, dispatch) = tokio::join!(tokio::spawn(maintain), tokio::spawn(dispatch));
    for result in [maintenance, dispatch] {
        if let Err(err) = result {
            error!("batch Load scheduler task failed: {}", err);
        }
    }
}

// The claim already limits the number of files. Poll each on its own task so a
// blocking store call cannot pause another file's preparation lease timer.
async fn run_claimed_files(
    files: impl Iterator<Item = impl std::future::Future<Output = FsResult<()>> + Send + 'static>,
) {
    let mut tasks = tokio::task::JoinSet::new();
    for file in files {
        tasks.spawn(file);
    }
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => warn!("batch Load file dispatch failed: {}", err),
            Err(err) => error!("batch Load file task failed: {}", err),
        }
    }
}

impl<S> TransferScheduler<S>
where
    S: TransferStore,
{
    pub fn new(
        store: Arc<S>,
        planner: TransferPlanner,
        cache: ClusterMetadataCache,
        factory: Arc<UfsFactory>,
        owner: String,
        report_endpoints: Vec<String>,
        conf: TransferConf,
    ) -> Self {
        Self {
            store,
            planner,
            cache,
            factory,
            owner,
            report_endpoints,
            conf,
            worker_cursor: Arc::new(AtomicUsize::new(0)),
            admission_turn: Arc::new(AtomicBool::new(true)),
            drain_batch_load: false,
            last_cleanup_ms: Arc::new(AtomicU64::new(0)),
            failed_scan_watermarks: Arc::new(Mutex::new(HashMap::new())),
            concurrency: None,
            foreign_leases: Arc::new(Mutex::new(ForeignLeaseWatch::default())),
            budget_waiters: Arc::new(Mutex::new(BudgetWaiters::default())),
            failed_requeue_cursors: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Dispatch against a cluster-wide in-flight budget.
    pub fn with_concurrency(mut self, controller: Option<Arc<ConcurrencyController>>) -> Self {
        self.concurrency = controller;
        self
    }

    #[cfg(feature = "transfer-server")]
    pub(super) fn with_batch_drain(mut self, enabled: bool) -> Self {
        self.drain_batch_load = enabled;
        self
    }

    /// Spawns the scheduler worker loops and returns a handle to this
    /// generation.
    ///
    /// The loops only exit after `stop` is set, but a loop may be in the middle
    /// of a tick (dispatch, lease renewal) when that happens. Hosts that gate
    /// the scheduler on leadership must wait for [`SchedulerRun::wait_stopped`]
    /// before starting a new generation, otherwise a demoted generation can
    /// finish a tick after leadership moved on.
    pub fn start(
        self,
        rt: Arc<curvine_runtime::runtime::Runtime>,
        stop: Arc<AtomicBool>,
    ) -> SchedulerRun {
        let workers = self.conf.scheduler_workers();
        let completion = WorkerCompletion::new(workers + usize::from(self.drain_batch_load));
        if self.drain_batch_load {
            let scheduler = self.clone();
            let stop = stop.clone();
            let done = completion.clone();
            rt.spawn(async move {
                let maintenance = scheduler.clone();
                let maintenance_stop = stop.clone();
                run_batch_loops(
                    async move {
                        run_batch_loop(&maintenance_stop, || maintenance.maintain_batches()).await
                    },
                    async move { run_batch_loop(&stop, || scheduler.dispatch_batches()).await },
                )
                .await;
                done.worker_exited();
            });
        }
        for index in 0..workers {
            let scheduler = self.clone();
            let stop = stop.clone();
            let completion = completion.clone();
            rt.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    if let Err(err) = scheduler.run_once().await {
                        warn!("transfer scheduler worker {} tick failed: {}", index, err);
                    }
                    tokio::time::sleep(SCHEDULER_TICK_INTERVAL).await;
                }
                completion.worker_exited();
            });
        }
        SchedulerRun {
            stop,
            stopped: tokio::sync::Mutex::new(completion.stopped()),
        }
    }

    fn batch_store(&self) -> FsResult<&dyn super::LoadBatchStore> {
        self.store
            .load_batches()
            .ok_or_else(|| FsError::common("missing batch Load store"))
    }

    async fn maintain_batches(&self) -> FsResult<bool> {
        let batches = self.batch_store()?;
        let advanced = self.store_call(|| batches.advance(self.conf.max_executing_transfers()))?;
        let cancels = self
            .store_call(|| batches.claim_cancellations(self.conf.worker_dispatch_concurrency()))?;
        if !cancels.is_empty() {
            let live = self.cache.live_workers()?;
            stream::iter(cancels)
                .for_each_concurrent(
                    self.conf.worker_dispatch_concurrency(),
                    |(file, id, session)| {
                        let worker = live
                            .iter()
                            .find(|w| w.worker_id() == id && w.worker_session_id == session);
                        async move {
                            if let Some(w) = worker {
                                let result = async {
                                    self.factory
                                        .get_worker_client(&w.address)
                                        .await?
                                        .cancel_job(&file)
                                        .await
                                }
                                .await;
                                if let Err(err) = result {
                                    warn!(
                                        "cancel batch file {} on Worker {} failed: {}",
                                        file, id, err
                                    );
                                }
                            }
                        }
                    },
                )
                .await;
        }
        Ok(advanced)
    }

    async fn dispatch_batches(&self) -> FsResult<bool> {
        let batches = self.batch_store()?;
        let Ok(workers) = self.cache.live_workers_for_task(TransferKind::Load) else {
            return Ok(false);
        };
        if workers.is_empty() {
            return Ok(false);
        }
        let files = self.store_call(|| {
            batches.claim(
                duration_ms(self.conf.lease_timeout),
                self.conf.task_max_retries.saturating_add(1),
                self.conf.worker_dispatch_concurrency(),
            )
        })?;
        if files.is_empty() {
            return Ok(false);
        }
        let scheduler = Arc::new(self.clone());
        let workers = Arc::new(workers);
        run_claimed_files(files.into_iter().map(|mut file| {
            let scheduler = scheduler.clone();
            let workers = workers.clone();
            async move {
                let batches = scheduler.batch_store()?;
                if let Some(probe) = file.probe.take() {
                    if let Err(err) = scheduler.probe_batch_file(batches, &file, probe).await {
                        warn!("batch Load probe for file {} failed: {}", file.id, err);
                    }
                } else {
                    let worker = scheduler.choose_worker(&workers);
                    let id = file.id;
                    let attempt = file.attempt;
                    if let Err(err) = scheduler.dispatch_batch_file(batches, file, worker).await {
                        if let Err(store_err) = scheduler
                            .store_call(|| batches.defer(id, attempt, err.to_string(), false))
                        {
                            warn!(
                                "could not record failure for batch file {}: {}",
                                id, store_err
                            );
                        }
                    }
                }
                Ok(())
            }
        }))
        .await;
        Ok(true)
    }

    async fn probe_batch_file(
        &self,
        batches: &dyn super::LoadBatchStore,
        file: &super::BatchFile,
        probe: super::BatchProbe,
    ) -> FsResult<()> {
        let job = &file.job.job_id;
        let query = async {
            let workers = self.cache.live_workers()?;
            let Some(worker) = workers
                .iter()
                .find(|w| w.worker_id() == probe.worker_id && w.worker_session_id == probe.session)
            else {
                return Ok(None);
            };
            let client = self.factory.get_worker_client(&worker.address).await?;
            let response = client
                .query_transfer_task(
                    job,
                    1,
                    format!("{job}_task_0"),
                    file.attempt,
                    &probe.session,
                )
                .await?;
            Ok::<_, FsError>(response.found.then_some(response))
        };
        let result = tokio::time::timeout(self.conf.lease_timeout, query)
            .await
            .map_err(|err| FsError::common(err.to_string()))
            .and_then(|result| result);
        self.store_call(|| {
            probe.reconcile(
                file,
                batches,
                result,
                duration_ms(self.conf.lease_timeout),
                duration_ms(self.conf.task_stale_timeout),
            )
        })
    }

    async fn dispatch_batch_file(
        &self,
        batches: &dyn super::LoadBatchStore,
        file: super::BatchFile,
        worker: WorkerInfo,
    ) -> FsResult<()> {
        let prepare = async {
            let plan = self.planner.plan_batch_file(&file.job).await?;
            if plan.skipped_files == 1 {
                self.store_call(|| batches.skipped(file.id, file.attempt, plan.skipped_size))?;
                return Ok(None);
            }
            let task = plan
                .tasks
                .first()
                .ok_or_else(|| FsError::common("batch Load file has no planned task"))?;
            let build = self.planner.prepare_task_payload(&file.job)?;
            let request = build(&TaskDispatchContext {
                task,
                worker: &worker,
                attempt_id: file.attempt,
                now_ms: now_ms(),
                report_endpoints: &self.report_endpoints,
            })?;
            let client = self.factory.get_worker_client(&worker.address).await?;
            Ok::<_, FsError>(Some((client, request, plan.total_size)))
        };
        let prepared = prepare_with_lease(prepare, self.conf.lease_timeout, || {
            self.store_call(|| {
                batches.renew_preparation(
                    file.id,
                    file.attempt,
                    duration_ms(self.conf.lease_timeout),
                )
            })
        })
        .await?;
        let Some((client, request, total_size)) = prepared else {
            return Ok(());
        };
        if !self.store_call(|| {
            batches.start_file(
                file.id,
                file.attempt,
                total_size,
                worker.worker_id(),
                worker.worker_session_id.clone(),
                duration_ms(self.conf.lease_timeout),
            )
        })? {
            return Ok(());
        }
        let reply = client.submit_task_response(request).await;
        if reply
            .as_ref()
            .is_ok_and(|r| r.accepted == Some(false) && r.unsupported_kind == Some(true))
        {
            self.cache.reject_worker_kind(
                worker.worker_id(),
                &worker.worker_session_id,
                TransferKind::Load,
            );
        }
        // A failed rejection update may itself have committed. Leave recovery to
        // the lease instead of retrying it as a different (non-backpressure) error.
        if let Err(err) = self.store_call(|| file.finish_submission(batches, reply)) {
            warn!(
                "could not record batch Load submit result for file {}: {}",
                file.id, err
            );
        }
        Ok(())
    }

    pub(crate) async fn run_once(&self) -> FsResult<()> {
        let now_ms = now_ms();
        self.watch_foreign_leases(now_ms);
        if let Some(controller) = &self.concurrency {
            // Also advances the controller's clock when no worker is syncing.
            let now = Instant::now();
            controller.tick(now);
            let snapshot = controller.snapshot(now);
            record_metric(|metrics| metrics.set_concurrency(&snapshot));
        }
        self.cleanup_terminal_transfers(now_ms)?;
        let (active, executing) = self.transfer_counts()?;
        self.record_job_counts(active, executing);
        let Some(lease) = self.store.acquire_runnable_transfer_with_priority(
            &self.owner,
            duration_ms(self.conf.lease_timeout),
            now_ms,
            self.conf.max_executing_transfers(),
            next_scheduling_priority(&self.conf, &self.admission_turn),
        )?
        else {
            record_metric(|metrics| metrics.inc_acquire("empty"));
            return Ok(());
        };
        record_metric(|metrics| metrics.inc_acquire("ok"));

        let Some(job) = self.store.get_transfer(&lease.job_id)? else {
            record_metric(|metrics| metrics.inc_acquire("missing_job"));
            return Ok(());
        };

        if job.cancel_requested {
            self.cancel_transfer(&job, &lease).await?;
            return Ok(());
        }

        match job.state {
            TransferState::Pending | TransferState::Planning => {
                self.plan_transfer(job, lease).await?;
            }
            TransferState::Dispatching => {
                self.dispatch_pending_tasks(job, lease).await?;
            }
            TransferState::Running => {
                self.check_running_transfer(job, lease).await?;
            }
            TransferState::Canceling => {
                self.cancel_transfer(&job, &lease).await?;
            }
            TransferState::Completed
            | TransferState::Failed
            | TransferState::Canceled
            | TransferState::PartialSuccess => {}
        }
        Ok(())
    }

    fn transfer_counts(&self) -> FsResult<(u64, u64)> {
        Ok((
            self.store.count_active_transfers()?,
            self.store.count_executing_transfers()?,
        ))
    }

    fn record_job_counts(&self, active: u64, executing: u64) {
        if let Ok(metrics) = TransferMetrics::get() {
            metrics.set_job_counts(active, executing);
        }
    }

    fn cleanup_terminal_transfers(&self, now_ms: i64) -> FsResult<()> {
        let now = now_ms.max(0) as u64;
        let last = self.last_cleanup_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < TRANSFER_CLEANUP_INTERVAL_MS {
            return Ok(());
        }
        if self
            .last_cleanup_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return Ok(());
        }
        let retention_ms =
            i64::try_from(self.conf.terminal_retention.as_millis()).unwrap_or(i64::MAX);
        let older_than = now_ms.saturating_sub(retention_ms);
        let batch = self.conf.cleanup_batch_size();
        let mut purged = 0;
        for _ in 0..MAX_CLEANUP_ROUNDS {
            let removed = self.store.purge_terminal_transfers(older_than, batch)?;
            purged += removed;
            if removed < batch {
                break;
            }
        }
        if purged >= MAX_CLEANUP_ROUNDS * batch {
            // The backlog outran this tick: run the next cleanup immediately
            // instead of waiting for the full interval.
            self.last_cleanup_ms.store(0, Ordering::Relaxed);
        }
        if purged > 0 {
            if let Ok(metrics) = TransferMetrics::get() {
                metrics.inc_cleanup_purged(purged);
            }
            info!(
                "purged {} terminal transfer jobs older than {}",
                purged, older_than
            );
        }
        Ok(())
    }

    /// Keep store calls off the runtime worker that also serves `/healthz`; on a
    /// current-thread runtime (tests) or outside a runtime there is no
    /// replacement worker, so call directly. Each call is one short transaction.
    fn store_call<T>(&self, call: impl FnOnce() -> FsResult<T>) -> FsResult<T> {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(call)
            }
            _ => call(),
        }
    }

    fn renew_planned_lease(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
    ) -> FsResult<bool> {
        let now = now_ms();
        self.store_call(|| {
            self.store.renew_lease(
                job_id,
                run_id,
                owner,
                lease_epoch,
                duration_ms(self.conf.lease_timeout),
                now,
            )
        })
    }

    /// Persist a plan in short, independent transactions while the job stays in
    /// `Planning`. Tasks are not visible to dispatchers until the final
    /// transition to `Dispatching`, so a crash can only leave rows that the
    /// next planning attempt clears before writing again.
    ///
    /// `lease_epoch` doubles as the plan generation: acquiring a job increments
    /// it, so a planner that lost the lease cannot append after a newer planner
    /// has started.
    fn persist_planned(&self, update: TransferPlannedTasks) -> FsResult<bool> {
        let TransferPlannedTasks {
            job_id,
            run_id,
            owner,
            lease_epoch,
            tasks,
            total_files,
            total_size,
            skipped_files,
            skipped_size,
            message,
            now_ms: update_at,
        } = update;

        // A previous attempt may have been interrupted mid-plan. Remove its
        // rows before writing this attempt's tasks.
        loop {
            if !self.renew_planned_lease(&job_id, run_id, &owner, lease_epoch)? {
                return Ok(false);
            }
            let removed = self.store_call(|| {
                self.store.clear_planned_tasks(
                    &job_id,
                    run_id,
                    &owner,
                    lease_epoch,
                    now_ms(),
                    PLAN_PERSIST_BATCH,
                )
            })?;
            match removed {
                Some(0) => break,
                Some(_) => continue,
                None => return Ok(false),
            }
        }

        let mut tasks = tasks.into_iter();
        loop {
            let batch: Vec<_> = tasks.by_ref().take(PLAN_PERSIST_BATCH).collect();
            if batch.is_empty() {
                break;
            }
            if !self.renew_planned_lease(&job_id, run_id, &owner, lease_epoch)? {
                return Ok(false);
            }
            let appended = self.store_call(|| {
                self.store.append_planned_tasks(TransferPlanBatch {
                    job_id: job_id.clone(),
                    run_id,
                    owner: owner.clone(),
                    lease_epoch,
                    tasks: batch,
                    now_ms: now_ms(),
                })
            })?;
            if !appended {
                return Ok(false);
            }
        }

        if !self.renew_planned_lease(&job_id, run_id, &owner, lease_epoch)? {
            return Ok(false);
        }
        // The final short transaction publishes the complete plan.
        self.store_call(|| {
            self.store.finish_planned_tasks(TransferPlannedTasks {
                job_id,
                run_id,
                owner,
                lease_epoch,
                tasks: Vec::new(),
                total_files,
                total_size,
                skipped_files,
                skipped_size,
                message,
                now_ms: update_at.max(now_ms()),
            })
        })
    }

    async fn plan_transfer(&self, job: TransferJobRecord, lease: TransferLease) -> FsResult<()> {
        if !self.transition(
            &job,
            &lease,
            &[TransferState::Pending, TransferState::Planning],
            TransferState::Planning,
            "planning transfer",
        )? {
            record_metric(|metrics| metrics.inc_planning(job.kind.as_str(), "stale"));
            return Ok(());
        }

        // A big directory can list for far longer than one lease. Renew it
        // while planning (same owner/epoch for the whole plan), otherwise the
        // job is re-acquired with a new epoch and the plan is discarded,
        // restarting the listing from scratch.
        // Persist discovery progress on a separate task: a SQL store call must
        // not block `plan_fut`, whose select loop also renews the planning lease.
        // The channel coalesces bursts so the store only sees the latest update.
        //
        // Only the planner holding this lease reaches this code, and every
        // store's `update_planning_progress` fences on job/run/owner/epoch,
        // lease expiry, and state == Planning. This task is that planner's
        // single writer, in order, so a second planner cannot interleave a
        // lower counter within this lease; a later lease may legitimately
        // start its discovery count again. No separate monotonic column is
        // needed.
        let (progress_tx, progress_rx) =
            tokio::sync::mpsc::unbounded_channel::<TransferPlanningProgress>();
        let progress_owner = lease.owner.clone();
        let progress_lease = lease.clone();
        let progress_task = {
            let store = self.store.clone();
            tokio::spawn(drain_planning_progress(progress_rx, move |update| {
                store.update_planning_progress(update)
            }))
        };
        let progress: PlanningProgressSink = Arc::new(move |progress: PlanningProgress| {
            let update = TransferPlanningProgress {
                job_id: progress_lease.job_id.clone(),
                run_id: progress_lease.run_id,
                owner: progress_owner.clone(),
                lease_epoch: progress_lease.lease_epoch,
                discovered_files: progress.discovered_files,
                discovered_size: progress.discovered_size,
                now_ms: now_ms(),
            };
            let _ = progress_tx.send(update);
        });
        let mut plan_fut = Box::pin(self.planner.plan(&job, Some(&progress)));
        let renew_every = planning_renew_interval(self.conf.lease_timeout);
        let mut renew = tokio::time::interval(renew_every);
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        renew.tick().await; // the first tick is immediate
        let planned = loop {
            tokio::select! {
                res = &mut plan_fut => break res,
                _ = renew.tick() => {
                    match self.store.get_transfer(&lease.job_id) {
                        Ok(Some(current))
                            if planning_should_continue(
                                current.state,
                                current.cancel_requested,
                            ) => {}
                        Ok(Some(_)) => {
                            info!(
                                "stop planning transfer {} because it is no longer planning or was canceled",
                                lease.job_id
                            );
                            return Ok(());
                        }
                        Ok(None) => return Ok(()),
                        Err(err) => {
                            // A transient store error must not discard a plan
                            // that still owns a valid lease. Retry on the next
                            // tick; plan persistence remains fenced.
                            warn!(
                                "planning transfer {} could not re-read its lease: {}; retrying",
                                lease.job_id, err
                            );
                            continue;
                        }
                    }
                    match self.store.renew_lease(
                        &lease.job_id,
                        lease.run_id,
                        &lease.owner,
                        lease.lease_epoch,
                        duration_ms(self.conf.lease_timeout),
                        now_ms(),
                    ) {
                        Ok(true) => {}
                        Ok(false) => {
                            warn!(
                                "planning transfer {} lost its lease (owner {} epoch {})",
                                lease.job_id, lease.owner, lease.lease_epoch
                            );
                            return Ok(());
                        }
                        Err(err) => {
                            warn!(
                                "planning transfer {} could not renew its lease: {}; retrying",
                                lease.job_id, err
                            );
                            continue;
                        }
                    }
                }
            }
        };
        drop(plan_fut);
        drop(progress);
        let _ = progress_task.await;
        let planned = match planned {
            Ok(planned) => planned,
            Err(err @ FsError::InProgress(_)) => {
                record_metric(|metrics| metrics.inc_planning(job.kind.as_str(), "retry"));
                let now = now_ms();
                let requeued = self.store.requeue_transfer(TransferRequeueUpdate {
                    job_id: job.job_id.clone(),
                    run_id: job.run_id,
                    owner: lease.owner.clone(),
                    lease_epoch: lease.lease_epoch,
                    message: format!("planning delayed: {}", err),
                    next_attempt_at_ms: now.saturating_add(PLANNING_REQUEUE_DELAY_MS),
                    now_ms: now,
                })?;
                if requeued {
                    info!(
                        "transfer state requeue job_id={} run_id={} kind={:?} tenant={} owner={} lease_epoch={} state={:?} next_attempt_at_ms={} reason={}",
                        job.job_id,
                        job.run_id,
                        job.kind,
                        job.tenant,
                        lease.owner,
                        lease.lease_epoch,
                        job.state,
                        now.saturating_add(PLANNING_REQUEUE_DELAY_MS),
                        err
                    );
                }
                return Ok(());
            }
            Err(err) => {
                record_metric(|metrics| metrics.inc_planning(job.kind.as_str(), "failure"));
                self.fail_transfer(
                    &job,
                    &lease,
                    &[TransferState::Planning],
                    transfer_failure_message(job.kind, &job.source_path, &job.target_path, &err),
                )?;
                return Err(err);
            }
        };

        if let Some(cv_metadata_epoch) = planned.cv_metadata_epoch {
            let updated = self.store.set_transfer_cv_metadata_epoch(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                cv_metadata_epoch,
                now_ms(),
            )?;
            if !updated {
                warn!(
                    "stop planning export transfer {} because cv metadata epoch {} could not be persisted",
                    job.job_id, cv_metadata_epoch
                );
                return Ok(());
            }
        }

        if planned.tasks.is_empty() {
            // A load whose targets are all complete and up to date plans no
            // tasks. Say why: an empty plan is a success, not a zero-byte run.
            let message = planned.message.clone().unwrap_or_else(|| {
                if planned.skipped_files > 0 {
                    format!(
                        "incremental transfer complete: {} files ({} bytes) already cached, nothing to transfer",
                        planned.skipped_files, planned.skipped_size
                    )
                } else {
                    "transfer complete: no files to transfer".to_string()
                }
            });
            let persisted = self.persist_planned(TransferPlannedTasks {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: lease.owner.clone(),
                lease_epoch: lease.lease_epoch,
                tasks: Vec::new(),
                total_files: 0,
                total_size: 0,
                skipped_files: planned.skipped_files as u64,
                skipped_size: planned.skipped_size,
                message: message.clone(),
                now_ms: now_ms(),
            })?;
            if !persisted {
                warn!(
                    "stop completing transfer {} because owner {} lease epoch {} is stale",
                    job.job_id, lease.owner, lease.lease_epoch
                );
                return Ok(());
            }
            self.transition(
                &job,
                &lease,
                &[TransferState::Dispatching],
                TransferState::Completed,
                &message,
            )?;
            record_metric(|metrics| {
                metrics.inc_planning(job.kind.as_str(), "empty");
                metrics.inc_terminal("completed", "empty");
            });
            info!(
                "transfer {} completed with no file tasks: skipped_files={} skipped_size={}",
                job.job_id, planned.skipped_files, planned.skipped_size
            );
            return Ok(());
        }

        let task_count = planned.tasks.len();
        let total_size = planned.total_size;
        let skipped_files = planned.skipped_files;
        let skipped_size = planned.skipped_size;
        let message = planned.message.unwrap_or_else(|| {
            format!(
                "planned total_size={total_size} skipped_files={skipped_files} skipped_size={skipped_size}"
            )
        });
        let persisted = self.persist_planned(TransferPlannedTasks {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: planned.tasks,
            total_files: task_count as u64,
            total_size,
            skipped_files: skipped_files as u64,
            skipped_size,
            message,
            now_ms: now_ms(),
        })?;
        if !persisted {
            warn!(
                "stop planning transfer {} because owner {} lease epoch {} is stale",
                job.job_id, lease.owner, lease.lease_epoch
            );
            return Ok(());
        }
        debug!(
            "transfer {} planned: source={}, target={}",
            job.job_id, job.source_path, job.target_path
        );
        record_metric(|metrics| {
            metrics.inc_planning(job.kind.as_str(), "success");
            metrics.inc_dispatch("planned_tasks", task_count);
        });

        self.dispatch_pending_tasks(job, lease).await
    }

    async fn dispatch_pending_tasks(
        &self,
        job: TransferJobRecord,
        lease: TransferLease,
    ) -> FsResult<()> {
        let mut dispatched = 0usize;
        // One pass over a job may take an equal share of what the budget has
        // left, not all of it: a preheat with a million pending tasks must
        // leave room for the one-file load submitted next to it.
        let mut pass = DispatchPass::default();
        let mut batches = 0usize;
        loop {
            if self.cancel_requested(&job, &lease).await? {
                return Ok(());
            }
            let tasks = self.store.claim_pending_tasks(
                &job.job_id,
                job.run_id,
                self.conf.planning_batch_size(),
            )?;
            if tasks.is_empty() {
                self.budget_waiters.lock().since.remove(&job.job_id);
                break;
            }

            let started = match self.dispatch_batch(&job, &lease, tasks, &mut pass).await {
                Ok(started) => started,
                Err(err) => {
                    record_metric(|metrics| metrics.inc_dispatch("failure", 1));
                    if is_store_unavailable_error(&err) {
                        warn!(
                            "pause dispatching transfer {} because transfer store is unavailable: {}",
                            job.job_id, err
                        );
                        return Err(err);
                    }
                    self.fail_transfer(
                        &job,
                        &lease,
                        &[TransferState::Dispatching],
                        transfer_failure_message(
                            job.kind,
                            &job.source_path,
                            &job.target_path,
                            &err,
                        ),
                    )?;
                    return Err(err);
                }
            };
            dispatched += started;
            record_metric(|metrics| metrics.inc_dispatch("started", started));
            if started == 0 {
                record_metric(|metrics| metrics.inc_dispatch("not_started", 1));
                break;
            }
            let renewed = self.store.renew_lease(
                &lease.job_id,
                lease.run_id,
                &lease.owner,
                lease.lease_epoch,
                duration_ms(self.conf.lease_timeout),
                now_ms(),
            )?;
            record_metric(|metrics| {
                metrics.inc_lease_renew(if renewed { "success" } else { "stale" })
            });
            if !renewed {
                warn!(
                    "stop dispatching transfer {} because owner {} lease epoch {} is stale",
                    lease.job_id, lease.owner, lease.lease_epoch
                );
                return Ok(());
            }
            batches += 1;
            if batches >= MAX_DISPATCH_BATCHES_PER_PASS {
                // Stop this pass. The job must leave Dispatching before the
                // next tick can re-acquire it: only Running and Canceling are
                // picked up while the lease is valid.
                break;
            }
        }

        if self.cancel_requested(&job, &lease).await? {
            return Ok(());
        }
        if dispatched == 0
            && !self
                .store
                .claim_pending_tasks(&job.job_id, job.run_id, 1)?
                .is_empty()
            && self
                .store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Running, 1)?
                .is_empty()
            && self
                .store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Stale, 1)?
                .is_empty()
        {
            // Keep pending rows untouched and release the fenced lease after one tick.
            self.store.renew_lease(
                &lease.job_id,
                lease.run_id,
                &lease.owner,
                lease.lease_epoch,
                duration_ms(SCHEDULER_TICK_INTERVAL),
                now_ms(),
            )?;
            return Ok(());
        }
        let _ = self.transition(
            &job,
            &lease,
            &[TransferState::Dispatching],
            TransferState::Running,
            format!("dispatched {} tasks", dispatched),
        )?;
        Ok(())
    }

    async fn cancel_requested(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
    ) -> FsResult<bool> {
        let Some(current) = self.store.get_transfer(&job.job_id)? else {
            return Ok(false);
        };
        if current.run_id != job.run_id || !current.cancel_requested {
            return Ok(false);
        }
        self.cancel_transfer(&current, lease).await?;
        Ok(true)
    }

    async fn dispatch_batch(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
        tasks: Vec<TransferTaskRecord>,
        pass: &mut DispatchPass,
    ) -> FsResult<usize> {
        let kind = self.planner.task_type(job.kind)?;
        let workers = match self.cache.live_workers_for_task(kind) {
            Ok(workers) => workers,
            Err(err) => {
                // This diagnostic must not mutate Pending rows or their claim order.
                debug!(
                    "keep transfer tasks pending because no worker supports {}: job={} err={}",
                    job.kind.as_str(),
                    job.job_id,
                    err
                );
                return Ok(0);
            }
        };
        let build_payload = self.planner.prepare_task_payload(job)?;
        let limit = self.conf.worker_dispatch_concurrency();
        let task_stale_timeout_ms = duration_ms(self.conf.task_stale_timeout);

        // With a cluster-wide budget, a task that crosses the egress goes to
        // the worker the controller picks, or stays Pending when the budget is
        // taken. Placement happens here, before any RPC: the controller
        // charges each placement at once, so a batch cannot overshoot.
        let pricer = match &self.concurrency {
            Some(_) => self.planner.prepare_task_pricer(job)?,
            None => None,
        };
        let controlled = self.concurrency.as_ref().zip(pricer.as_ref());
        let worker_ids: Vec<u32> = workers.iter().map(|worker| worker.worker_id()).collect();
        let mut blocked: Option<BlockReason> = None;
        let mut share_spent = false;
        let mut uncontrolled = match controlled {
            Some(_) => self.planner.task_prices_differ(job.kind)?,
            None => false,
        };
        let mut placements: Vec<(TransferTaskRecord, WorkerInfo, Option<TaskPrice>)> =
            Vec::with_capacity(tasks.len());
        for task in tasks {
            // Once the budget has stopped this job, the rest of the batch
            // stays Pending without being priced. Tasks of a load or an
            // export share one mount, so they are controlled or not together;
            // only a planner that prices some of its tasks, or a batch that
            // has shown otherwise, is looked at task by task.
            if controlled.is_some() && (blocked.is_some() || share_spent) && !uncontrolled {
                continue;
            }
            let Some((controller, price)) =
                controlled.and_then(|(controller, pricer)| Some((controller, pricer(&task)?)))
            else {
                uncontrolled |= controlled.is_some();
                placements.push((task, self.choose_worker(&workers), None));
                continue;
            };
            if blocked.is_some() || share_spent {
                continue;
            }
            let now = Instant::now();
            if pass.exhausted(controller, price, now, || {
                self.budget_waiters.lock().sharers(&job.job_id, now)
            }) {
                share_spent = true;
                continue;
            }
            match controller.try_dispatch(&worker_ids, price, now) {
                Dispatch::Worker(worker_id) => {
                    let worker = workers
                        .iter()
                        .find(|worker| worker.worker_id() == worker_id)
                        .cloned()
                        .expect("the controller chooses among the given workers");
                    pass.spent = pass.spent.saturating_add(price.bytes);
                    placements.push((task, worker, Some(price)));
                }
                Dispatch::Blocked(reason) => blocked = Some(reason),
            }
        }
        if blocked == Some(BlockReason::Budget) || share_spent {
            self.budget_waiters
                .lock()
                .since
                .insert(job.job_id.clone(), Instant::now());
        }
        if let Some(reason) = blocked {
            record_metric(|metrics| metrics.inc_dispatch(reason.metric_label(), 1));
            match reason {
                BlockReason::Conflict => error!(
                    "transfer {} is not dispatched: more than one transfer service is running, and transfer.global_adaptive_concurrency needs exactly one",
                    job.job_id
                ),
                BlockReason::NoWorker => {
                    // Nothing fails and nothing moves: say why.
                    let now = Instant::now();
                    let mut waiters = self.budget_waiters.lock();
                    if waiters.no_worker_warned.is_none_or(|warned| {
                        now.saturating_duration_since(warned) >= NO_WORKER_WARN_INTERVAL
                    }) {
                        waiters.no_worker_warned = Some(now);
                        warn!(
                            "transfer {} is not dispatched: none of the {} live workers is syncing with the cluster-wide transfer budget (transfer.global_adaptive_concurrency must be enabled on the workers, and they must run a build that supports it)",
                            job.job_id,
                            worker_ids.len()
                        );
                    }
                }
                BlockReason::Budget | BlockReason::Busy | BlockReason::Paused => {}
            }
        }

        // Placement already named the worker (the budget may have picked it).
        // Preparing the task and starting its attempt are separate steps so
        // the attempts of a chunk share one store transaction. The price is
        // settled when the submit is: confirmed on accept, refunded when the
        // worker refuses it or the attempt is never started.
        let prepared = stream::iter(placements.into_iter().map(|(task, worker, price)| {
            let factory = self.factory.clone();
            let cache = self.cache.clone();
            let build_payload = &build_payload;
            let owner = lease.owner.clone();
            let lease_epoch = lease.lease_epoch;
            let report_endpoints = self.report_endpoints.clone();
            let charge = price
                .zip(self.concurrency.clone())
                .map(|(price, controller)| (price, controller, worker.worker_id()));
            async move {
                match prepare_dispatch(DispatchTaskRequest {
                    factory,
                    cache,
                    build_payload,
                    kind,
                    owner,
                    lease_epoch,
                    task,
                    worker,
                    report_endpoints,
                    task_stale_timeout_ms,
                })
                .await
                {
                    Ok(Some((start, mut submit))) => {
                        submit.charge = charge;
                        Ok(Some((start, submit)))
                    }
                    // The worker could not be reached: the task stays Pending.
                    // Give the budget back and let that worker drain, exactly
                    // as the per-task dispatcher did on a refused hand-off.
                    Ok(None) => {
                        settle_charge(charge, ChargeOutcome::Refused);
                        Ok(None)
                    }
                    Err(err) => {
                        settle_charge(charge, ChargeOutcome::Undo);
                        Err(err)
                    }
                }
            }
        }))
        .buffer_unordered(limit);
        dispatch_prepared(self.store.as_ref(), limit, prepared).await
    }

    /// A second transfer service sharing this store would spend the cluster's
    /// budget a second time. A job lease that another owner keeps renewing is
    /// proof that one is alive (a lease that merely has not expired is not:
    /// that is what a restart leaves behind).
    fn watch_foreign_leases(&self, now_ms: i64) {
        let Some(controller) = &self.concurrency else {
            return;
        };
        let now = Instant::now();
        let interval = self.conf.global_adaptive_concurrency.quota_ttl;
        {
            let mut watch = self.foreign_leases.lock();
            if watch
                .checked
                .is_some_and(|checked| now.saturating_duration_since(checked) < interval)
            {
                return;
            }
            watch.checked = Some(now);
        }
        let mut current: HashMap<String, (String, i64)> = HashMap::new();
        for state in [TransferState::Dispatching, TransferState::Running] {
            let jobs = match self
                .store
                .list_transfers(curvine_model::TransferListFilter {
                    state: Some(state),
                    limit: FOREIGN_LEASE_SCAN_LIMIT,
                    ..Default::default()
                }) {
                Ok(jobs) => jobs,
                Err(err) => {
                    debug!("skip the foreign transfer lease check: {}", err);
                    return;
                }
            };
            for job in jobs {
                if !job.owner.is_empty() && job.owner != self.owner && job.lease_expire_at > now_ms
                {
                    current.insert(job.job_id, (job.owner, job.lease_expire_at));
                }
            }
        }
        let mut watch = self.foreign_leases.lock();
        let renewed = current.iter().find(|(job_id, (owner, expire_at))| {
            watch
                .seen
                .get(*job_id)
                .is_some_and(|(seen_owner, seen_expire)| {
                    seen_owner == owner && expire_at > seen_expire
                })
        });
        if let Some((job_id, (owner, _))) = renewed {
            controller.report_foreign_controller(now);
            if !std::mem::replace(&mut watch.reported, true) {
                error!(
                    "transfer service {} is renewing the lease of transfer {} while this one ({}) runs: transfer.global_adaptive_concurrency needs exactly one transfer service",
                    owner, job_id, self.owner
                );
            }
        } else {
            watch.reported = false;
        }
        watch.seen = current;
    }

    async fn check_running_transfer(
        &self,
        job: TransferJobRecord,
        lease: TransferLease,
    ) -> FsResult<()> {
        let now = now_ms();
        let confirmed_stale = self.probe_stale_running_tasks(&job, now).await?;
        let now = now_ms();
        if !confirmed_stale.is_empty() {
            let _ = self.store.mark_stale_attempts(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                now,
                &confirmed_stale,
            )?;
        }
        // Recover all Stale tasks (newly marked + orphan leftovers from CAS races).
        let stale_tasks = self.store.list_tasks_by_state(
            &job.job_id,
            job.run_id,
            TransferTaskState::Stale,
            self.conf.task_probe_concurrency(),
        )?;
        for task in stale_tasks {
            if task.retry_count as usize > self.conf.task_max_retries {
                if !self.store.update_task_state(TransferTaskStateUpdate {
                    job_id: task.job_id.clone(),
                    run_id: task.run_id,
                    owner: lease.owner.clone(),
                    lease_epoch: lease.lease_epoch,
                    task_id: task.task_id.clone(),
                    from_states: vec![TransferTaskState::Stale],
                    state: TransferTaskState::Failed,
                    message: "transfer task did not report progress before the retry limit was reached; check Transfer worker health".to_string(),
                    now_ms: now,
                })? {
                    return Ok(());
                }
                record_metric(|metrics| metrics.inc_stale_retry("exhausted"));
                continue;
            }
            if !self.store.update_task_state(TransferTaskStateUpdate {
                job_id: task.job_id.clone(),
                run_id: task.run_id,
                owner: lease.owner.clone(),
                lease_epoch: lease.lease_epoch,
                task_id: task.task_id.clone(),
                from_states: vec![TransferTaskState::Stale],
                state: TransferTaskState::Pending,
                message: "retry stale task attempt".to_string(),
                now_ms: now,
            })? {
                return Ok(());
            }
            record_metric(|metrics| metrics.inc_stale_retry("scheduled"));
        }

        self.retry_failed_tasks_with_progress(&job, &lease, now)?;

        if !self
            .store
            .claim_pending_tasks(&job.job_id, job.run_id, 1)?
            .is_empty()
        {
            self.transition(
                &job,
                &lease,
                &[TransferState::Running],
                TransferState::Dispatching,
                "redispatch pending tasks",
            )?;
            self.dispatch_pending_tasks(job, lease).await?;
            return Ok(());
        }

        if self.store.has_recoverable_tasks(&job.job_id, job.run_id)? {
            let renewed = self.store.renew_lease(
                &lease.job_id,
                lease.run_id,
                &lease.owner,
                lease.lease_epoch,
                duration_ms(self.conf.lease_timeout),
                now,
            )?;
            record_metric(|metrics| {
                metrics.inc_lease_renew(if renewed { "success" } else { "stale" })
            });
        } else {
            self.finalize_transfer(&job, &lease).await?;
        }
        Ok(())
    }

    /// Probe the attempts whose stale deadline has passed and return the task
    /// ids the worker confirmed it no longer owns. Only those may be marked
    /// stale: a task that merely fell outside this tick's probe window stays
    /// Running so the next tick probes it, instead of being declared dead
    /// without ever asking its worker.
    async fn probe_stale_running_tasks(
        &self,
        job: &TransferJobRecord,
        now: i64,
    ) -> FsResult<Vec<String>> {
        let limit = self.conf.task_probe_concurrency();
        let tasks = self
            .store
            .list_stale_running_tasks(&job.job_id, job.run_id, now, limit)?;
        if tasks.is_empty() {
            return Ok(Vec::new());
        }
        let workers = self.cache.live_workers();
        let started = std::time::Instant::now();
        let probes = stream::iter(tasks.into_iter().map(|task| {
            let workers = &workers;
            async move { self.probe_stale_task(task, workers, now, started).await }
        }))
        .buffer_unordered(limit)
        .collect::<Vec<_>>()
        .await;
        let mut confirmed_stale = Vec::new();
        let mut failed_probes = 0usize;
        let mut first_error = None;
        for probe in probes {
            match probe {
                Ok(Some(task_id)) => confirmed_stale.push(task_id),
                Ok(None) => {}
                Err(err) => {
                    failed_probes += 1;
                    if first_error.is_none() {
                        first_error = Some(err.to_string());
                    }
                }
            }
        }
        if let Some(err) = first_error {
            warn!(
                "Ignoring {} stale task probe failure(s) for job {}: {}",
                failed_probes, job.job_id, err
            );
        }
        Ok(confirmed_stale)
    }

    /// Probe one stale attempt. Returns the task id once the deferral bound is
    /// exhausted and the attempt is confirmed stale; `None` while it is alive or
    /// still within its deferral window.
    async fn probe_stale_task(
        &self,
        task: TransferTaskRecord,
        workers: &FsResult<Vec<WorkerInfo>>,
        base_now: i64,
        started: std::time::Instant,
    ) -> FsResult<Option<String>> {
        let worker = match workers {
            Ok(workers) => workers
                .iter()
                .find(|worker| {
                    worker.worker_id() == task.worker_id
                        && worker.worker_session_id == task.worker_session_id
                })
                .cloned(),
            Err(err) => {
                return self.defer_stale_task_retry(
                    &task,
                    probe_now(base_now, started),
                    "cluster worker snapshot unavailable",
                    err,
                );
            }
        };
        let Some(worker) = worker else {
            return self.unconfirmed_stale_probe(
                &task,
                probe_now(base_now, started),
                "worker is no longer in the live cluster snapshot",
            );
        };
        let client = match self.factory.get_worker_client(&worker.address).await {
            Ok(client) => client,
            Err(err) => {
                return self.defer_stale_task_retry(
                    &task,
                    probe_now(base_now, started),
                    "cannot connect to worker",
                    &err,
                );
            }
        };
        let response = match client
            .query_transfer_task(
                &task.job_id,
                task.run_id,
                &task.task_id,
                task.attempt_id,
                &task.worker_session_id,
            )
            .await
        {
            Ok(response) => response,
            Err(err) => {
                return self.defer_stale_task_retry(
                    &task,
                    probe_now(base_now, started),
                    "worker did not answer task probe",
                    &err,
                );
            }
        };
        let now = probe_now(base_now, started);
        if !response.found {
            return self.unconfirmed_stale_probe(
                &task,
                now,
                "worker no longer knows the task attempt",
            );
        }
        if let Err(err) = super::service::validate_result_fields(
            response.result_inline.as_deref(),
            response.result_ref.as_deref(),
            response.result_size,
        ) {
            warn!("Ignoring invalid task result in worker probe: {}", err);
            return self.unconfirmed_stale_probe(
                &task,
                now,
                "worker probe returned an invalid task result",
            );
        }
        let report = TransferTaskReport {
            job_id: task.job_id.clone(),
            run_id: task.run_id,
            task_id: task.task_id.clone(),
            attempt_id: task.attempt_id,
            worker_id: task.worker_id,
            worker_session_id: task.worker_session_id.clone(),
            state: transfer_task_state(response.state),
            progress: TransferProgress {
                loaded_size: response.progress.loaded_size,
                total_size: response.progress.total_size,
                update_time: response.progress.update_time,
                message: response.progress.message,
                ..Default::default()
            },
            result_inline: response.result_inline,
            result_ref: response.result_ref,
            result_size: response.result_size,
            now_ms: now,
            stale_deadline_at: now.saturating_add(duration_ms(self.conf.task_stale_timeout)),
        };
        let _ = self.store_call(|| self.store.update_task_report(report))?;
        Ok(None)
    }

    fn unconfirmed_stale_probe(
        &self,
        task: &TransferTaskRecord,
        now: i64,
        reason: &str,
    ) -> FsResult<Option<String>> {
        self.defer_stale_task_retry(task, now, reason, &reason)
    }

    /// True once repeated probe failures have lasted through the configured
    /// number of stale windows since the task's last accepted report or
    /// successful probe.
    fn probe_deferral_exhausted(&self, task: &TransferTaskRecord, now: i64) -> bool {
        let stale_window_ms = duration_ms(self.conf.task_stale_timeout);
        let max_defer_ms = stale_window_ms
            .saturating_mul(i64::try_from(self.conf.task_probe_max_windows).unwrap_or(i64::MAX));
        now.saturating_sub(task.last_report_at) >= max_defer_ms
    }

    /// Extend the stale deadline while preserving `last_report_at`, so the
    /// next probe still measures elapsed time from the last accepted report or
    /// successful probe. Once the deferral bound is exhausted, return the task
    /// id as confirmed stale so the caller marks only confirmed attempts stale.
    fn defer_stale_task_retry(
        &self,
        task: &TransferTaskRecord,
        now: i64,
        reason: &str,
        err: &impl std::fmt::Display,
    ) -> FsResult<Option<String>> {
        let mut progress = task.progress.clone();
        progress.message =
            "worker status is temporarily unavailable; preserving the current attempt before retry"
                .to_string();
        progress.update_time = now;
        if self.probe_deferral_exhausted(task, now) {
            record_metric(|metrics| metrics.inc_probe_deferral("exhausted"));
            warn!(
                "confirming stale transfer task attempt after repeated probe failures: job={} run={} task={} attempt={} worker_id={} worker_session={} elapsed_ms={} threshold_ms={} reason={} err={}",
                task.job_id,
                task.run_id,
                task.task_id,
                task.attempt_id,
                task.worker_id,
                task.worker_session_id,
                now.saturating_sub(task.last_report_at),
                duration_ms(self.conf.task_stale_timeout).saturating_mul(
                    i64::try_from(self.conf.task_probe_max_windows).unwrap_or(i64::MAX)
                ),
                reason,
                err,
            );
            return Ok(Some(task.task_id.clone()));
        }
        let deferred = self.store_call(|| {
            self.store.defer_stale_task(StaleTaskDeferral {
                job_id: task.job_id.clone(),
                run_id: task.run_id,
                task_id: task.task_id.clone(),
                attempt_id: task.attempt_id,
                worker_id: task.worker_id,
                worker_session_id: task.worker_session_id.clone(),
                progress,
                stale_deadline_at: now.saturating_add(duration_ms(self.conf.task_stale_timeout)),
                now_ms: now,
                observed_updated_at: task.updated_at,
                observed_last_report_at: task.last_report_at,
                observed_stale_deadline_at: task.stale_deadline_at,
            })
        })?;
        if deferred {
            record_metric(|metrics| metrics.inc_probe_deferral("deferred"));
            debug!(
                "defer stale transfer task retry because {}: job={} run={} task={} attempt={} worker_id={} worker_session={} err={}",
                reason,
                task.job_id,
                task.run_id,
                task.task_id,
                task.attempt_id,
                task.worker_id,
                task.worker_session_id,
                err,
            );
        }
        Ok(None)
    }

    async fn cancel_transfer(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
    ) -> FsResult<()> {
        self.stop_recoverable_tasks(job, lease, "transfer canceled")
            .await?;
        if self.store.has_recoverable_tasks(&job.job_id, job.run_id)? {
            let renewed = self.store.renew_lease(
                &lease.job_id,
                lease.run_id,
                &lease.owner,
                lease.lease_epoch,
                duration_ms(self.conf.lease_timeout),
                now_ms(),
            )?;
            record_metric(|metrics| {
                metrics.inc_lease_renew(if renewed { "success" } else { "stale" })
            });
            return Ok(());
        }

        let transitioned = self.transition(
            job,
            lease,
            &[TransferState::Canceling],
            TransferState::Canceled,
            "transfer canceled",
        )?;
        if transitioned {
            record_metric(|metrics| metrics.inc_terminal("canceled", "cancel_requested"));
        }
        Ok(())
    }

    fn clear_job_scan_state(&self, job_id: &str, run_id: u64) {
        let key = (job_id.to_string(), run_id);
        self.failed_scan_watermarks.lock().remove(&key);
        self.failed_requeue_cursors.lock().remove(&key);
    }

    fn requeue_failed_task(
        &self,
        task: &TransferTaskRecord,
        lease: &TransferLease,
        now: i64,
    ) -> FsResult<bool> {
        if !failed_task_can_retry(task, self.conf.task_max_retries) {
            return Ok(false);
        }
        let retry_count = task.retry_count.saturating_add(1);
        if !self.store.update_task_state(TransferTaskStateUpdate {
            job_id: task.job_id.clone(),
            run_id: task.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            task_id: task.task_id.clone(),
            from_states: vec![TransferTaskState::Failed],
            state: TransferTaskState::Pending,
            message: format!(
                "retrying failed task after receiving {} bytes",
                task.progress.loaded_size
            ),
            now_ms: now,
        })? {
            return Ok(false);
        }
        info!(
            "retrying failed transfer task after partial data: job={} run={} task={} loaded={} retry={}/{}",
            task.job_id,
            task.run_id,
            task.task_id,
            task.progress.loaded_size,
            retry_count,
            self.conf.task_max_retries,
        );
        Ok(true)
    }

    fn retry_failed_tasks_with_progress(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
        now: i64,
    ) -> FsResult<()> {
        if !self.store.has_failed_tasks(&job.job_id, job.run_id)? {
            return Ok(());
        }
        let key = (job.job_id.clone(), job.run_id);
        let after_ms = self
            .failed_scan_watermarks
            .lock()
            .get(&key)
            .copied()
            .unwrap_or(i64::MIN);
        let tasks = self.store.list_failed_tasks_updated_after(
            &job.job_id,
            job.run_id,
            after_ms,
            self.conf.max_tasks_per_transfer,
        )?;
        // `through_ms` covers rows the store skipped (an unparsable record),
        // so the watermark leaves them behind instead of selecting the same
        // page on every tick.
        let mut watermark = after_ms.max(tasks.through_ms);
        for task in tasks.tasks {
            watermark = watermark.max(task.updated_at);
            let _ = self.requeue_failed_task(&task, lease, now)?;
        }
        if watermark > after_ms {
            self.failed_scan_watermarks.lock().insert(key, watermark);
        }
        Ok(())
    }

    async fn finalize_transfer(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
    ) -> FsResult<()> {
        if !self.store.has_failed_tasks(&job.job_id, job.run_id)? {
            let message = if job.kind == TransferKind::Resync {
                // A resync moves no data: report what it reconciled. Every
                // planned task is terminal and none failed here.
                format!(
                    "resync complete: {} entries reconciled",
                    job.summary.total_files
                )
            } else {
                "all tasks completed".to_string()
            };
            if self.transition(
                job,
                lease,
                &[TransferState::Running],
                TransferState::Completed,
                &message,
            )? {
                record_metric(|metrics| metrics.inc_terminal("completed", "all_tasks_completed"));
            }
            return Ok(());
        }
        let now = now_ms();
        // Both the retry pass and the outcome are store operations now: a
        // million-task job must not move a million rows into the scheduler.
        // The requeue scans the failed set one bounded chunk per call; the
        // cursor is kept here so the next tick resumes where this one stopped
        // instead of restarting the scan inside one 30s worker call.
        let key = (job.job_id.clone(), job.run_id);
        let after_task_id = self
            .failed_requeue_cursors
            .lock()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        let page = self.store_call(|| {
            self.store.requeue_failed_tasks_with_progress(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                self.conf.task_max_retries,
                now,
                &after_task_id,
                RETRY_REQUEUE_SCAN_PAGE,
            )
        })?;
        match &page.resume_after {
            Some(cursor) => {
                self.failed_requeue_cursors
                    .lock()
                    .insert(key, cursor.clone());
            }
            None => {
                self.failed_requeue_cursors.lock().remove(&key);
            }
        }
        if page.requeued > 0 || page.resume_after.is_some() {
            // Tasks moved back to Pending, or the scan still has chunks it
            // has not examined: finalizing now could miss a retryable failed
            // task further down the task-id order.
            let renewed = self.store.renew_lease(
                &lease.job_id,
                lease.run_id,
                &lease.owner,
                lease.lease_epoch,
                duration_ms(self.conf.lease_timeout),
                now,
            )?;
            record_metric(|metrics| {
                metrics.inc_lease_renew(if renewed { "success" } else { "stale" })
            });
            return Ok(());
        }
        // Only what the transition reads; the full summary walks every task
        // record of the run.
        let outcome = self.store_call(|| self.store.task_outcome(&job.job_id, job.run_id))?;
        let state = terminal_state_for_outcome(&outcome);
        let message = match (state, job.kind) {
            // A resync moves no data: report what it reconciled.
            (TransferState::Completed, TransferKind::Resync) => {
                format!("resync complete: {} entries reconciled", outcome.completed)
            }
            (TransferState::PartialSuccess, TransferKind::Resync) => format!(
                "{}; {} entries reconciled",
                outcome.failure_message, outcome.completed
            ),
            (TransferState::Completed, _) => "all tasks completed".to_string(),
            (TransferState::PartialSuccess, _) => format!(
                "{}; {} file(s) completed and remain cached",
                outcome.failure_message, outcome.completed
            ),
            _ => outcome.failure_message,
        };
        if self.transition(job, lease, &[TransferState::Running], state, message)? {
            record_metric(|metrics| match state {
                TransferState::Completed => {
                    metrics.inc_terminal("completed", "all_tasks_completed")
                }
                TransferState::PartialSuccess => {
                    metrics.inc_terminal("partial_success", "task_failed")
                }
                TransferState::Failed => metrics.inc_terminal("failed", "task_failed"),
                _ => {}
            });
        }
        Ok(())
    }

    async fn stop_recoverable_tasks(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
        message: &str,
    ) -> FsResult<()> {
        // The store cancels the recoverable rows in bulk and tells us which
        // worker sessions still hold a live attempt; walking the whole task
        // table here is what made a big-job cancel take minutes.
        let canceled = self.store_call(|| {
            self.store.cancel_recoverable_tasks(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                message,
                now_ms(),
            )
        })?;
        let workers: HashSet<(u32, String)> = canceled.into_iter().collect();

        let live_workers = match self.cache.live_workers() {
            Ok(workers) => workers,
            Err(err) => {
                warn!(
                    "cancel transfer {} without live worker snapshot: {}",
                    job.job_id, err
                );
                Vec::new()
            }
        };
        for worker in live_workers {
            if workers.contains(&(worker.worker_id(), worker.worker_session_id.clone())) {
                match self.factory.get_worker_client(&worker.address).await {
                    Ok(client) => {
                        if let Err(err) = client.cancel_job(&job.job_id).await {
                            warn!(
                                "cancel transfer {} on worker {} failed: {}",
                                job.job_id, worker, err
                            );
                        }
                    }
                    Err(err) => warn!("connect worker {} for cancel failed: {}", worker, err),
                }
            }
        }

        Ok(())
    }

    fn choose_worker(&self, workers: &[WorkerInfo]) -> WorkerInfo {
        let index = self.worker_cursor.fetch_add(1, Ordering::Relaxed) % workers.len();
        workers[index].clone()
    }

    fn transition(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
        from_states: &[TransferState],
        to_state: TransferState,
        message: impl Into<String>,
    ) -> FsResult<bool> {
        let message = message.into();
        let updated = self.store.update_transfer_state(TransferStateUpdate {
            job_id: lease.job_id.clone(),
            run_id: lease.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            from_states: from_states.to_vec(),
            to_state,
            message: message.clone(),
            now_ms: now_ms(),
        })?;
        if updated {
            info!(
                "transfer state transition job_id={} run_id={} kind={:?} tenant={} owner={} lease_epoch={} from={:?} to={:?} message={}",
                lease.job_id,
                lease.run_id,
                job.kind,
                job.tenant,
                lease.owner,
                lease.lease_epoch,
                from_states,
                to_state,
                message
            );
            if to_state.is_terminal() {
                self.clear_job_scan_state(&lease.job_id, lease.run_id);
            }
        }
        Ok(updated)
    }

    fn fail_transfer(
        &self,
        job: &TransferJobRecord,
        lease: &TransferLease,
        from_states: &[TransferState],
        message: impl Into<String>,
    ) -> FsResult<()> {
        let message = message.into();
        error!("transfer {} failed: {}", job.job_id, message);
        let _ = self.transition(job, lease, from_states, TransferState::Failed, message)?;
        record_metric(|metrics| metrics.inc_terminal("failed", "error"));
        Ok(())
    }
}

struct DispatchTaskRequest<'a> {
    factory: Arc<UfsFactory>,
    cache: ClusterMetadataCache,
    build_payload: &'a TaskPayloadBuilder,
    kind: TransferKind,
    owner: String,
    lease_epoch: u64,
    task: TransferTaskRecord,
    worker: WorkerInfo,
    report_endpoints: Vec<String>,
    task_stale_timeout_ms: i64,
}

/// A task whose worker is connected and whose payload is built. Starting its
/// attempt is the only step left before the submit RPC.
struct PreparedSubmit {
    cache: ClusterMetadataCache,
    kind: TransferKind,
    owner: String,
    lease_epoch: u64,
    task: TransferTaskRecord,
    worker: WorkerInfo,
    attempt_id: u64,
    client: JobWorkerClient,
    request: SubmitTaskRequest,
    /// What the cluster-wide budget holds for this task, if anything. It is
    /// settled with the worker's answer, or refunded when the attempt is
    /// never started.
    charge: Option<(TaskPrice, Arc<ConcurrencyController>, u32)>,
}

/// How a task's budget reservation ended.
#[derive(Clone, Copy)]
enum ChargeOutcome {
    /// The worker took the task; its own reports account for it from here.
    Started,
    /// The worker refused it (queue full, unsupported kind, unreachable):
    /// refund and let that worker drain before placing there again.
    Refused,
    /// Nothing was handed over: refund without touching the worker.
    Undo,
}

fn settle_charge(
    charge: Option<(TaskPrice, Arc<ConcurrencyController>, u32)>,
    outcome: ChargeOutcome,
) {
    let Some((price, controller, worker_id)) = charge else {
        return;
    };
    match outcome {
        ChargeOutcome::Started => controller.confirm_dispatch(worker_id, price),
        ChargeOutcome::Refused => controller.reject_dispatch(worker_id, price, Instant::now()),
        ChargeOutcome::Undo => controller.undo_dispatch(worker_id, price),
    }
}

type PreparedDispatch = (TaskAttemptStart, PreparedSubmit);

/// Start and submit the prepared tasks, and count the tasks a worker accepted.
/// `None` items are tasks that could not be prepared and stay Pending.
///
/// The tasks that are prepared when the store is free, at most `limit`, start
/// their attempts in one store call, so they pay for one transaction instead
/// of one each; no task waits for a chunk to fill. Every attempt of a chunk is
/// committed as Running before any of its submits is sent, so a worker never
/// reports an attempt the store does not know. At most `limit` submits are
/// unanswered and at most one chunk of started attempts waits for a submit
/// slot.
///
/// A failure, be it a task that cannot be prepared, a start that fails or a
/// worker answer that cannot be settled, stops new attempts from starting.
/// The attempts that are already Running still get their submits sent and
/// settled before the first failure is returned: dropping them would leave
/// each one Running without a worker until its stale deadline, at the cost of
/// a retry. Only a scheduler that stops in between leaves such an attempt,
/// and the stale-attempt check requeues it like a submit lost on the way.
async fn dispatch_prepared<S>(
    store: &S,
    limit: usize,
    prepared: impl Stream<Item = FsResult<Option<PreparedDispatch>>>,
) -> FsResult<usize>
where
    S: TransferStore,
{
    let failure = Mutex::new(None);
    let accepted = prepared
        .take_while(|_| future::ready(failure.lock().is_none()))
        .ready_chunks(limit)
        .flat_map(|chunk| stream::iter(start_chunk(store, chunk, &failure)))
        .map(|submit| submit_started(store, submit))
        .buffer_unordered(limit)
        .fold(0usize, |accepted, settled| {
            future::ready(match settled {
                Ok(task_accepted) => accepted + usize::from(task_accepted),
                Err(err) => {
                    record_dispatch_failure(&failure, err);
                    accepted
                }
            })
        })
        .await;
    match failure.into_inner() {
        Some(err) => Err(err),
        None => Ok(accepted),
    }
}

/// Keep the first failure of a dispatch pass.
fn record_dispatch_failure(failure: &Mutex<Option<FsError>>, err: FsError) {
    failure.lock().get_or_insert(err);
}

/// Start the attempts of one chunk in one store call and return the tasks
/// whose attempt started. Nothing of a chunk is committed before that call, so
/// a chunk that meets a failed dispatch, or holds a task that failed to
/// prepare, starts no attempt at all.
fn start_chunk<S>(
    store: &S,
    chunk: Vec<FsResult<Option<PreparedDispatch>>>,
    failure: &Mutex<Option<FsError>>,
) -> Vec<PreparedSubmit>
where
    S: TransferStore,
{
    let mut starts = Vec::with_capacity(chunk.len());
    let mut submits = Vec::with_capacity(chunk.len());
    for prepared in chunk {
        match prepared {
            Ok(Some((start, submit))) => {
                starts.push(start);
                submits.push(submit);
            }
            Ok(None) => {}
            Err(err) => record_dispatch_failure(failure, err),
        }
    }
    if starts.is_empty() || failure.lock().is_some() {
        // No attempt of this chunk is committed: nothing was handed over, so
        // give every reservation of the chunk back.
        for submit in submits {
            settle_charge(submit.charge, ChargeOutcome::Undo);
        }
        return Vec::new();
    }
    let started = store.start_task_attempts(starts);
    submits
        .into_iter()
        .zip(started)
        .filter_map(|(submit, started)| match started {
            Ok(true) => Some(submit),
            Ok(false) => {
                settle_charge(submit.charge, ChargeOutcome::Undo);
                None
            }
            Err(err) => {
                settle_charge(submit.charge, ChargeOutcome::Undo);
                record_dispatch_failure(failure, err);
                None
            }
        })
        .collect()
}

/// Connect the task's worker and build its payload and attempt start. `None`
/// leaves the task Pending for the next scheduler tick.
async fn prepare_dispatch(request: DispatchTaskRequest<'_>) -> FsResult<Option<PreparedDispatch>> {
    let DispatchTaskRequest {
        factory,
        cache,
        build_payload,
        kind,
        owner,
        lease_epoch,
        task,
        worker,
        report_endpoints,
        task_stale_timeout_ms,
    } = request;
    let now = now_ms();
    let attempt_id = task.attempt_id.saturating_add(1);
    let client = match factory.get_worker_client(&worker.address).await {
        Ok(client) => client,
        Err(err) => {
            warn!(
                "connect worker for transfer task failed before submit; retry in next scheduler tick: job={} run={} task={} attempt={} worker_id={} worker_session={} source={} target={} err={}",
                task.job_id,
                task.run_id,
                task.task_id,
                attempt_id,
                worker.worker_id(),
                worker.worker_session_id,
                task.source_path,
                task.target_path,
                err
            );
            return Ok(None);
        }
    };
    // Local encoding errors must not leave an attempt marked as running.
    let request = build_payload(&TaskDispatchContext {
        task: &task,
        worker: &worker,
        attempt_id,
        now_ms: now,
        report_endpoints: &report_endpoints,
    })?;
    let start = TaskAttemptStart {
        job_id: task.job_id.clone(),
        run_id: task.run_id,
        owner: owner.clone(),
        lease_epoch,
        task_id: task.task_id.clone(),
        attempt_id,
        worker_id: worker.worker_id(),
        worker_session_id: worker.worker_session_id.clone(),
        report_target_json: serde_json::to_string(&report_endpoints)
            .map_err(|_| FsError::common("Unable to prepare transfer report endpoints"))?,
        now_ms: now,
        stale_deadline_at: now.saturating_add(task_stale_timeout_ms),
    };
    Ok(Some((
        start,
        PreparedSubmit {
            cache,
            kind,
            owner,
            lease_epoch,
            task,
            worker,
            attempt_id,
            client,
            request,
            charge: None,
        },
    )))
}

/// Submit a task whose attempt is Running and settle the worker's answer.
async fn submit_started<S>(store: &S, submit: PreparedSubmit) -> FsResult<bool>
where
    S: TransferStore,
{
    let PreparedSubmit {
        cache,
        kind,
        owner,
        lease_epoch,
        task,
        worker,
        attempt_id,
        client,
        request,
        charge,
    } = submit;
    let settled: FsResult<bool> = async move {
        match client.submit_task_response(request).await {
        Ok(response) if response.accepted.unwrap_or(true) => Ok(true),
        Ok(response) => {
            let reason = response.reject_reason.unwrap_or_default();
            // A full queue is backpressure: a healthy worker answers it for every
            // task of a claimed batch, so it must not look like a failure.
            let retryable = response.retryable.unwrap_or(false);
            if retryable {
                debug!(
                    "worker has no queue room for transfer task, requeueing: job={} task={} worker_id={} reason={}",
                    task.job_id,
                    task.task_id,
                    worker.worker_id(),
                    reason
                );
            } else {
                warn!(
                    "worker rejected transfer task before accepting it: job={} run={} task={} attempt={} worker_id={} worker_session={} source={} target={} reason={}",
                    task.job_id,
                    task.run_id,
                    task.task_id,
                    attempt_id,
                    worker.worker_id(),
                    worker.worker_session_id,
                    task.source_path,
                    task.target_path,
                    reason
                );
            }
            if !store.update_task_state(TransferTaskStateUpdate {
                job_id: task.job_id.clone(),
                run_id: task.run_id,
                owner,
                lease_epoch,
                task_id: task.task_id.clone(),
                from_states: vec![TransferTaskState::Running],
                state: TransferTaskState::Pending,
                message: format!("worker rejected task before accept: {}", reason),
                now_ms: now_ms(),
            })? {
                return Ok(false);
            }
            if response.unsupported_kind.unwrap_or(false) {
                cache.reject_worker_kind(worker.worker_id(), &worker.worker_session_id, kind);
                return Ok(false);
            }
            // A queue-full answer is backpressure, not a sick worker: the task
            // goes back to Pending for the next scheduler tick, while the worker
            // stays dispatchable. Excluding it would drop a healthy worker from
            // both dispatch and stale-task probing until the session changes.
            if retryable {
                return Ok(false);
            }

            if let Err(err) = cache.refresh().await {
                warn!(
                    "refresh cluster metadata after worker rejection failed: {}",
                    err
                );
            }
            cache.remove_worker_session(worker.worker_id(), &worker.worker_session_id);
            Ok(false)
        }
        Err(err) => {
            warn!(
                "submit transfer task returned an error after attempt start; keep running and let query/stale recovery decide final state: job={} run={} task={} attempt={} worker_id={} worker_session={} source={} target={} err={}",
                task.job_id,
                task.run_id,
                task.task_id,
                attempt_id,
                worker.worker_id(),
                worker.worker_session_id,
                task.source_path,
                task.target_path,
                err
            );
            Ok(true)
        }
    }
    }
    .await;
    match &settled {
        // From here on the worker's own reports account for it.
        Ok(true) => settle_charge(charge, ChargeOutcome::Started),
        // The worker did not take it (queue full, unreachable): refund and let
        // it drain before placing there again.
        Ok(false) => settle_charge(charge, ChargeOutcome::Refused),
        Err(_) => settle_charge(charge, ChargeOutcome::Undo),
    }
    settled
}

fn now_ms() -> i64 {
    LocalTime::mills() as i64
}

fn duration_ms(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn transfer_task_state(state: i32) -> TransferTaskState {
    match state {
        1 => TransferTaskState::Pending,
        2 => TransferTaskState::Running,
        3 => TransferTaskState::Completed,
        4 => TransferTaskState::Failed,
        5 => TransferTaskState::Canceled,
        6 => TransferTaskState::Stale,
        _ => TransferTaskState::Failed,
    }
}

fn record_metric(f: impl FnOnce(&TransferMetrics)) {
    if let Ok(metrics) = TransferMetrics::get() {
        f(metrics);
    }
}

fn next_scheduling_priority(
    conf: &TransferConf,
    admission_turn: &AtomicBool,
) -> SchedulingPriority {
    if !conf.enable_fair_scheduling {
        SchedulingPriority::Legacy
    } else if admission_turn.fetch_xor(true, Ordering::Relaxed) {
        SchedulingPriority::Admission
    } else {
        SchedulingPriority::Maintenance
    }
}

fn planning_should_continue(state: TransferState, cancel_requested: bool) -> bool {
    state == TransferState::Planning && !cancel_requested
}

async fn prepare_with_lease<T>(
    prepare: impl std::future::Future<Output = FsResult<Option<T>>>,
    lease: Duration,
    renew: impl Fn() -> FsResult<bool>,
) -> FsResult<Option<T>> {
    tokio::pin!(prepare);
    let interval = planning_renew_interval(lease);
    loop {
        tokio::select! {
            result = &mut prepare => return result,
            _ = tokio::time::sleep(interval) => {
                if !renew()? {
                    return Ok(None);
                }
            }
        }
    }
}

fn planning_renew_interval(lease_timeout: Duration) -> Duration {
    // Renew at a third of the lease. Do not round up to seconds: a configured
    // subsecond lease must be renewed before it expires.
    Duration::from_millis((duration_ms(lease_timeout) / 3).max(1) as u64)
}

/// Persist discovery progress updates from the coalescing channel. The store
/// drivers are synchronous, so each persist runs on the blocking pool: a SQL
/// round trip must not park a worker of the runtime shared with the RPC and
/// web servers (same rule as the submit path).
async fn drain_planning_progress<F>(
    mut progress_rx: tokio::sync::mpsc::UnboundedReceiver<TransferPlanningProgress>,
    persist: F,
) where
    F: Fn(TransferPlanningProgress) -> FsResult<bool> + Send + Sync + 'static,
{
    let persist = Arc::new(persist);
    while let Some(mut update) = progress_rx.recv().await {
        while let Ok(next) = progress_rx.try_recv() {
            update = next;
        }
        let job_id = update.job_id.clone();
        let persist = persist.clone();
        let persisted = tokio::task::spawn_blocking(move || persist(update)).await;
        match persisted {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => warn!(
                "planning transfer {} could not persist discovery progress: {}",
                job_id, err
            ),
            Err(err) => warn!(
                "planning transfer {} discovery progress persist task failed: {}",
                job_id, err
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::UfsFactory;
    use crate::transfer::{ClusterMetadataCache, MemoryTransferStore};
    use curvine_client_core::file::CurvineFileSystem;
    use curvine_config::{ClusterConf, LoadTransferDefaults};
    use curvine_model::summarize_transfer_tasks;
    use curvine_runtime::runtime::AsyncRuntime;

    fn task(state: TransferTaskState, loaded_size: i64, retry_count: u32) -> TransferTaskRecord {
        TransferTaskRecord {
            job_id: "job".to_string(),
            run_id: 1,
            task_id: format!("task-{state:?}-{loaded_size}-{retry_count}"),
            attempt_id: 1,
            source_path: "s3://source".to_string(),
            target_path: "/target".to_string(),
            worker_id: 0,
            worker_session_id: String::new(),
            source_read_plan_json: String::new(),
            report_target_json: String::new(),
            state,
            progress: TransferProgress {
                loaded_size,
                ..Default::default()
            },
            retry_count,
            attempt_started_at: 0,
            last_report_at: 0,
            stale_deadline_at: 0,
            updated_at: 0,
            spec_blob: Vec::new(),
            result_json: String::new(),
        }
    }

    fn named_task(
        id: &str,
        state: TransferTaskState,
        loaded_size: i64,
        retry_count: u32,
    ) -> TransferTaskRecord {
        let mut task = task(state, loaded_size, retry_count);
        task.task_id = id.to_string();
        task
    }

    fn running_job() -> TransferJobRecord {
        let now = LocalTime::mills() as i64;
        TransferJobRecord {
            job_key: "job".to_string(),
            job_id: "job".to_string(),
            run_id: 1,
            kind: TransferKind::Load,
            spec_version: 0,
            spec_blob: Vec::new(),
            source_path: "s3://source".to_string(),
            target_path: "/target".to_string(),
            command_json: String::new(),
            mount_snapshot_json: "{}".to_string(),
            secret_ref_json: String::new(),
            cluster_snapshot_version: 1,
            cv_metadata_epoch: None,
            state: TransferState::Running,
            owner: "owner".to_string(),
            lease_epoch: 1,
            lease_expire_at: now + 60_000,
            cancel_requested: false,
            summary: TransferProgress::default(),
            client_request_id: "request".to_string(),
            submitter: "test".to_string(),
            tenant: "test".to_string(),
            created_at: now,
            updated_at: now,
        }
    }

    fn test_lease(job: &TransferJobRecord) -> TransferLease {
        TransferLease {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: job.owner.clone(),
            lease_epoch: job.lease_epoch,
        }
    }

    fn test_scheduler(store: Arc<MemoryTransferStore>) -> TransferScheduler<MemoryTransferStore> {
        let mut conf = ClusterConf::default();
        // ClusterConf::default() is not parsed through validate(), so the
        // Duration field is zero. Planning persistence renews the lease and
        // needs a real timeout, matching the parsed default.
        conf.transfer.lease_timeout = Duration::from_secs(30);
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            LoadTransferDefaults::from_job(&conf.job),
        );
        TransferScheduler::new(
            store,
            planner,
            cache,
            factory,
            "owner".to_string(),
            Vec::new(),
            conf.transfer,
        )
    }

    #[test]
    fn failed_task_retries_only_after_receiving_data() {
        assert!(failed_task_can_retry(
            &task(TransferTaskState::Failed, 1, 0),
            3
        ));
        assert!(!failed_task_can_retry(
            &task(TransferTaskState::Failed, 0, 0),
            3
        ));
        assert!(!failed_task_can_retry(
            &task(TransferTaskState::Failed, 1, 3),
            3
        ));
        assert!(!failed_task_can_retry(
            &task(TransferTaskState::Completed, 1, 0),
            3
        ));
    }

    #[test]
    fn failed_task_retries_only_transient_failures() {
        let mut permanent = task(TransferTaskState::Failed, 1, 0);
        permanent.progress.message = "target already exists: /data/target".to_string();
        assert!(!failed_task_can_retry(&permanent, 3));

        let mut transient = task(TransferTaskState::Failed, 1, 0);
        transient.progress.message =
            "Timed out while accessing s3://source; verify storage connectivity and retry"
                .to_string();
        assert!(failed_task_can_retry(&transient, 3));
    }

    #[test]
    fn terminal_state_keeps_completed_tasks_as_partial_success() {
        let completed = task(TransferTaskState::Completed, 10, 0);
        let failed = task(TransferTaskState::Failed, 0, 0);
        let summary = summarize_transfer_tasks([&completed, &failed], 1);
        assert_eq!(
            terminal_state_for_outcome(&summary.into()),
            TransferState::PartialSuccess
        );

        let failed_only = summarize_transfer_tasks([&failed], 1);
        assert_eq!(
            terminal_state_for_outcome(&failed_only.into()),
            TransferState::Failed
        );

        let completed_only = summarize_transfer_tasks([&completed], 1);
        assert_eq!(
            terminal_state_for_outcome(&completed_only.into()),
            TransferState::Completed
        );
    }

    #[test]
    fn retry_scan_finds_failed_task_beyond_probe_window() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let mut tasks = (0..64)
            .map(|index| {
                named_task(
                    &format!("failed-without-data-{index}"),
                    TransferTaskState::Failed,
                    0,
                    0,
                )
            })
            .collect::<Vec<_>>();
        tasks.push(named_task(
            "failed-with-data",
            TransferTaskState::Failed,
            1,
            0,
        ));
        store.insert_tasks(tasks).unwrap();
        let scheduler = test_scheduler(store.clone());
        scheduler
            .retry_failed_tasks_with_progress(&job, &test_lease(&job), LocalTime::mills() as i64)
            .unwrap();

        let pending = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 100)
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].task_id, "failed-with-data");
        assert_eq!(pending[0].retry_count, 1);
    }

    /// A Running job whose stale probes reach a fake worker that answers
    /// `found` for QueryTransferTask. With `worker_live = false` the task's
    /// worker is absent from the cluster snapshot while another live worker
    /// keeps the snapshot usable.
    struct ProbeFixture {
        rt: Arc<AsyncRuntime>,
        scheduler: TransferScheduler<MemoryTransferStore>,
        store: Arc<MemoryTransferStore>,
        job: TransferJobRecord,
        fail_probe: Arc<AtomicBool>,
        _listener: Option<curvine_rpc::server::ServerStateListener>,
    }

    fn probe_fixture(found: bool, worker_live: bool) -> ProbeFixture {
        probe_fixture_with_port(found, worker_live, None)
    }

    fn probe_fixture_with_port(
        found: bool,
        worker_live: bool,
        worker_port: Option<u16>,
    ) -> ProbeFixture {
        use crate::transfer::cluster_cache::ClusterSnapshot;
        use curvine_model::{
            MountInfo, TransferWorkerCapabilities, WorkerAddress, WorkerInfo, WorkerStatus,
        };
        use curvine_net::net::{ConnState, NetUtils};
        use curvine_rpc::handler::{HandlerService, MessageHandler};
        use curvine_rpc::message::{Message, MessageBuilder};
        use curvine_rpc::server::{RpcServer, ServerConf};

        #[derive(Clone)]
        struct ProbeWorker {
            found: bool,
            fail: Arc<AtomicBool>,
        }

        impl HandlerService for ProbeWorker {
            type Item = Self;

            fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
                self.clone()
            }
        }

        impl MessageHandler for ProbeWorker {
            type Error = FsError;

            fn handle(&self, msg: &Message) -> FsResult<Message> {
                let _: curvine_proto::QueryTransferTaskRequest = msg.parse_header()?;
                if self.fail.load(Ordering::Relaxed) {
                    return Err(FsError::common("injected worker probe failure"));
                }
                Ok(MessageBuilder::success_with_header(
                    msg,
                    curvine_proto::QueryTransferTaskResponse {
                        found: self.found,
                        state: curvine_proto::TransferTaskStateProto::TransferTaskRunning.into(),
                        progress: curvine_proto::TransferProgressProto::default(),
                        result_inline: None,
                        result_ref: None,
                        result_size: None,
                    },
                )
                .build())
            }
        }

        let rt = Arc::new(AsyncRuntime::single());
        let fail_probe = Arc::new(AtomicBool::new(false));
        let (port, listener) = match worker_port {
            Some(port) => (port, None),
            None => {
                let port = NetUtils::hold_available_port();
                let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
                server_conf.io_threads = 1;
                server_conf.worker_threads = 1;
                let mut listener = RpcServer::with_rt(
                    rt.clone(),
                    server_conf,
                    ProbeWorker {
                        found,
                        fail: fail_probe.clone(),
                    },
                )
                .start();
                rt.block_on(listener.wait_running()).unwrap();
                (port, Some(listener))
            }
        };

        let mut conf = ClusterConf::default();
        conf.transfer.lease_timeout = Duration::from_secs(120);
        conf.transfer.task_stale_timeout = Duration::from_secs(60);
        // Bound connection/RPC failures so an unreachable-worker test does not
        // wait for production timeouts.
        conf.client.conn_timeout_ms = 1_000;
        conf.client.rpc_timeout_ms = 1_000;
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let mut workers = Vec::new();
        let live_id = if worker_live { 7 } else { 9 };
        let mut worker = WorkerInfo::new(
            WorkerAddress {
                worker_id: live_id,
                hostname: "127.0.0.1".to_string(),
                ip_addr: "127.0.0.1".to_string(),
                rpc_port: port as u32,
                web_port: 0,
            },
            1,
        );
        worker.worker_session_id = "session".to_string();
        worker.status = WorkerStatus::Live;
        worker.transfer_capabilities =
            TransferWorkerCapabilities::with_task_types(vec![TransferKind::Load]);
        workers.push(worker);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo::default()],
            workers,
            updated_at: now_ms(),
        });

        let store = Arc::new(MemoryTransferStore::new());
        let mut job = running_job();
        job.lease_expire_at = now_ms() + 3_600_000;
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            LoadTransferDefaults::from_job(&conf.job),
        );
        let scheduler = TransferScheduler::new(
            store.clone(),
            planner,
            cache,
            factory,
            job.owner.clone(),
            Vec::new(),
            conf.transfer,
        );
        ProbeFixture {
            rt,
            scheduler,
            store,
            job,
            fail_probe,
            _listener: listener,
        }
    }

    fn stale_task(id: &str, deadline: i64) -> TransferTaskRecord {
        let mut task = named_task(id, TransferTaskState::Running, 0, 0);
        task.worker_id = 7;
        task.worker_session_id = "session".to_string();
        task.attempt_id = 2;
        task.stale_deadline_at = deadline;
        task
    }

    fn running_task(fixture: &ProbeFixture) -> TransferTaskRecord {
        let mut tasks = fixture
            .store
            .list_tasks_by_state(
                &fixture.job.job_id,
                fixture.job.run_id,
                TransferTaskState::Running,
                10,
            )
            .unwrap();
        assert_eq!(tasks.len(), 1);
        tasks.remove(0)
    }

    fn next_stale_probe_at(fixture: &ProbeFixture) -> i64 {
        running_task(fixture).stale_deadline_at + 1
    }

    fn mark_stale(
        fixture: &ProbeFixture,
        now: i64,
        task_ids: &[String],
    ) -> Vec<curvine_model::StaleTaskAttempt> {
        fixture
            .store
            .mark_stale_attempts(
                &fixture.job.job_id,
                fixture.job.run_id,
                &fixture.job.owner,
                fixture.job.lease_epoch,
                now,
                task_ids,
            )
            .unwrap()
    }

    #[test]
    fn stale_probe_bounds_transient_worker_probe_failures() {
        let fixture = probe_fixture(true, true);
        fixture.fail_probe.store(true, Ordering::Relaxed);
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let mut probe_now = now;
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "transient probe failures must defer within the bound"
                );
                let running = running_task(&fixture);
                assert_eq!(running.retry_count, 0);
                assert!(
                    running.stale_deadline_at > probe_now,
                    "transient probe failures must keep deferring"
                );
                assert_eq!(
                    running.last_report_at,
                    now - 60_000,
                    "a deferral must preserve the last accepted report time"
                );
                probe_now = next_stale_probe_at(&fixture);
            }

            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert!(
                running.stale_deadline_at < probe_now,
                "the exhausted deferral bound must leave the task expired for mark_stale_attempts"
            );
            assert_eq!(running.retry_count, 0);
            let mut marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked.len(), 1);
            let marked = marked.remove(0);
            assert_eq!(marked.task.task_id, "stale-task");
            assert_eq!(marked.task.retry_count, 1);
        });
    }

    #[test]
    fn stale_probe_bounds_worker_connection_failures() {
        // Reserve an ephemeral port and release it so connecting is refused.
        let dead_port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let fixture = probe_fixture_with_port(true, true, Some(dead_port));
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let mut probe_now = now;
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "connect failures must defer within the bound"
                );
                assert!(
                    running_task(&fixture).stale_deadline_at > probe_now,
                    "connect failures must defer within the bound"
                );
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert!(running.stale_deadline_at < probe_now);
            assert_eq!(running.retry_count, 0);
            let marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn stale_probe_bounds_snapshot_unavailable_failures() {
        use crate::transfer::cluster_cache::ClusterSnapshot;
        use curvine_model::MountInfo;

        // The snapshot is cleared below, so no worker RPC server is needed.
        let fixture = probe_fixture_with_port(true, true, Some(0));
        let now = LocalTime::mills() as i64;
        fixture
            .scheduler
            .cache
            .set_snapshot_for_test(ClusterSnapshot {
                version: 1,
                mounts: vec![MountInfo::default()],
                workers: Vec::new(),
                updated_at: now_ms(),
            });
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let mut probe_now = now;
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "snapshot failures must defer within the bound"
                );
                let running = running_task(&fixture);
                assert!(
                    running.stale_deadline_at > probe_now,
                    "snapshot failures must defer within the bound"
                );
                assert_eq!(running.last_report_at, now - 60_000);
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert!(running.stale_deadline_at < probe_now);
            let marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn stale_probe_success_resets_the_deferral_window() {
        let fixture = probe_fixture(true, true);
        fixture.fail_probe.store(true, Ordering::Relaxed);
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            assert!(fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, now)
                .await
                .unwrap()
                .is_empty());

            fixture.fail_probe.store(false, Ordering::Relaxed);
            let probe_now = next_stale_probe_at(&fixture);
            assert!(fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap()
                .is_empty());
            let running = running_task(&fixture);
            assert!(
                running.last_report_at >= probe_now,
                "a successful probe must refresh the last report time"
            );
            assert!(running.stale_deadline_at > running.last_report_at);

            fixture.fail_probe.store(true, Ordering::Relaxed);
            let mut probe_now = next_stale_probe_at(&fixture);
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "a failure after a successful probe must start a fresh deferral window"
                );
                assert!(
                    running_task(&fixture).stale_deadline_at > probe_now,
                    "a failure after a successful probe must start a fresh deferral window"
                );
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            assert!(running_task(&fixture).stale_deadline_at < probe_now);
            let marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn stale_probe_bounds_missing_worker_failures() {
        let fixture = probe_fixture(true, false);
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let mut probe_now = now;
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "a missing worker must defer within the bound"
                );
                let running = running_task(&fixture);
                assert!(running.stale_deadline_at > probe_now);
                assert_eq!(running.last_report_at, now - 60_000);
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert!(running.stale_deadline_at < probe_now);
            let marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn stale_probe_bounds_unknown_attempt_failures() {
        let fixture = probe_fixture(false, true);
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let mut probe_now = now;
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "an unknown attempt must defer within the bound"
                );
                let running = running_task(&fixture);
                assert!(running.stale_deadline_at > probe_now);
                assert_eq!(running.last_report_at, now - 60_000);
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert!(running.stale_deadline_at < probe_now);
            let marked = mark_stale(&fixture, probe_now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn probe_clock_accounts_for_elapsed_time() {
        let started = std::time::Instant::now() - Duration::from_millis(50);
        assert!(super::probe_now(1_000, started) >= 1_050);
    }

    #[test]
    fn task_probe_max_windows_one_confirms_on_the_first_failed_probe() {
        let mut fixture = probe_fixture(true, true);
        fixture.fail_probe.store(true, Ordering::Relaxed);
        fixture.scheduler.conf.task_probe_max_windows = 1;
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
            let running = running_task(&fixture);
            assert_eq!(running.stale_deadline_at, now - 1);
            let marked = mark_stale(&fixture, now, &confirmed);
            assert_eq!(marked[0].task.retry_count, 1);
        });
    }

    #[test]
    fn worker_report_resets_the_deferral_window() {
        let fixture = probe_fixture(true, true);
        fixture.fail_probe.store(true, Ordering::Relaxed);
        let now = LocalTime::mills() as i64;
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 60_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        fixture.rt.block_on(async {
            assert!(fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, now)
                .await
                .unwrap()
                .is_empty());

            let reported_at = now + 10_000;
            assert!(fixture
                .store
                .update_task_report(TransferTaskReport {
                    job_id: fixture.job.job_id.clone(),
                    run_id: fixture.job.run_id,
                    task_id: "stale-task".to_string(),
                    attempt_id: 2,
                    worker_id: 7,
                    worker_session_id: "session".to_string(),
                    state: TransferTaskState::Running,
                    progress: TransferProgress {
                        loaded_size: 1_024,
                        total_size: 4_096,
                        update_time: reported_at,
                        message: "running".to_string(),
                        ..Default::default()
                    },
                    result_inline: None,
                    result_ref: None,
                    result_size: None,
                    now_ms: reported_at,
                    stale_deadline_at: reported_at + 60_000,
                })
                .unwrap());
            assert_eq!(running_task(&fixture).last_report_at, reported_at);

            let mut probe_now = next_stale_probe_at(&fixture);
            for _ in 0..2 {
                let confirmed = fixture
                    .scheduler
                    .probe_stale_running_tasks(&fixture.job, probe_now)
                    .await
                    .unwrap();
                assert!(
                    confirmed.is_empty(),
                    "a plain worker report must reset the deferral window"
                );
                assert_eq!(running_task(&fixture).last_report_at, reported_at);
                probe_now = next_stale_probe_at(&fixture);
            }
            let confirmed = fixture
                .scheduler
                .probe_stale_running_tasks(&fixture.job, probe_now)
                .await
                .unwrap();
            assert_eq!(confirmed, vec!["stale-task".to_string()]);
        });
    }

    #[test]
    fn check_running_transfer_finalizes_job_after_probe_deferrals_exhaust() {
        let mut fixture = probe_fixture(true, true);
        fixture.fail_probe.store(true, Ordering::Relaxed);
        fixture.scheduler.conf.task_max_retries = 0;
        let now = now_ms();
        let mut task = stale_task("stale-task", now - 1);
        task.last_report_at = now - 180_000;
        fixture.store.insert_tasks(vec![task]).unwrap();
        let lease_expire_at = fixture.job.lease_expire_at;
        fixture.rt.block_on(async {
            fixture
                .scheduler
                .check_running_transfer(fixture.job.clone(), test_lease(&fixture.job))
                .await
                .unwrap();
        });

        let task = fixture
            .store
            .list_transfer_tasks(&fixture.job.job_id, fixture.job.run_id)
            .unwrap()
            .remove(0);
        assert_eq!(task.state, TransferTaskState::Failed);
        assert_eq!(task.retry_count, 1);
        let job = fixture
            .store
            .get_transfer(&fixture.job.job_id)
            .unwrap()
            .unwrap();
        assert!(
            job.state.is_terminal(),
            "an exhausted stale attempt must finalize the job, got {:?}",
            job.state
        );
        assert_eq!(
            job.lease_expire_at, lease_expire_at,
            "the job lease must not be renewed after the attempt is confirmed stale"
        );
    }

    #[test]
    fn unprobed_stale_tasks_are_not_marked_stale() {
        let fixture = probe_fixture(true, true);
        let tasks = (0..65)
            .map(|index| stale_task(&format!("task-{index:03}"), 10))
            .collect::<Vec<_>>();
        fixture.store.insert_tasks(tasks).unwrap();
        let job = fixture.job.clone();
        let lease = test_lease(&job);
        fixture.rt.block_on(async {
            // 64 tasks are probed and renewed; the 65th is outside the probe
            // window and must stay Running instead of being marked stale
            // without a probe.
            fixture
                .scheduler
                .check_running_transfer(job.clone(), lease.clone())
                .await
                .unwrap();
            let running = fixture
                .store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Running, 100)
                .unwrap();
            assert_eq!(running.len(), 65);
            let stale = fixture
                .store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Stale, 100)
                .unwrap();
            assert!(stale.is_empty());
            let now = LocalTime::mills() as i64;
            let unprobed = running
                .iter()
                .filter(|task| task.stale_deadline_at < now)
                .count();
            assert_eq!(
                unprobed, 1,
                "only the task outside the probe window stays expired"
            );
            assert!(running.iter().all(|task| task.retry_count == 0));

            // The next tick probes the leftover task and renews it as well.
            fixture
                .scheduler
                .check_running_transfer(job.clone(), lease)
                .await
                .unwrap();
            let running = fixture
                .store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Running, 100)
                .unwrap();
            assert_eq!(running.len(), 65);
            let now = LocalTime::mills() as i64;
            assert!(running.iter().all(|task| task.stale_deadline_at >= now));
        });
    }

    #[test]
    fn mark_stale_attempts_only_marks_the_probed_task_ids() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store
            .insert_tasks(vec![stale_task("listed", 10), stale_task("unlisted", 10)])
            .unwrap();
        let now = LocalTime::mills() as i64;
        let marked = store
            .mark_stale_attempts(
                &job.job_id,
                job.run_id,
                &job.owner,
                job.lease_epoch,
                now,
                &["listed".to_string()],
            )
            .unwrap();
        assert_eq!(marked.len(), 1);
        assert_eq!(marked[0].task.task_id, "listed");
        assert_eq!(marked[0].task.retry_count, 1);
        let running = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Running, 10)
            .unwrap();
        assert_eq!(running.len(), 1);
        assert_eq!(running[0].task_id, "unlisted");
    }

    #[test]
    fn terminal_transition_clears_scan_state() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let scheduler = test_scheduler(store);
        let lease = test_lease(&job);
        scheduler
            .failed_scan_watermarks
            .lock()
            .insert((job.job_id.clone(), job.run_id), 1);
        scheduler
            .failed_requeue_cursors
            .lock()
            .insert((job.job_id.clone(), job.run_id), "cursor".to_string());

        scheduler
            .transition(
                &job,
                &lease,
                &[TransferState::Running],
                TransferState::Dispatching,
                "progress",
            )
            .unwrap();
        assert_eq!(
            scheduler.failed_scan_watermarks.lock().len(),
            1,
            "a non-terminal transition must keep the scan state"
        );

        scheduler
            .transition(
                &job,
                &lease,
                &[TransferState::Dispatching],
                TransferState::PartialSuccess,
                "done",
            )
            .unwrap();
        assert!(scheduler.failed_scan_watermarks.lock().is_empty());
        assert!(scheduler.failed_requeue_cursors.lock().is_empty());
    }

    #[test]
    fn failed_scan_watermark_skips_seen_rows_and_picks_new_ones() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let mut old = named_task("old", TransferTaskState::Failed, 0, 0);
        old.updated_at = 10;
        store.insert_tasks(vec![old]).unwrap();
        let scheduler = test_scheduler(store.clone());
        let lease = test_lease(&job);
        let now = LocalTime::mills() as i64;
        scheduler
            .retry_failed_tasks_with_progress(&job, &lease, now)
            .unwrap();

        let mut new = named_task("new", TransferTaskState::Failed, 1, 0);
        new.updated_at = 20;
        store.insert_tasks(vec![new]).unwrap();
        scheduler
            .retry_failed_tasks_with_progress(&job, &lease, now)
            .unwrap();

        let pending = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].task_id, "new");
        assert_eq!(pending[0].retry_count, 1);
    }

    #[tokio::test]
    async fn finalize_retries_partial_failed_task_instead_of_terminal() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store
            .insert_tasks(vec![
                named_task("completed", TransferTaskState::Completed, 10, 0),
                named_task("failed", TransferTaskState::Failed, 10, 0),
            ])
            .unwrap();
        let scheduler = test_scheduler(store.clone());
        scheduler
            .finalize_transfer(&job, &test_lease(&job))
            .await
            .unwrap();

        let current = store.get_transfer(&job.job_id).unwrap().unwrap();
        assert_eq!(current.state, TransferState::Running);
        let pending = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].task_id, "failed");
        assert_eq!(pending[0].retry_count, 1);
    }

    #[tokio::test]
    async fn finalize_requeues_failed_task_beyond_first_page() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let mut tasks: Vec<_> = (0..TASK_SCAN_PAGE)
            .map(|index| {
                named_task(
                    &format!("task-{index:06}"),
                    TransferTaskState::Completed,
                    1,
                    0,
                )
            })
            .collect();
        tasks.push(named_task(
            "zz-failed-with-data",
            TransferTaskState::Failed,
            1,
            0,
        ));
        store.insert_tasks(tasks).unwrap();
        let scheduler = test_scheduler(store.clone());
        // The requeue scan is bounded to one chunk per tick, so the failed
        // task beyond the first chunk is found on a later tick.
        let mut pending = Vec::new();
        for _ in 0..3 {
            scheduler
                .finalize_transfer(&job, &test_lease(&job))
                .await
                .unwrap();
            pending = store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
                .unwrap();
            if !pending.is_empty() {
                break;
            }
        }

        let current = store.get_transfer(&job.job_id).unwrap().unwrap();
        assert_eq!(current.state, TransferState::Running);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].task_id, "zz-failed-with-data");
        assert_eq!(pending[0].retry_count, 1);
    }

    #[tokio::test]
    async fn finalize_summarizes_completed_tasks_beyond_first_page() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let mut tasks: Vec<_> = (0..TASK_SCAN_PAGE)
            .map(|index| {
                named_task(
                    &format!("task-{index:06}"),
                    TransferTaskState::Completed,
                    1,
                    0,
                )
            })
            .collect();
        tasks.push(named_task("zz-failed", TransferTaskState::Failed, 0, 0));
        store.insert_tasks(tasks).unwrap();
        let scheduler = test_scheduler(store.clone());
        // The requeue scan is bounded to one chunk per tick, so the summary
        // beyond the first chunk is reached on a later tick.
        let mut current = job.clone();
        for _ in 0..3 {
            scheduler
                .finalize_transfer(&job, &test_lease(&job))
                .await
                .unwrap();
            current = store.get_transfer(&job.job_id).unwrap().unwrap();
            if current.state != TransferState::Running {
                break;
            }
        }
        assert_eq!(current.state, TransferState::PartialSuccess);
        let completed = format!("{TASK_SCAN_PAGE} file(s) completed");
        assert!(
            current.summary.message.contains(&completed),
            "{}",
            current.summary.message
        );
        assert!(
            current
                .summary
                .message
                .contains("1 transfer task(s) failed"),
            "{}",
            current.summary.message
        );
    }

    #[tokio::test]
    async fn stop_cancels_recoverable_tasks_beyond_first_page() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let tasks = (0..=TASK_SCAN_PAGE)
            .map(|index| {
                named_task(
                    &format!("task-{index:06}"),
                    TransferTaskState::Pending,
                    0,
                    0,
                )
            })
            .collect::<Vec<_>>();
        store.insert_tasks(tasks).unwrap();
        let scheduler = test_scheduler(store.clone());
        scheduler
            .stop_recoverable_tasks(&job, &test_lease(&job), "cancelled")
            .await
            .unwrap();

        let canceled = store
            .list_tasks_by_state(
                &job.job_id,
                job.run_id,
                TransferTaskState::Canceled,
                TASK_SCAN_PAGE + 1,
            )
            .unwrap();
        assert_eq!(canceled.len(), TASK_SCAN_PAGE + 1);
    }

    #[tokio::test]
    async fn failed_task_does_not_cancel_pending_siblings() {
        let store = Arc::new(MemoryTransferStore::new());
        let job = running_job();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store
            .insert_tasks(vec![
                named_task("failed", TransferTaskState::Failed, 0, 0),
                named_task("pending", TransferTaskState::Pending, 0, 0),
            ])
            .unwrap();
        let scheduler = test_scheduler(store.clone());
        scheduler
            .check_running_transfer(job.clone(), test_lease(&job))
            .await
            .unwrap();

        let current = store.get_transfer(&job.job_id).unwrap().unwrap();
        assert!(!current.state.is_terminal());
        assert_eq!(
            store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Failed, 10)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn scheduling_flag_defaults_to_legacy_and_shares_enabled_turns() {
        let mut conf = TransferConf::default();
        let turn = Arc::new(AtomicBool::new(true));
        let other_scheduler = turn.clone();
        assert_eq!(
            next_scheduling_priority(&conf, &turn),
            SchedulingPriority::Legacy
        );
        assert_eq!(
            next_scheduling_priority(&conf, &other_scheduler),
            SchedulingPriority::Legacy
        );
        conf.enable_fair_scheduling = true;
        assert_eq!(
            next_scheduling_priority(&conf, &turn),
            SchedulingPriority::Admission
        );
        assert_eq!(
            next_scheduling_priority(&conf, &other_scheduler),
            SchedulingPriority::Maintenance
        );
        conf.enable_fair_scheduling = false;
        assert_eq!(
            next_scheduling_priority(&conf, &turn),
            SchedulingPriority::Legacy
        );
        conf.enable_fair_scheduling = true;
        assert_eq!(
            next_scheduling_priority(&conf, &turn),
            SchedulingPriority::Admission
        );
    }

    fn generation(stop: Arc<AtomicBool>, completion: &WorkerCompletion) -> SchedulerRun {
        SchedulerRun {
            stop,
            stopped: tokio::sync::Mutex::new(completion.stopped()),
        }
    }

    #[test]
    fn unsupported_kind_requeues_and_excludes_only_that_kind_for_the_session() {
        use crate::transfer::{
            cluster_cache::ClusterSnapshot, ClusterMetadataCache, MemoryTransferStore,
        };
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::{MountInfo, TransferProgress, TransferTaskRecord, WorkerStatus};
        use curvine_net::net::NetUtils;
        use curvine_proto::{SubmitTaskRequest, SubmitTaskResponse};
        use curvine_rpc::handler::{HandlerService, MessageHandler};
        use curvine_rpc::message::{Message, MessageBuilder};
        use curvine_rpc::server::{RpcServer, ServerConf};
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        struct RejectUnsupported;

        impl MessageHandler for RejectUnsupported {
            type Error = FsError;

            fn handle(&self, msg: &Message) -> FsResult<Message> {
                let request: SubmitTaskRequest = msg.parse_header()?;
                Ok(MessageBuilder::success_with_header(
                    msg,
                    SubmitTaskResponse {
                        task_id: request.task_command.len().to_string(),
                        accepted: Some(false),
                        reject_reason: Some("unsupported task kind".to_string()),
                        retryable: Some(false),
                        unsupported_kind: Some(true),
                    },
                )
                .build())
            }
        }

        struct RejectUnsupportedService;

        impl HandlerService for RejectUnsupportedService {
            type Item = RejectUnsupported;

            fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
                RejectUnsupported
            }
        }

        let rt = Arc::new(AsyncRuntime::single());
        let port = NetUtils::hold_available_port();
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 1;
        server_conf.worker_threads = 1;
        let server = RpcServer::with_rt(rt.clone(), server_conf, RejectUnsupportedService);
        let mut listener = server.start();
        rt.block_on(listener.wait_running()).unwrap();

        let conf = ClusterConf::default();
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let worker_address = curvine_model::WorkerAddress {
            worker_id: 7,
            hostname: "127.0.0.1".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            rpc_port: port as u32,
            web_port: 0,
        };
        let mut worker = WorkerInfo::new(worker_address.clone(), 1);
        worker.worker_session_id = "session-a".to_string();
        worker.status = WorkerStatus::Live;
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo::default()],
            workers: vec![worker.clone()],
            updated_at: LocalTime::mills() as i64,
        });

        let store = Arc::new(MemoryTransferStore::new());
        let now = LocalTime::mills() as i64;
        let job = TransferJobRecord {
            job_key: "unsupported-kind-test".to_string(),
            job_id: "unsupported-kind-job".to_string(),
            run_id: 1,
            kind: TransferKind::Export,
            spec_version: 0,
            spec_blob: Vec::new(),
            source_path: "cv://source".to_string(),
            target_path: "file:///target".to_string(),
            command_json: String::new(),
            mount_snapshot_json: serde_json::to_string(&MountInfo::default()).unwrap(),
            secret_ref_json: String::new(),
            cluster_snapshot_version: 1,
            cv_metadata_epoch: None,
            state: TransferState::Dispatching,
            owner: "scheduler".to_string(),
            lease_epoch: 1,
            lease_expire_at: now + 60_000,
            cancel_requested: false,
            summary: TransferProgress::default(),
            client_request_id: "unsupported-kind-request".to_string(),
            submitter: "test".to_string(),
            tenant: "test".to_string(),
            created_at: now,
            updated_at: now,
        };
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store
            .insert_tasks(vec![TransferTaskRecord {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                task_id: "unsupported-kind-task".to_string(),
                attempt_id: 0,
                spec_blob: Vec::new(),
                result_json: String::new(),
                source_path: job.source_path.clone(),
                target_path: job.target_path.clone(),
                worker_id: 0,
                worker_session_id: String::new(),
                source_read_plan_json: String::new(),
                report_target_json: String::new(),
                state: TransferTaskState::Pending,
                progress: TransferProgress::default(),
                retry_count: 0,
                attempt_started_at: 0,
                last_report_at: 0,
                stale_deadline_at: 0,
                updated_at: now,
            }])
            .unwrap();

        let task = store
            .claim_pending_tasks(&job.job_id, job.run_id, 1)
            .unwrap()
            .pop()
            .unwrap();
        let build_payload: TaskPayloadBuilder = Box::new(|_| {
            Ok(SubmitTaskRequest {
                task_type: TransferKind::Export.into(),
                task_command: Vec::new(),
            })
        });
        let accepted = rt
            .block_on(dispatch_prepared(
                store.as_ref(),
                1,
                stream::once(prepare_dispatch(DispatchTaskRequest {
                    factory: factory.clone(),
                    cache: cache.clone(),
                    build_payload: &build_payload,
                    kind: TransferKind::Export,
                    owner: "scheduler".to_string(),
                    lease_epoch: 1,
                    task,
                    worker: worker.clone(),
                    report_endpoints: Vec::new(),
                    task_stale_timeout_ms: 60_000,
                })),
            ))
            .unwrap();
        assert_eq!(accepted, 0);

        let task = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 1)
            .unwrap();
        assert_eq!(task.len(), 1, "unsupported kind must be requeued");

        let mut load_worker = worker.clone();
        load_worker.worker_session_id = "session-a".to_string();
        assert_eq!(
            cache
                .exclude_rejected_kind(vec![load_worker], TransferKind::Load)
                .len(),
            1,
            "another kind must remain dispatchable on the same session"
        );
        assert!(
            cache
                .exclude_rejected_kind(vec![worker.clone()], TransferKind::Export)
                .is_empty(),
            "only the rejected kind must be excluded on the old session"
        );
        worker.worker_session_id = "session-b".to_string();
        assert_eq!(
            cache
                .exclude_rejected_kind(vec![worker.clone()], TransferKind::Export)
                .len(),
            1,
            "a replacement session must allow the rejected kind"
        );

        let mut heartbeat = curvine_proto::WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            transfer_report_target: Some(true),
            transfer_query_task: Some(true),
            transfer_attempt_safe_output: Some(true),
            transfer_source_read_plan: Some(true),
            ..Default::default()
        };
        worker.transfer_capabilities =
            curvine_model::ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
        assert!(worker
            .transfer_capabilities
            .task_types
            .contains(&TransferKind::Export));
        heartbeat.transfer_task_types_explicit = Some(true);
        heartbeat.transfer_task_types = vec![TransferKind::Load.into()];
        worker.transfer_capabilities =
            curvine_model::ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
        let refresh = |worker| {
            cache.set_snapshot_for_test(ClusterSnapshot {
                version: 2,
                mounts: vec![MountInfo::default()],
                workers: vec![worker],
                updated_at: now_ms(),
            })
        };
        refresh(worker.clone());
        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            curvine_config::LoadTransferDefaults::from_job(&conf.job),
        );
        let scheduler = TransferScheduler::new(
            store.clone(),
            planner,
            cache.clone(),
            factory,
            job.owner.clone(),
            Vec::new(),
            conf.transfer,
        );
        let lease = TransferLease {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: job.owner.clone(),
            lease_epoch: job.lease_epoch,
        };
        let pending = store
            .claim_pending_tasks(&job.job_id, job.run_id, 1)
            .unwrap();
        rt.block_on(scheduler.dispatch_pending_tasks(job.clone(), lease.clone()))
            .unwrap();
        assert_eq!(
            store
                .claim_pending_tasks(&job.job_id, job.run_id, 1)
                .unwrap(),
            pending
        );
        let deadline = store
            .get_transfer(&job.job_id)
            .unwrap()
            .unwrap()
            .lease_expire_at;
        assert!(deadline <= now_ms() + duration_ms(SCHEDULER_TICK_INTERVAL));
        worker.transfer_capabilities =
            curvine_model::ProtoUtils::transfer_capabilities_from_heartbeat(
                &curvine_proto::WorkerHeartbeatRequest {
                    transfer_task_types_explicit: None,
                    transfer_task_types: Vec::new(),
                    ..heartbeat
                },
            );
        refresh(worker);
        assert_eq!(
            cache
                .live_workers_for_task(TransferKind::Export)
                .unwrap()
                .len(),
            1
        );
        let renewed = store
            .acquire_runnable_transfer(&job.owner, 60_000, deadline, 1)
            .unwrap()
            .unwrap();
        rt.block_on(scheduler.dispatch_pending_tasks(job.clone(), renewed.clone()))
            .unwrap();
        let attempted = store
            .claim_pending_tasks(&job.job_id, job.run_id, 1)
            .unwrap();
        assert!(
            attempted[0].attempt_id > pending[0].attempt_id,
            "capability refresh must trigger submission"
        );
        // Simulate recovery after the last pending task reached a terminal state.
        let deadline = store
            .get_transfer(&job.job_id)
            .unwrap()
            .unwrap()
            .lease_expire_at;
        let recovered = store
            .acquire_runnable_transfer(&job.owner, 60_000, deadline, 1)
            .unwrap()
            .unwrap();
        assert!(store
            .update_task_state(TransferTaskStateUpdate {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: job.owner.clone(),
                lease_epoch: recovered.lease_epoch,
                task_id: pending[0].task_id.clone(),
                from_states: vec![TransferTaskState::Pending],
                state: TransferTaskState::Completed,
                message: "completed before restart".into(),
                now_ms: now_ms(),
            })
            .unwrap());
        rt.block_on(scheduler.dispatch_pending_tasks(job.clone(), recovered))
            .unwrap();
        assert_eq!(
            store.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Running
        );
    }

    /// A dispatch pass stops after `MAX_DISPATCH_BATCHES_PER_PASS` batches. The
    /// job must then be picked up again one tick later: left in Dispatching it
    /// is stranded behind the lease the pass just renewed, because only Running
    /// and Canceling are re-acquired while a lease is valid.
    #[test]
    fn capped_dispatch_pass_is_reacquired_on_the_next_tick() {
        use crate::transfer::cluster_cache::ClusterSnapshot;
        use curvine_model::{MountInfo, TransferWorkerCapabilities, WorkerAddress};
        use curvine_net::net::{ConnState, NetUtils};
        use curvine_proto::SubmitTaskResponse;
        use curvine_rpc::handler::{HandlerService, MessageHandler};
        use curvine_rpc::message::{Message, MessageBuilder};
        use curvine_rpc::server::{RpcServer, ServerConf};

        /// A worker that accepts every submitted task.
        struct AcceptingWorker;

        impl MessageHandler for AcceptingWorker {
            type Error = FsError;

            fn handle(&self, msg: &Message) -> FsResult<Message> {
                Ok(MessageBuilder::success_with_header(
                    msg,
                    SubmitTaskResponse {
                        accepted: Some(true),
                        ..Default::default()
                    },
                )
                .build())
            }
        }

        impl HandlerService for AcceptingWorker {
            type Item = Self;

            fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
                AcceptingWorker
            }
        }

        let rt = Arc::new(AsyncRuntime::single());
        let port = NetUtils::hold_available_port();
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 1;
        server_conf.worker_threads = 1;
        let mut listener = RpcServer::with_rt(rt.clone(), server_conf, AcceptingWorker).start();
        rt.block_on(listener.wait_running()).unwrap();

        let mut conf = ClusterConf::default();
        // ClusterConf::default() is not parsed through validate(), so both
        // durations are zero; use the parsed defaults. The lease has to outlive
        // a tick for a stranded job to show, and a zero stale timeout would
        // turn the dispatched tasks stale on the second pass.
        conf.transfer.lease_timeout = Duration::from_secs(120);
        conf.transfer.task_stale_timeout = Duration::from_secs(60);
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let mut worker = WorkerInfo::new(
            WorkerAddress {
                worker_id: 7,
                hostname: "127.0.0.1".to_string(),
                ip_addr: "127.0.0.1".to_string(),
                rpc_port: port as u32,
                web_port: 0,
            },
            1,
        );
        worker.worker_session_id = "accepting-worker".to_string();
        worker.transfer_capabilities =
            TransferWorkerCapabilities::with_task_types(vec![TransferKind::Load]);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo::default()],
            workers: vec![worker],
            updated_at: now_ms(),
        });

        let store = Arc::new(MemoryTransferStore::new());
        let mut job = running_job();
        job.mount_snapshot_json = serde_json::to_string(&MountInfo::default()).unwrap();
        // A tick only re-acquires an owned job that was last updated before it.
        job.updated_at -= 1_000;
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            LoadTransferDefaults::from_job(&conf.job),
        );
        let scheduler = TransferScheduler::new(
            store.clone(),
            planner,
            cache,
            factory,
            job.owner.clone(),
            Vec::new(),
            conf.transfer,
        );
        // One task more than a single pass may claim.
        let one_pass = MAX_DISPATCH_BATCHES_PER_PASS * scheduler.conf.planning_batch_size();
        store
            .insert_tasks(
                (0..=one_pass)
                    .map(|index| {
                        named_task(
                            &format!("task-{index:05}"),
                            TransferTaskState::Pending,
                            0,
                            0,
                        )
                    })
                    .collect(),
            )
            .unwrap();
        let running_and_pending = || {
            let counts = store.task_summary(&job.job_id, job.run_id).unwrap().counts;
            (counts.running, counts.pending)
        };

        rt.block_on(scheduler.run_once()).unwrap();
        assert_eq!(
            running_and_pending(),
            (one_pass as u64, 1),
            "one pass must stop at the batch cap"
        );

        // The worker loop sleeps one tick between two passes.
        std::thread::sleep(SCHEDULER_TICK_INTERVAL);
        rt.block_on(scheduler.run_once()).unwrap();
        assert_eq!(
            running_and_pending(),
            (one_pass as u64 + 1, 0),
            "the next tick must re-acquire the job and dispatch the rest"
        );
        assert_eq!(
            store.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Running
        );
    }

    /// A Running job with Pending tasks and four live workers that share one
    /// RPC endpoint. The endpoint either accepts every submit or rejects it
    /// for lack of queue room.
    struct DispatchFixture {
        rt: Arc<AsyncRuntime>,
        scheduler: TransferScheduler<MemoryTransferStore>,
        store: Arc<MemoryTransferStore>,
        job: TransferJobRecord,
        workers: Vec<WorkerInfo>,
        _listener: curvine_rpc::server::ServerStateListener,
    }

    fn dispatch_fixture(tasks: usize, accept: bool) -> DispatchFixture {
        use crate::transfer::cluster_cache::ClusterSnapshot;
        use curvine_model::{MountInfo, WorkerStatus};
        use curvine_net::net::NetUtils;
        use curvine_proto::{SubmitTaskRequest, SubmitTaskResponse};
        use curvine_rpc::handler::{HandlerService, MessageHandler};
        use curvine_rpc::message::{Message, MessageBuilder};
        use curvine_rpc::server::{RpcServer, ServerConf};

        struct Worker(bool);

        impl MessageHandler for Worker {
            type Error = FsError;

            fn handle(&self, msg: &Message) -> FsResult<Message> {
                let _: SubmitTaskRequest = msg.parse_header()?;
                Ok(MessageBuilder::success_with_header(
                    msg,
                    SubmitTaskResponse {
                        task_id: String::new(),
                        accepted: Some(self.0),
                        reject_reason: (!self.0).then(|| "queue full".to_string()),
                        retryable: Some(!self.0),
                        unsupported_kind: None,
                    },
                )
                .build())
            }
        }

        struct WorkerService(bool);

        impl HandlerService for WorkerService {
            type Item = Worker;

            fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
                Worker(self.0)
            }
        }

        let rt = Arc::new(AsyncRuntime::single());
        let port = NetUtils::hold_available_port();
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 1;
        server_conf.worker_threads = 1;
        let service = WorkerService(accept);
        let mut listener = RpcServer::with_rt(rt.clone(), server_conf, service).start();
        rt.block_on(listener.wait_running()).unwrap();

        let mut conf = ClusterConf::default();
        conf.transfer.lease_timeout = Duration::from_secs(30);
        conf.transfer.task_stale_timeout = Duration::from_secs(60);
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let capabilities = curvine_model::ProtoUtils::transfer_capabilities_from_heartbeat(
            &curvine_proto::WorkerHeartbeatRequest {
                transfer_task_submit: Some(true),
                transfer_report_target: Some(true),
                transfer_query_task: Some(true),
                transfer_attempt_safe_output: Some(true),
                transfer_source_read_plan: Some(true),
                ..Default::default()
            },
        );
        let workers: Vec<_> = (11..15)
            .map(|worker_id| {
                let mut worker = WorkerInfo::new(
                    curvine_model::WorkerAddress {
                        worker_id,
                        hostname: "127.0.0.1".to_string(),
                        ip_addr: "127.0.0.1".to_string(),
                        rpc_port: port as u32,
                        web_port: 0,
                    },
                    1,
                );
                worker.worker_session_id = format!("session-{worker_id}");
                worker.status = WorkerStatus::Live;
                worker.transfer_capabilities = capabilities.clone();
                worker
            })
            .collect();
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo::default()],
            workers,
            updated_at: now_ms(),
        });
        let workers = cache.live_workers_for_task(TransferKind::Export).unwrap();
        assert_eq!(workers.len(), 4);

        let store = Arc::new(MemoryTransferStore::new());
        let job = TransferJobRecord {
            kind: TransferKind::Export,
            source_path: "cv://source".to_string(),
            target_path: "file:///target".to_string(),
            mount_snapshot_json: serde_json::to_string(&MountInfo::default()).unwrap(),
            ..running_job()
        };
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store
            .insert_tasks(
                (0..tasks)
                    .map(|index| TransferTaskRecord {
                        attempt_id: 0,
                        // Distinct times fix the claim order.
                        updated_at: job.updated_at + index as i64,
                        ..named_task(
                            &format!("task-{index:02}"),
                            TransferTaskState::Pending,
                            0,
                            0,
                        )
                    })
                    .collect(),
            )
            .unwrap();

        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            LoadTransferDefaults::from_job(&conf.job),
        );
        let scheduler = TransferScheduler::new(
            store.clone(),
            planner,
            cache,
            factory,
            job.owner.clone(),
            Vec::new(),
            conf.transfer,
        );
        DispatchFixture {
            rt,
            scheduler,
            store,
            job,
            workers,
            _listener: listener,
        }
    }

    #[test]
    fn batched_attempt_start_keeps_each_task_on_its_own_worker() {
        const TASKS: usize = 11;
        const FINISHED: usize = 5;
        let fixture = dispatch_fixture(TASKS, true);
        let (store, job) = (&fixture.store, &fixture.job);
        let claimed = store
            .claim_pending_tasks(&job.job_id, job.run_id, TASKS)
            .unwrap();
        assert_eq!(claimed.len(), TASKS);
        // One claimed task finishes before the batch starts, so its attempt
        // start fails in the middle of the batch.
        assert!(store
            .update_task_state(TransferTaskStateUpdate {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: job.owner.clone(),
                lease_epoch: job.lease_epoch,
                task_id: claimed[FINISHED].task_id.clone(),
                from_states: vec![TransferTaskState::Pending],
                state: TransferTaskState::Completed,
                message: "finished elsewhere".into(),
                now_ms: now_ms(),
            })
            .unwrap());

        let accepted = fixture
            .rt
            .block_on(fixture.scheduler.dispatch_batch(
                job,
                &test_lease(job),
                claimed.clone(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(accepted, TASKS - 1);

        let stored = store.list_transfer_tasks(&job.job_id, job.run_id).unwrap();
        let mut per_worker = HashMap::new();
        for (position, task) in claimed.iter().enumerate() {
            let stored = stored
                .iter()
                .find(|stored| stored.task_id == task.task_id)
                .unwrap();
            if position == FINISHED {
                assert_eq!(stored.state, TransferTaskState::Completed);
                assert_eq!(stored.worker_id, 0);
                continue;
            }
            // Per-task dispatch gives the n-th claimed task the n-th turn of
            // the round robin, whether or not earlier tasks started.
            let worker = &fixture.workers[position % fixture.workers.len()];
            assert_eq!(stored.state, TransferTaskState::Running);
            assert_eq!(
                (stored.worker_id, stored.worker_session_id.as_str()),
                (worker.worker_id(), worker.worker_session_id.as_str()),
                "task at claim position {position}"
            );
            *per_worker.entry(stored.worker_id).or_insert(0usize) += 1;
        }
        let counts: Vec<_> = fixture
            .workers
            .iter()
            .map(|worker| per_worker[&worker.worker_id()])
            .collect();
        assert_eq!(counts, [3, 2, 3, 2]);
    }

    #[test]
    fn a_failed_dispatch_still_settles_the_attempts_it_started() {
        const TASKS: usize = 4;
        // Every submit is rejected, so a settled attempt is back to Pending
        // while an abandoned one would stay Running.
        let fixture = dispatch_fixture(TASKS, false);
        let (store, job, scheduler) = (&fixture.store, &fixture.job, &fixture.scheduler);
        let lease = test_lease(job);
        let build_payload = scheduler.planner.prepare_task_payload(job).unwrap();
        let claimed = store
            .claim_pending_tasks(&job.job_id, job.run_id, TASKS)
            .unwrap();
        let ready: Vec<_> = claimed
            .into_iter()
            .zip(&fixture.workers)
            .map(|(task, worker)| {
                fixture.rt.block_on(prepare_dispatch(DispatchTaskRequest {
                    factory: scheduler.factory.clone(),
                    cache: scheduler.cache.clone(),
                    build_payload: &build_payload,
                    kind: job.kind,
                    owner: lease.owner.clone(),
                    lease_epoch: lease.lease_epoch,
                    task,
                    worker: worker.clone(),
                    report_endpoints: Vec::new(),
                    task_stale_timeout_ms: 60_000,
                }))
            })
            .collect();
        assert!(ready.iter().all(|task| matches!(task, Ok(Some(_)))));
        // The failing task becomes ready one poll after the others, so the
        // others form a chunk whose attempts are committed before the failure.
        let mut polled = false;
        let failing = future::poll_fn(move |cx| {
            if polled {
                return std::task::Poll::Ready(Err(FsError::common("payload cannot be built")));
            }
            polled = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        });
        let prepared = stream::iter(ready).chain(stream::once(failing));

        let dispatched =
            fixture
                .rt
                .block_on(dispatch_prepared(store.as_ref(), 2 * TASKS, prepared));

        let err = dispatched.unwrap_err();
        assert!(err.to_string().contains("payload cannot be built"));
        let tasks = store.list_transfer_tasks(&job.job_id, job.run_id).unwrap();
        assert_eq!(tasks.len(), TASKS);
        for task in tasks {
            assert_eq!(task.attempt_id, 1, "{} started", task.task_id);
            assert_eq!(
                task.state,
                TransferTaskState::Pending,
                "{} was submitted and its rejection settled",
                task.task_id
            );
        }
    }

    #[tokio::test]
    async fn generation_is_not_complete_until_every_worker_exits() {
        let completion = WorkerCompletion::new(2);
        let run = generation(Arc::new(AtomicBool::new(false)), &completion);

        completion.worker_exited();
        assert!(!run.wait_stopped(Duration::from_millis(30)).await);

        completion.worker_exited();
        assert!(run.wait_stopped(Duration::from_millis(30)).await);
    }

    #[tokio::test]
    async fn generation_wait_is_woken_by_the_last_worker() {
        let completion = WorkerCompletion::new(1);
        let run = Arc::new(generation(Arc::new(AtomicBool::new(false)), &completion));
        let waiter = run.clone();
        let waiting =
            tokio::spawn(async move { waiter.wait_stopped(Duration::from_secs(5)).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        completion.worker_exited();

        assert!(waiting.await.expect("waiter task panicked"));
    }

    #[tokio::test]
    async fn requesting_stop_sets_the_shared_flag() {
        let stop = Arc::new(AtomicBool::new(false));
        let completion = WorkerCompletion::new(1);
        let run = generation(stop.clone(), &completion);

        run.request_stop();

        assert!(stop.load(Ordering::Relaxed));
        // The worker loop has not reported its exit yet, so the generation is
        // still not observed as drained.
        assert!(!run.wait_stopped(Duration::from_millis(30)).await);
    }

    #[test]
    fn canceled_or_non_planning_jobs_stop_the_planner() {
        assert!(planning_should_continue(TransferState::Planning, false));
        assert!(!planning_should_continue(TransferState::Planning, true));
        assert!(!planning_should_continue(TransferState::Canceling, false));
        assert!(!planning_should_continue(TransferState::Running, false));
    }

    #[test]
    fn blocked_batch_store_allows_lease_renewal_and_shutdown_drains_both_loops() {
        use tokio::sync::{oneshot, Notify};

        let scheduler = test_scheduler(Arc::new(MemoryTransferStore::new()));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            for release_maintenance_first in [true, false] {
                let stop = Arc::new(AtomicBool::new(false));
                let preparing = Arc::new(Notify::new());
                let blocked = Arc::new(Notify::new());
                let renewed = Arc::new(Notify::new());
                let (release_store, store_gate) = crossbeam::channel::bounded(1);
                let release_dispatch = Arc::new(Notify::new());
                let (maintenance_done, mut maintenance_exit) = oneshot::channel();
                let (dispatch_done, mut dispatch_exit) = oneshot::channel();
                let deadline = Duration::from_secs(5);

                let maintenance = {
                    let (stop, preparing, blocked) =
                        (stop.clone(), preparing.clone(), blocked.clone());
                    let scheduler = scheduler.clone();
                    async move {
                        run_batch_loop(&stop, || async {
                            preparing.notified().await;
                            scheduler.store_call(|| {
                                blocked.notify_one();
                                store_gate
                                    .recv_timeout(deadline)
                                    .expect("store call never released");
                                Ok(true)
                            })
                        })
                        .await;
                        maintenance_done.send(()).unwrap();
                    }
                };
                let dispatch = {
                    let (stop, renewed) = (stop.clone(), renewed.clone());
                    let dispatch_gate = release_dispatch.clone();
                    async move {
                        run_batch_loop(&stop, || async {
                            preparing.notify_one();
                            blocked.notified().await;
                            let prepare = async {
                                dispatch_gate.notified().await;
                                Ok(Some(()))
                            };
                            prepare_with_lease(prepare, Duration::from_millis(30), || {
                                renewed.notify_one();
                                Ok(true)
                            })
                            .await?;
                            Ok(true)
                        })
                        .await;
                        dispatch_done.send(()).unwrap();
                    }
                };
                let mut run = tokio::spawn(run_batch_loops(maintenance, dispatch));
                tokio::time::timeout(deadline, renewed.notified())
                    .await
                    .expect("blocked store stalled lease renewal");
                stop.store(true, Ordering::Relaxed);
                if release_maintenance_first {
                    release_store.send(()).unwrap();
                    tokio::time::timeout(deadline, &mut maintenance_exit)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(tokio::time::timeout(Duration::from_millis(30), &mut run)
                        .await
                        .is_err());
                    release_dispatch.notify_one();
                } else {
                    release_dispatch.notify_one();
                    tokio::time::timeout(deadline, &mut dispatch_exit)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(tokio::time::timeout(Duration::from_millis(30), &mut run)
                        .await
                        .is_err());
                    release_store.send(()).unwrap();
                }
                tokio::time::timeout(deadline, run).await.unwrap().unwrap();
            }
        });
    }

    #[test]
    fn blocked_file_allows_sibling_to_renew_preparation_lease() {
        use futures::FutureExt;
        use tokio::sync::oneshot;

        let scheduler = test_scheduler(Arc::new(MemoryTransferStore::new()));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let lease = Duration::from_millis(300);
            let deadline = Duration::from_secs(5);
            let (preparing, started) = oneshot::channel();
            let (blocked, entered) = oneshot::channel();
            let (release, gate) = crossbeam::channel::bounded(1);
            let (renewed, mut renewals) = tokio::sync::mpsc::unbounded_channel();
            let (finish, finished) = oneshot::channel();

            let sibling = scheduler.clone();
            let file_b = async move {
                let prepare = async {
                    preparing.send(()).unwrap();
                    finished.await.unwrap();
                    Ok(Some(()))
                };
                prepare_with_lease(prepare, lease, || {
                    sibling.store_call(|| {
                        renewed.send(tokio::time::Instant::now()).unwrap();
                        Ok(true)
                    })
                })
                .await?;
                Ok(())
            };
            let blocking = scheduler.clone();
            let file_a = async move {
                started.await.unwrap();
                blocking.store_call(|| {
                    blocked.send(tokio::time::Instant::now()).unwrap();
                    gate.recv_timeout(deadline)
                        .expect("file A was never released");
                    Ok(())
                })
            };
            let files = [file_b.left_future(), file_a.right_future()];
            let dispatch = tokio::spawn(run_claimed_files(files.into_iter()));
            let blocked_at = tokio::time::timeout(deadline, entered)
                .await
                .unwrap()
                .unwrap();
            // Keep A blocked beyond the initial lease. Observe renewals on both
            // sides of that deadline before allowing A's store call to return.
            tokio::time::timeout(deadline, async {
                let mut renewed_before_expiry = false;
                while let Some(at) = renewals.recv().await {
                    if at < blocked_at {
                        continue;
                    }
                    if at >= blocked_at + lease {
                        assert!(renewed_before_expiry, "file B missed its first renewal");
                        return;
                    }
                    renewed_before_expiry = true;
                }
                panic!("file B stopped renewing while file A was blocked");
            })
            .await
            .expect("file A stalled file B's lease renewal");
            release.send(()).unwrap();
            finish.send(()).unwrap();
            tokio::time::timeout(deadline, dispatch)
                .await
                .unwrap()
                .unwrap();
        });
    }

    #[tokio::test]
    async fn slow_batch_preparation_renews_and_stops_on_lost_ownership() {
        // The planner can finish only after its lease has been renewed twice.
        let (tx, mut rx) = tokio::sync::watch::channel(0);
        let prepare = async {
            rx.wait_for(|count| *count >= 2).await.unwrap();
            Ok(Some(42))
        };
        let lease = Duration::from_millis(30);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            prepare_with_lease(prepare, lease, || {
                tx.send_modify(|count| *count += 1);
                Ok(true)
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, Some(42));
        let lost = tokio::time::timeout(
            Duration::from_secs(2),
            prepare_with_lease::<i32>(std::future::pending(), lease, || Ok(false)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(lost.is_none());
    }

    #[test]
    fn subsecond_leases_renew_before_they_expire() {
        assert_eq!(
            planning_renew_interval(Duration::from_millis(500)),
            Duration::from_millis(166)
        );
        assert_eq!(
            planning_renew_interval(Duration::from_millis(2)),
            Duration::from_millis(1)
        );
        assert_eq!(
            planning_renew_interval(Duration::from_secs(120)),
            Duration::from_secs(40)
        );
    }

    fn planning_update(job_id: &str) -> TransferPlanningProgress {
        TransferPlanningProgress {
            job_id: job_id.to_string(),
            run_id: 1,
            owner: "test-owner".to_string(),
            lease_epoch: 1,
            discovered_files: 7,
            discovered_size: 7 * 1024,
            now_ms: now_ms(),
        }
    }

    // A single-worker runtime is the point: a persist that blocks the caller
    // thread holds the only worker, so the ticker cannot advance at all. The
    // store sleep is a plain thread sleep, exactly what the synchronous
    // drivers do on a slow round trip.
    #[tokio::test(flavor = "current_thread")]
    async fn planning_progress_persist_does_not_block_the_runtime() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(planning_update("job-1")).unwrap();
        drop(tx);

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker = {
            let ticks = ticks.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    ticks.fetch_add(1, Ordering::SeqCst);
                }
            })
        };

        drain_planning_progress(rx, |update| {
            std::thread::sleep(Duration::from_millis(300));
            assert_eq!(update.job_id, "job-1");
            Ok(true)
        })
        .await;

        let ticks_during = ticks.load(Ordering::SeqCst);
        ticker.abort();
        assert!(
            ticks_during >= 10,
            "the runtime advanced only {ticks_during} ticks while a 300 ms persist ran"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn persist_planned_writes_more_than_one_batch() {
        let store = Arc::new(MemoryTransferStore::new());
        let mut job = running_job();
        job.state = TransferState::Planning;
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let scheduler = test_scheduler(store.clone());
        let lease = test_lease(&job);
        let task_count = PLAN_PERSIST_BATCH + 1;
        let tasks = (0..task_count)
            .map(|index| named_task(&format!("task-{index}"), TransferTaskState::Pending, 0, 0))
            .collect();

        assert!(scheduler
            .persist_planned(TransferPlannedTasks {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: lease.owner.clone(),
                lease_epoch: lease.lease_epoch,
                tasks,
                total_files: task_count as u64,
                total_size: 0,
                skipped_files: 0,
                skipped_size: 0,
                message: "planned".into(),
                now_ms: LocalTime::mills() as i64,
            })
            .unwrap());

        assert_eq!(
            store
                .list_transfer_tasks(&job.job_id, job.run_id)
                .unwrap()
                .len(),
            task_count
        );
        assert_eq!(
            store.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Dispatching
        );
    }

    /// The budget decides how many tasks of a batch are dispatched; the rest
    /// stay Pending. A task the worker refuses gives its bytes back.
    #[test]
    fn the_cluster_budget_gates_dispatch_and_refunds_refused_tasks() {
        use crate::concurrency::{ConcurrencyController, ControllerConf, WorkerUsage};
        use crate::transfer::cluster_cache::ClusterSnapshot;
        use curvine_model::{FileStatus, MountInfo, TransferSourcePlan, WorkerStatus};
        use curvine_net::net::NetUtils;
        use curvine_proto::{SubmitTaskRequest, SubmitTaskResponse};
        use curvine_rpc::handler::{HandlerService, MessageHandler};
        use curvine_rpc::message::{Message, MessageBuilder};
        use curvine_rpc::server::{RpcServer, ServerConf};
        use curvine_runtime::runtime::RpcRuntime;

        /// A worker that takes every task, or refuses every task as "queue full".
        struct FakeWorker(Arc<AtomicBool>);

        impl MessageHandler for FakeWorker {
            type Error = FsError;

            fn handle(&self, msg: &Message) -> FsResult<Message> {
                let _: SubmitTaskRequest = msg.parse_header()?;
                let refuse = self.0.load(Ordering::Relaxed);
                Ok(MessageBuilder::success_with_header(
                    msg,
                    SubmitTaskResponse {
                        task_id: String::new(),
                        accepted: Some(!refuse),
                        reject_reason: refuse.then(|| "queue full".to_string()),
                        retryable: Some(refuse),
                        unsupported_kind: None,
                    },
                )
                .build())
            }
        }

        struct FakeWorkerService(Arc<AtomicBool>);

        impl HandlerService for FakeWorkerService {
            type Item = FakeWorker;

            fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
                FakeWorker(self.0.clone())
            }
        }

        let refuse = Arc::new(AtomicBool::new(false));
        let rt = Arc::new(AsyncRuntime::single());
        let port = NetUtils::hold_available_port();
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 1;
        server_conf.worker_threads = 1;
        let server = RpcServer::with_rt(rt.clone(), server_conf, FakeWorkerService(refuse.clone()));
        let mut listener = server.start();
        rt.block_on(listener.wait_running()).unwrap();

        let mut conf = ClusterConf::default();
        conf.transfer.lease_timeout = Duration::from_secs(30);
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::new(fs.clone());
        let heartbeat = curvine_proto::WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            transfer_report_target: Some(true),
            transfer_query_task: Some(true),
            transfer_attempt_safe_output: Some(true),
            transfer_source_read_plan: Some(true),
            ..Default::default()
        };
        let workers: Vec<WorkerInfo> = [7u32, 8]
            .into_iter()
            .map(|worker_id| {
                let mut worker = WorkerInfo::new(
                    curvine_model::WorkerAddress {
                        worker_id,
                        hostname: "127.0.0.1".to_string(),
                        ip_addr: "127.0.0.1".to_string(),
                        rpc_port: port as u32,
                        web_port: 0,
                    },
                    1,
                );
                worker.worker_session_id = format!("session-{worker_id}");
                worker.status = WorkerStatus::Live;
                worker.transfer_capabilities =
                    curvine_model::ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
                worker
                    .transfer_capabilities
                    .task_types
                    .push(TransferKind::Resync);
                worker
            })
            .collect();
        let mount = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://bucket".to_string(),
            ..Default::default()
        };
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![mount.clone()],
            workers: workers.clone(),
            updated_at: LocalTime::mills() as i64,
        });

        let store = Arc::new(MemoryTransferStore::new());
        let now = LocalTime::mills() as i64;
        let job = TransferJobRecord {
            job_key: "budget-test".to_string(),
            job_id: "budget-job".to_string(),
            run_id: 1,
            kind: TransferKind::Load,
            spec_version: 0,
            spec_blob: Vec::new(),
            source_path: "s3://bucket/data".to_string(),
            target_path: "cv://mnt/data".to_string(),
            command_json: String::new(),
            mount_snapshot_json: serde_json::to_string(&mount).unwrap(),
            secret_ref_json: String::new(),
            cluster_snapshot_version: 1,
            cv_metadata_epoch: None,
            state: TransferState::Dispatching,
            owner: "scheduler".to_string(),
            lease_epoch: 1,
            lease_expire_at: now + 60_000,
            cancel_requested: false,
            summary: TransferProgress::default(),
            client_request_id: "budget-request".to_string(),
            submitter: "test".to_string(),
            tenant: "test".to_string(),
            created_at: now,
            updated_at: now,
        };
        store.create_or_get_by_request_id(job.clone()).unwrap();
        // Ten large objects: each task costs its whole read pipeline.
        let plan = serde_json::to_string(&TransferSourcePlan {
            source: FileStatus {
                len: 64 * 1024 * 1024 * 1024,
                ..Default::default()
            },
            blocks: None,
        })
        .unwrap();
        store
            .insert_tasks(
                (0..10)
                    .map(|index| TransferTaskRecord {
                        job_id: job.job_id.clone(),
                        run_id: job.run_id,
                        task_id: format!("task-{index}"),
                        attempt_id: 0,
                        spec_blob: Vec::new(),
                        result_json: String::new(),
                        source_path: format!("s3://bucket/data/{index}"),
                        target_path: format!("cv://mnt/data/{index}"),
                        worker_id: 0,
                        worker_session_id: String::new(),
                        source_read_plan_json: plan.clone(),
                        report_target_json: String::new(),
                        state: TransferTaskState::Pending,
                        progress: TransferProgress::default(),
                        retry_count: 0,
                        attempt_started_at: 0,
                        last_report_at: 0,
                        stale_deadline_at: 0,
                        updated_at: now,
                    })
                    .collect(),
            )
            .unwrap();

        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            100,
            1,
            LoadTransferDefaults::from_job(&conf.job),
        );
        let pending = || {
            store
                .claim_pending_tasks(&job.job_id, job.run_id, 100)
                .unwrap()
        };
        let price = planner.prepare_task_pricer(&job).unwrap().unwrap()(&pending()[0])
            .expect("a load from s3 crosses the egress");
        assert!(price.bytes > 0 && price.streams > 0);

        // Two workers in the ledger.
        let controller_with = |min_bytes: i64| {
            let controller = Arc::new(ConcurrencyController::new(
                ControllerConf {
                    min_bytes,
                    max_bytes: 100 * price.bytes,
                    ..ControllerConf::default()
                },
                "controller",
                Instant::now(),
            ));
            for worker in &workers {
                controller.sync(
                    WorkerUsage {
                        worker_id: worker.worker_id(),
                        session: worker.worker_session_id.clone(),
                        seq: 1,
                        ..WorkerUsage::default()
                    },
                    Instant::now(),
                );
            }
            controller
        };
        // A budget of exactly three tasks.
        let new_controller = || controller_with(3 * price.bytes);
        let lease = test_lease(&job);
        let scheduler_with = |controller: &Arc<ConcurrencyController>| {
            TransferScheduler::new(
                store.clone(),
                planner.clone(),
                cache.clone(),
                factory.clone(),
                "scheduler".to_string(),
                Vec::new(),
                conf.transfer.clone(),
            )
            .with_concurrency(Some(controller.clone()))
        };

        // Refused by every worker: nothing starts and the budget is whole again.
        refuse.store(true, Ordering::Relaxed);
        let controller = new_controller();
        let scheduler = scheduler_with(&controller);
        let started = rt
            .block_on(scheduler.dispatch_batch(
                &job,
                &lease,
                pending(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(started, 0);
        assert_eq!(pending().len(), 10);
        assert_eq!(controller.headroom_bytes(Instant::now()), 3 * price.bytes);

        // Another job is waiting for the budget too: this one takes its half
        // of the headroom, rounded to at least one task, and leaves the rest.
        // A job that is not waiting for the budget takes no share.
        refuse.store(false, Ordering::Relaxed);
        let controller = new_controller();
        let scheduler = scheduler_with(&controller);
        scheduler
            .budget_waiters
            .lock()
            .since
            .insert("another-job".to_string(), Instant::now());
        let started = rt
            .block_on(scheduler.dispatch_batch(
                &job,
                &lease,
                pending(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(started, 1);
        assert_eq!(pending().len(), 9);
        assert_eq!(controller.headroom_bytes(Instant::now()), 2 * price.bytes);
        assert!(scheduler
            .budget_waiters
            .lock()
            .since
            .contains_key(&job.job_id));

        // Alone: three tasks fit the budget, the rest stay Pending, and the
        // next batch is held back whole.
        let controller = new_controller();
        let scheduler = scheduler_with(&controller);
        let mut pass = DispatchPass::default();
        let started = rt
            .block_on(scheduler.dispatch_batch(&job, &lease, pending(), &mut pass))
            .unwrap();
        assert_eq!(started, 3);
        assert_eq!(pending().len(), 6);
        assert_eq!(controller.headroom_bytes(Instant::now()), 0);
        let started = rt
            .block_on(scheduler.dispatch_batch(&job, &lease, pending(), &mut pass))
            .unwrap();
        assert_eq!(started, 0);
        assert_eq!(pending().len(), 6);

        // Without a controller the same batch goes out whole.
        let unmanaged = TransferScheduler::new(
            store.clone(),
            planner.clone(),
            cache.clone(),
            factory.clone(),
            "scheduler".to_string(),
            Vec::new(),
            conf.transfer.clone(),
        );
        let started = rt
            .block_on(unmanaged.dispatch_batch(
                &job,
                &lease,
                pending(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(started, 6);
        assert!(pending().is_empty());

        // A resync that loads the entries it creates: those tasks are priced
        // like a load, the metadata tasks next to them are not priced at all.
        let mut resync = job.clone();
        resync.job_key = "budget-resync".to_string();
        resync.job_id = "budget-resync-job".to_string();
        resync.client_request_id = "budget-resync-request".to_string();
        resync.kind = TransferKind::Resync;
        resync.source_path = "s3://bucket/tree".to_string();
        resync.target_path = "cv://mnt/tree".to_string();
        resync.command_json = serde_json::to_string(
            &curvine_model::TransferCommand::resync(
                resync.source_path.clone(),
                resync.target_path.clone(),
                false,
                "test",
            )
            .with_load(true),
        )
        .unwrap();
        store.create_or_get_by_request_id(resync.clone()).unwrap();
        let resync_plan = |load| {
            serde_json::to_string(&curvine_model::ResyncTaskPlan {
                ufs: FileStatus {
                    len: 64 * 1024 * 1024 * 1024,
                    ..Default::default()
                },
                cv: None,
                refuse: None,
                load,
            })
            .unwrap()
        };
        // The loading tasks come first, so a stopped budget meets them first.
        store
            .insert_tasks(
                [true, true, false, false]
                    .into_iter()
                    .enumerate()
                    .map(|(index, load)| TransferTaskRecord {
                        job_id: resync.job_id.clone(),
                        run_id: resync.run_id,
                        task_id: format!("resync-{index}"),
                        attempt_id: 0,
                        spec_blob: Vec::new(),
                        result_json: String::new(),
                        source_path: format!("s3://bucket/tree/{index}"),
                        target_path: format!("cv://mnt/tree/{index}"),
                        worker_id: 0,
                        worker_session_id: String::new(),
                        source_read_plan_json: resync_plan(load),
                        report_target_json: String::new(),
                        state: TransferTaskState::Pending,
                        progress: TransferProgress::default(),
                        retry_count: 0,
                        attempt_started_at: 0,
                        last_report_at: 0,
                        stale_deadline_at: 0,
                        updated_at: now,
                    })
                    .collect(),
            )
            .unwrap();
        let resync_pending = || {
            store
                .claim_pending_tasks(&resync.job_id, resync.run_id, 100)
                .unwrap()
        };
        let resync_pricer = planner.prepare_task_pricer(&resync).unwrap().unwrap();
        let prices: Vec<_> = resync_pending().iter().map(&resync_pricer).collect();
        let load_price = prices[0].expect("a loading resync task crosses the egress");
        assert_eq!(prices[1], Some(load_price));
        assert_eq!(&prices[2..], &[None, None]);

        // The worker decides from the payload it receives, and must reach the
        // same verdict and the same price for every task.
        let build_payload = planner.prepare_task_payload(&resync).unwrap();
        for (task, price) in resync_pending().iter().zip(&prices) {
            let request = build_payload(&crate::transfer::TaskDispatchContext {
                task,
                worker: &workers[0],
                attempt_id: 1,
                now_ms: now,
                report_endpoints: &[],
            })
            .unwrap();
            let received: curvine_model::TransferTaskInfo =
                curvine_runtime::common::SerdeUtils::deserialize(&request.task_command).unwrap();
            let on_worker = (crate::worker::task::ResyncPlugin::loads_data(&received)
                && crate::concurrency::task_uses_egress(&received))
            .then(|| crate::concurrency::task_price(&received));
            assert_eq!(on_worker, *price, "task {}", task.task_id);
        }

        // Without `--load` the job has nothing to price.
        let mut plain = resync.clone();
        plain.command_json = serde_json::to_string(&curvine_model::TransferCommand::resync(
            resync.source_path.clone(),
            resync.target_path.clone(),
            false,
            "test",
        ))
        .unwrap();
        assert!(planner.prepare_task_pricer(&plain).unwrap().is_none());

        // Paused, the budget holds the loading tasks; the metadata tasks
        // behind them still go out.
        let resync_lease = test_lease(&resync);
        let controller = controller_with(2 * load_price.bytes);
        controller
            .update_limits(
                crate::concurrency::LimitsUpdate {
                    paused: Some(true),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        let scheduler = scheduler_with(&controller);
        let started = rt
            .block_on(scheduler.dispatch_batch(
                &resync,
                &resync_lease,
                resync_pending(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(started, 2);
        let held: Vec<_> = resync_pending()
            .into_iter()
            .map(|task| task.task_id)
            .collect();
        assert_eq!(held, ["resync-0", "resync-1"]);
        assert_eq!(
            controller.headroom_bytes(Instant::now()),
            2 * load_price.bytes
        );

        // Resumed, they are charged to the budget like any load.
        controller
            .update_limits(
                crate::concurrency::LimitsUpdate {
                    paused: Some(false),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        let started = rt
            .block_on(scheduler.dispatch_batch(
                &resync,
                &resync_lease,
                resync_pending(),
                &mut DispatchPass::default(),
            ))
            .unwrap();
        assert_eq!(started, 2);
        assert_eq!(controller.headroom_bytes(Instant::now()), 0);
    }
}
