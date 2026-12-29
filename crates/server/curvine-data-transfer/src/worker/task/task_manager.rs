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

use super::terminal_recovery::{PendingReport, RetainedTask, TerminalRecovery};
use super::terminal_report::{deliver_with_capacity, ReportOutcome, ReportPolicy};
use crate::common::UfsFactory;
use crate::concurrency::{task_price, task_uses_egress, TaskPrice};
use crate::worker::task::inflight_gate::{
    task_inflight_bytes, InflightBytesGate, InflightPermit, ProbePolicy,
};
use crate::worker::task::task_context::TaskMetering;
use crate::worker::task::{
    JobExecutor, JobRegistry, ProgressReporter, ResourceClass, ResyncPlugin, TaskContext,
    TaskEnvelope, TaskOutcome, TaskStore, TaskTerminalReport, TransferPlugin,
};
use curvine_client_core::file::{CurvineFileSystem, FsContext};
use curvine_config::{ClusterConf, JobConf, TransferConf};
use curvine_error::{FsError, FsResult};
use curvine_metrics::{Gauge, GaugeVec, Metrics};
use curvine_model::{
    TransferKind, TransferTaskInfo, TransferTaskReportInfo, TransferTaskResult, WorkerTaskProgress,
    WorkerTaskState,
};
use curvine_proto::{SyncTransferWorkerRequest, SyncTransferWorkerResponse};
use curvine_runtime::common::DurationUnit;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_transfer_client::TransferClient;
use dashmap::mapref::entry::Entry;
use log::{debug, info, warn};
use once_cell::sync::Lazy;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

static TASK_METRICS: Lazy<TaskMetrics> = Lazy::new(|| TaskMetrics {
    admitted: task_gauge(
        "worker_job_tasks_admitted",
        "Worker job tasks running or waiting for an execution permit",
    ),
    running: task_gauge(
        "worker_job_tasks_running",
        "Worker job tasks holding execution permits",
    ),
});

struct TaskMetrics {
    admitted: Option<GaugeVec>,
    running: Option<GaugeVec>,
}

fn task_gauge(name: &str, help: &str) -> Option<GaugeVec> {
    let get_or_create = || -> curvine_core_error::CommonResult<GaugeVec> {
        if Metrics::get(name).is_none() {
            Metrics::new_gauge_vec(name, help, &["task_type"])?;
        }
        // Read back the registered collector, not the newly allocated handle:
        // another caller may have registered the name in the meantime.
        let Some(metric) = Metrics::get(name) else {
            return curvine_core_error::err_box!("task gauge registration is missing");
        };
        if metric.boxed().desc()[0].variable_labels != ["task_type"] {
            return curvine_core_error::err_box!("expected a task_type label");
        }
        metric.try_into_gauge_vec()
    };
    match get_or_create() {
        Ok(gauge) => Some(gauge),
        Err(error) => {
            warn!("Worker task metric {name} is unavailable: {error}");
            None
        }
    }
}

struct InFlightMetric(Gauge);

impl InFlightMetric {
    fn new(metric: &GaugeVec, task_type: TransferKind) -> Self {
        let gauge = metric.with_label_values(&[task_type.as_str()]);
        gauge.inc();
        Self(gauge)
    }
}

impl Drop for InFlightMetric {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// Prices that fell back to the declared pipeline bytes (stat error, no UFS).
static INFLIGHT_PRICE_FALLBACK: std::sync::LazyLock<Option<curvine_metrics::Counter>> =
    std::sync::LazyLock::new(|| {
        curvine_metrics::Metrics::new_counter(
            "worker_load_inflight_price_fallback_total",
            "Transfer task prices that fell back to the declared pipeline bytes",
        )
        .ok()
    });

static QUOTA_BYTES: std::sync::LazyLock<Option<curvine_metrics::Gauge>> =
    std::sync::LazyLock::new(|| {
        curvine_metrics::Metrics::new_gauge(
            "worker_transfer_quota_bytes",
            "In-flight byte quota granted to this worker by the transfer service",
        )
        .ok()
    });

static QUOTA_STREAMS: std::sync::LazyLock<Option<curvine_metrics::Gauge>> =
    std::sync::LazyLock::new(|| {
        curvine_metrics::Metrics::new_gauge(
            "worker_transfer_quota_streams",
            "UFS request quota granted to this worker by the transfer service (-1: unlimited)",
        )
        .ok()
    });

static QUOTA_SYNC_FAILURES: std::sync::LazyLock<Option<curvine_metrics::Counter>> =
    std::sync::LazyLock::new(|| {
        curvine_metrics::Metrics::new_counter(
            "worker_transfer_quota_sync_failures_total",
            "Quota syncs with the transfer service that failed; the worker keeps its last quota",
        )
        .ok()
    });

/// Stream gate target meaning "no connection limit".
const NO_STREAM_LIMIT: i64 = i64::MAX / 4;
/// A worker with tasks waiting for quota asks again this soon.
const QUOTA_STARVED_INTERVAL: Duration = Duration::from_millis(250);
/// Syncs triggered by task arrivals and completions are spaced at least this far.
const QUOTA_MIN_SYNC_GAP: Duration = Duration::from_millis(100);
const QUOTA_SYNC_TIMEOUT: Duration = Duration::from_secs(5);

/// Worker side of the cluster-wide transfer budget
/// (`[transfer.global_adaptive_concurrency]`).
///
/// The transfer service owns the budget. This worker reports what it holds and
/// applies the quota it is given; it does not probe. Both gates start closed:
/// until the service has answered, it does not know this worker and sends it
/// no controlled work.
struct ManagedAdmission {
    bytes: Arc<InflightBytesGate>,
    streams: Arc<InflightBytesGate>,
    /// This worker's memory ceiling, whatever quota it is given. `i64::MAX`
    /// when `[job.adaptive_concurrency]` is off.
    local_max_bytes: i64,
    /// The same ceiling for tasks outside the cluster-wide budget, which the
    /// quota gates do not see.
    local: Option<Arc<InflightBytesGate>>,
    queued_bytes: AtomicI64,
    queued_streams: AtomicI64,
    released_bytes: AtomicI64,
    released_tasks: AtomicU64,
    /// Prices of the tasks queued or running, for the largest of them.
    live: Mutex<LivePrices>,
    /// Waiting tasks in arrival order. Only the oldest may take quota. The
    /// gates are not queues: without an order, a large task would wait for as
    /// long as smaller ones keep arriving and fitting into what is free.
    turns: Mutex<Turns>,
    turn: Notify,
    /// Wakes the sync loop when a task arrives or finishes, so the scheduler
    /// hears about a freed slot without waiting for the next interval.
    kick: Notify,
}

#[derive(Default)]
struct Turns {
    next: u64,
    waiting: VecDeque<u64>,
}

impl ManagedAdmission {
    fn new(local_max_bytes: i64, local_gate: bool) -> Self {
        // Metered: this is the gate the worker's in-flight metrics describe.
        let bytes = Arc::new(InflightBytesGate::new(1));
        bytes.set_target(0);
        let streams = Arc::new(InflightBytesGate::unmetered(1));
        streams.set_target(0);
        Self {
            bytes,
            streams,
            local_max_bytes,
            local: local_gate.then(|| Arc::new(InflightBytesGate::unmetered(local_max_bytes))),
            queued_bytes: AtomicI64::new(0),
            queued_streams: AtomicI64::new(0),
            released_bytes: AtomicI64::new(0),
            released_tasks: AtomicU64::new(0),
            live: Mutex::new(LivePrices::default()),
            turns: Mutex::new(Turns::default()),
            turn: Notify::new(),
            kick: Notify::new(),
        }
    }

    fn live(&self) -> std::sync::MutexGuard<'_, LivePrices> {
        self.live.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn turns(&self) -> std::sync::MutexGuard<'_, Turns> {
        self.turns.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// Whether `ticket` belongs to the oldest waiting task.
    fn is_first(&self, ticket: u64) -> bool {
        self.turns().waiting.front() == Some(&ticket)
    }

    /// Wait until the order of waiting tasks may have changed. The timeout
    /// covers a change between the caller's look and this call.
    async fn turn_changed(&self) {
        tokio::select! {
            _ = self.turn.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }
}

/// Multiset of task prices. The service sizes quotas in units of the largest
/// task a worker has, which must follow the tasks it has now: one large
/// object long ago says nothing about a queue of small ones.
#[derive(Default)]
struct LivePrices {
    bytes: BTreeMap<i64, usize>,
    streams: BTreeMap<i64, usize>,
}

impl LivePrices {
    fn add(&mut self, price: TaskPrice) {
        *self.bytes.entry(price.bytes).or_default() += 1;
        *self.streams.entry(price.streams).or_default() += 1;
    }

    fn remove(&mut self, price: TaskPrice) {
        for (prices, key) in [
            (&mut self.bytes, price.bytes),
            (&mut self.streams, price.streams),
        ] {
            if let Some(count) = prices.get_mut(&key) {
                *count -= 1;
                if *count == 0 {
                    prices.remove(&key);
                }
            }
        }
    }

    /// Largest byte and stream price, 0 without tasks.
    fn max(&self) -> (i64, i64) {
        let largest = |prices: &BTreeMap<i64, usize>| prices.keys().next_back().copied();
        (
            largest(&self.bytes).unwrap_or(0),
            largest(&self.streams).unwrap_or(0),
        )
    }
}

/// One controlled task's place in the worker's accounting: queued until its
/// permits are granted, released when it ends.
struct ManagedTask {
    admission: Arc<ManagedAdmission>,
    price: TaskPrice,
    /// Its place among the waiting tasks.
    ticket: u64,
    queued: bool,
}

impl ManagedTask {
    fn enqueue(admission: Arc<ManagedAdmission>, price: TaskPrice) -> Self {
        admission
            .queued_bytes
            .fetch_add(price.bytes, Ordering::AcqRel);
        admission
            .queued_streams
            .fetch_add(price.streams, Ordering::AcqRel);
        admission.live().add(price);
        let ticket = {
            let mut turns = admission.turns();
            let ticket = turns.next;
            turns.next += 1;
            turns.waiting.push_back(ticket);
            ticket
        };
        admission.kick.notify_one();
        Self {
            admission,
            price,
            ticket,
            queued: true,
        }
    }

    /// The task holds its quota now, or gave up waiting for it.
    fn dequeue(&mut self) {
        if std::mem::take(&mut self.queued) {
            self.admission
                .queued_bytes
                .fetch_sub(self.price.bytes, Ordering::AcqRel);
            self.admission
                .queued_streams
                .fetch_sub(self.price.streams, Ordering::AcqRel);
            {
                let mut turns = self.admission.turns();
                if let Some(index) = turns.waiting.iter().position(|t| *t == self.ticket) {
                    turns.waiting.remove(index);
                }
            }
            self.admission.turn.notify_waiters();
        }
    }
}

impl Drop for ManagedTask {
    fn drop(&mut self) {
        if self.queued {
            // Canceled before it ran: it never held anything to release.
            self.dequeue();
        } else {
            self.admission
                .released_bytes
                .fetch_add(self.price.bytes, Ordering::AcqRel);
            self.admission.released_tasks.fetch_add(1, Ordering::AcqRel);
        }
        self.admission.live().remove(self.price);
        self.admission.kick.notify_one();
    }
}

pub struct TaskManager {
    rt: Arc<Runtime>,
    fs: CurvineFileSystem,
    tasks: TaskStore,
    transfer_client: Option<TransferClient>,
    worker_session_id: String,
    worker_task_semaphore: Arc<Semaphore>,
    /// Final notifications have their own concurrency, independent of copy permits.
    terminal_report_semaphore: Arc<Semaphore>,
    /// Bounds active plus queued initial notifications.
    terminal_report_pending: Arc<Semaphore>,
    terminal_recovery: TerminalRecovery,
    retained_task_limit: usize,
    /// Cadence of the queued-attempt heartbeat: an accepted task waiting for an
    /// execution permit reports Loading progress at this interval so the
    /// scheduler's stale timer does not expire before the copy starts.
    report_interval: Duration,
    /// Scheduler stale timeout for accepted tasks. The first queued heartbeat
    /// waits half of it (plus a per-task offset) so short queue waits send no
    /// report traffic and a dispatch burst does not align all heartbeats.
    task_stale_timeout: Duration,
    /// Tasks the worker has admitted and not finished: running, or waiting for
    /// a concurrency permit. Beyond `max_queued_tasks` new submissions are
    /// rejected with a retryable "queue full" response so the master paces its
    /// dispatch instead of growing this queue without bound. Counted separately
    /// from `tasks`, because a task context can outlive its runner (a failed
    /// final report keeps it for the scheduler probe) and must not hold a slot.
    admitted: Arc<AtomicUsize>,
    max_queued_tasks: usize,
    class_limits: HashMap<ResourceClass, ClassLimits>,
    metrics: &'static TaskMetrics,
    registry: Arc<JobRegistry>,
    /// Adaptive in-flight byte admission; `None` when disabled.
    inflight_gate: Option<Arc<InflightBytesGate>>,
    /// Set when the transfer service owns the budget; `inflight_gate` is then
    /// its byte gate and only egress tasks pass it.
    managed: Option<Arc<ManagedAdmission>>,
    /// Bytes already fed into the gate's goodput, per task.
    sampled_bytes: Arc<Mutex<HashMap<String, i64>>>,
    /// Probe driver; aborted when this manager is dropped so a rebuilt
    /// manager does not leave the previous sampler walking a dead task store.
    probe_task: Option<tokio::task::JoinHandle<()>>,
}

pub struct TaskSubmitResult {
    pub accepted: bool,
    /// The rejection is backpressure: the same task will be accepted later.
    pub retryable: bool,
    pub reject_reason: String,
}

impl TaskSubmitResult {
    fn retention_full(limit: usize) -> Self {
        Self {
            accepted: false,
            retryable: true,
            reject_reason: format!(
                "terminal result capacity full: {limit} admitted or unconfirmed tasks; retry after recovery"
            ),
        }
    }
    fn accepted() -> Self {
        Self {
            accepted: true,
            retryable: false,
            reject_reason: String::new(),
        }
    }

    fn rejected(reason: impl Into<String>) -> Self {
        Self {
            accepted: false,
            retryable: false,
            reject_reason: reason.into(),
        }
    }

    /// The worker is out of queue room. Nothing is wrong with the task, so the
    /// submitter should retry it instead of failing the job.
    fn queue_full(pending: usize, limit: usize) -> Self {
        Self {
            accepted: false,
            retryable: true,
            reject_reason: format!(
                "queue full: {} tasks pending (running + queued), limit {}",
                pending, limit
            ),
        }
    }
}

impl Drop for TaskManager {
    fn drop(&mut self) {
        if let Some(task) = self.probe_task.take() {
            task.abort();
        }
    }
}

impl TaskManager {
    /// Creates a new TaskManager with an existing runtime.
    ///
    /// This method initializes a task manager that handles load tasks execution
    /// with an external async runtime, providing better resource control and
    /// allowing runtime sharing across components.
    ///
    /// # Arguments
    ///
    /// * `rt` - An existing Arc-wrapped Runtime for async task execution
    /// * `conf` - The cluster configuration containing job and client settings
    ///
    /// # Returns
    ///
    /// Returns `FsResult<Self>` containing the initialized TaskManager or an error
    /// if filesystem initialization fails or configuration is invalid.
    ///
    /// # Behavior
    ///
    /// - Modifies client hostname to "localhost" to prevent local write priority
    /// - This ensures data distribution across all workers instead of local bias
    /// - Initializes filesystem client with the modified configuration
    /// - Sets up task store and timing configurations from job settings
    /// - **Concurrency Control**: Enforces `conf.job.worker_max_concurrent_tasks`
    ///   and any configured resource-class sub-limit.
    ///
    /// # Example Configuration
    ///
    /// ```toml
    /// [job]
    /// # Limit concurrent load tasks to prevent resource exhaustion
    /// worker_max_concurrent_tasks = 10
    /// ```
    pub fn with_rt(
        rt: Arc<Runtime>,
        conf: &ClusterConf,
        worker_session_id: impl Into<String>,
    ) -> FsResult<Self> {
        conf.job.validate_worker_task_class_limits()?;
        let mut new_conf = conf.clone();
        new_conf.client.hostname = "localhost".to_string();

        let fs = CurvineFileSystem::with_rt(new_conf, rt.clone())?;
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let transfer_client = TransferClient::with_context(&fs.fs_context()).ok();
        let worker_task_semaphore = Arc::new(Semaphore::new(conf.job.worker_max_concurrent_tasks));
        let retained_task_limit = conf
            .job
            .worker_max_queued_tasks
            .max(conf.job.worker_max_concurrent_tasks)
            .max(1);
        let terminal_report_semaphore =
            Arc::new(Semaphore::new(conf.job.worker_max_concurrent_tasks.max(1)));
        let terminal_recovery =
            TerminalRecovery::new(&rt, retained_task_limit, terminal_report_semaphore.clone());
        let transfer_plugin = TransferPlugin::new(
            fs.clone(),
            factory.clone(),
            conf.job.task_report_interval.as_millis() as u64,
            conf.job.task_timeout.as_millis() as u64,
        );
        let mut registry = JobRegistry::new();
        registry.register(transfer_plugin)?;
        registry.register(ResyncPlugin::new(
            fs.clone(),
            factory.clone(),
            conf.job.task_report_interval.as_millis() as u64,
            conf.job.task_timeout.as_millis() as u64,
        ))?;
        let registry = Arc::new(registry);
        let global = &conf.transfer.global_adaptive_concurrency;
        if global.enabled && transfer_client.is_none() {
            warn!(
                "transfer.global_adaptive_concurrency is enabled but this worker has no transfer service to sync with; falling back to local admission"
            );
        }
        let (inflight_gate, probe, managed) = if global.enabled && transfer_client.is_some() {
            let local_ceiling = conf.job.adaptive_concurrency.enabled;
            let local_max_bytes = if local_ceiling {
                conf.job.adaptive_concurrency.max_bytes
            } else {
                i64::MAX
            };
            info!(
                "transfer concurrency is managed by the transfer service: sync every {:?}, local byte ceiling {}, count cap {}",
                global.sync_interval,
                local_max_bytes,
                conf.job.worker_max_concurrent_tasks
            );
            let managed = Arc::new(ManagedAdmission::new(local_max_bytes, local_ceiling));
            (Some(managed.bytes.clone()), None, Some(managed))
        } else if conf.job.adaptive_concurrency.enabled {
            info!(
                "adaptive transfer concurrency enabled: budget {}..{} bytes, probe window {:?}, count cap {}",
                conf.job.adaptive_concurrency.min_bytes,
                conf.job.adaptive_concurrency.max_bytes,
                conf.job.adaptive_concurrency.window,
                conf.job.worker_max_concurrent_tasks
            );
            let policy = ProbePolicy::new(
                conf.job.adaptive_concurrency.min_bytes,
                conf.job.adaptive_concurrency.max_bytes,
                conf.job.adaptive_concurrency.window,
            );
            (
                Some(Arc::new(InflightBytesGate::with_probe(policy))),
                Some(policy.window),
                None,
            )
        } else {
            (None, None, None)
        };
        let mut mgr = Self {
            rt,
            fs,
            tasks: TaskStore::new(),
            transfer_client,
            worker_session_id: worker_session_id.into(),
            worker_task_semaphore,
            terminal_report_semaphore,
            terminal_recovery,
            retained_task_limit,
            report_interval: conf.job.task_report_interval,
            task_stale_timeout: if conf.transfer.task_stale_timeout.is_zero() {
                default_task_stale_timeout()
            } else {
                conf.transfer.task_stale_timeout
            },
            terminal_report_pending: Arc::new(Semaphore::new(
                conf.job
                    .worker_max_queued_tasks
                    .max(conf.job.worker_max_concurrent_tasks)
                    .max(1),
            )),
            admitted: Arc::new(AtomicUsize::new(0)),
            max_queued_tasks: conf.job.worker_max_queued_tasks,
            class_limits: ClassLimits::from_job(&conf.job),
            metrics: &TASK_METRICS,
            registry,
            inflight_gate,
            managed,
            sampled_bytes: Arc::new(Mutex::new(HashMap::new())),
            probe_task: None,
        };

        if let (Some(window), Some(gate)) = (probe, mgr.inflight_gate.clone()) {
            // `loaded_size` advances at `task_report_interval`, not at the probe
            // window. Sample and advance the probe on the larger cadence so a
            // 10-second byte delta is not divided by a 2-second window.
            let sample_interval = probe_sample_interval(window, conf.job.task_report_interval);
            let tasks = mgr.tasks.clone();
            let sampled = mgr.sampled_bytes.clone();
            let probe_task = mgr.rt.spawn(async move {
                loop {
                    tokio::time::sleep(sample_interval).await;
                    feed_task_progress(&gate, &tasks, &sampled, false);
                    if gate.probe_tick(sample_interval).is_none() && !gate.probe_configured() {
                        break;
                    }
                }
            });
            mgr.probe_task = Some(probe_task);
        }

        Ok(mgr)
    }

    /// Start reporting to the transfer service that owns the cluster-wide
    /// budget. A no-op unless `[transfer.global_adaptive_concurrency]` is enabled.
    pub fn start_quota_sync(&mut self, worker_id: u32) {
        let (Some(admission), Some(client)) = (self.managed.clone(), self.transfer_client.clone())
        else {
            return;
        };
        let interval = self
            .fs
            .fs_context()
            .conf()
            .transfer
            .global_adaptive_concurrency
            .sync_interval;
        let sync = QuotaSync {
            client,
            admission,
            tasks: self.tasks.clone(),
            sampled: self.sampled_bytes.clone(),
            worker_id,
            session: self.worker_session_id.clone(),
            interval,
        };
        if let Some(previous) = self.probe_task.replace(self.rt.spawn(sync.run())) {
            previous.abort();
        }
    }

    /// Submits a load task for execution with concurrency control.
    ///
    /// This method queues a data copy task to be executed by the TaskManager.
    /// The execution is controlled by a Semaphore to prevent too many concurrent
    /// tasks from overwhelming the system's bandwidth and resources.
    ///
    /// # Arguments
    ///
    /// * `task` - The TransferTaskInfo containing source path, target path, and job configuration
    ///
    /// # Returns
    ///
    /// Returns `FsResult<()>` indicating whether the task was successfully submitted.
    /// Note: This only indicates submission success, not task completion.
    ///
    /// # Concurrency Control
    ///
    /// - Tasks with a class concurrency cap acquire it before joining the global
    ///   execution queue. Other classes can overtake a task still waiting on its class.
    /// - Queued cancellation does not require an execution permit.
    /// - Maximum concurrent tasks is limited by `conf.job.worker_max_concurrent_tasks`
    /// - Permits are automatically released when tasks complete or fail
    /// - This prevents excessive bandwidth usage during bulk data operations
    /// - The number of tasks held at once (running + waiting for a permit) is
    ///   limited by `conf.job.worker_max_queued_tasks`; above that the submit is
    ///   rejected with `retryable = true` so the master retries it later instead
    ///   of the worker growing an unbounded queue in memory
    ///
    /// # Behavior
    ///
    /// 1. If a task with the same `task_id` is already in the store, it is
    ///    treated as **superseded**: its `TaskContext` is flipped to
    ///    `Canceled` (the running `TransferTaskRunner` observes this at the
    ///    next chunk boundary via `TaskContext::is_cancel`) and the map
    ///    entry is replaced with a fresh context in a single shard-locked
    ///    operation. This is intentional: silently de-duping would leave
    ///    the new dispatcher's `JobContext` without a reporter and the
    ///    master would hang until `ufs_copy_timeout`.
    /// 2. If no task exists for the `task_id`, the new context is inserted.
    /// 3. Spawns an async task that:
    ///    - Acquires a semaphore permit (blocks if limit reached)
    ///    - Executes `TransferTaskRunner::run`
    ///    - Automatically releases the permit on completion
    ///    - Removes the map entry **only if it still points at its own
    ///      context** (a later `submit_task` may have superseded it)
    pub fn submit_task(&self, task: TransferTaskInfo) -> FsResult<TaskSubmitResult> {
        self.submit_task_with_kind(TransferKind::Load, task)
    }

    pub fn submit_task_with_kind(
        &self,
        task_kind: TransferKind,
        task: TransferTaskInfo,
    ) -> FsResult<TaskSubmitResult> {
        let task_id = task.task_id.clone();
        let envelope = TaskEnvelope::from_transfer_task(&task, task_kind);
        let has_report_endpoint = task
            .transfer_report
            .as_ref()
            .map(|report| {
                !report.report_endpoints.is_empty()
                    || !report.report_target.is_empty()
                    || self.transfer_client.is_some()
            })
            .unwrap_or(true);
        if let Err(error) = envelope.validate(&self.worker_session_id, has_report_endpoint) {
            return Ok(TaskSubmitResult::rejected(error.to_string()));
        }

        let plugin = self.registry.get(envelope.task_kind)?;
        let class = plugin.resource_class();
        let limits = self.class_limits.get(&class);
        let admitted = self.admitted.clone();
        let max_queued = self.max_queued_tasks;
        let context = Arc::new(TaskContext::new(task));
        let reporter = match self.progress_reporter(context.clone()) {
            Ok(reporter) => reporter,
            Err(err) => return Ok(TaskSubmitResult::rejected(err.to_string())),
        };

        // The executor is built before the map or the running attempt changes,
        // so a plugin that cannot build one leaves both untouched.
        let (runner, class_slot, slot, retention) = match publish(
            &self.tasks,
            || admit_task(&admitted, max_queued, class, limits),
            &envelope,
            context.clone(),
            || {
                self.terminal_recovery
                    .reserve()
                    .ok_or_else(|| TaskSubmitResult::retention_full(self.retained_task_limit))
            },
            || plugin.create_executor(context.clone(), reporter.clone()),
        )? {
            Published::Duplicate => return Ok(TaskSubmitResult::accepted()),
            Published::Rejected(rejected) => return Ok(rejected),
            Published::Run {
                runner,
                class_slot,
                slot,
                retention,
            } => (runner, class_slot, slot, retention),
        };

        let retained = RetainedTask::new(context.clone(), self.tasks.clone(), retention);
        if let Some(report) = &context.info.transfer_report {
            info!(
                "accepted transfer task: job={} run={} task={} attempt={} source={} target={}",
                context.info.job.job_id,
                report.run_id,
                context.info.task_id,
                report.attempt_id,
                context.info.source_path,
                context.info.target_path,
            );
        } else {
            info!(
                "submit task {} {}",
                context.info.task_id, context.info.source_path
            );
        }

        // The scheduler treats an accepted task as running while it waits for
        // this worker's local concurrency permit.
        context.update_state(WorkerTaskState::Loading, "task accepted and queued");

        let semaphore = self.worker_task_semaphore.clone();
        let report_semaphore = self.terminal_report_semaphore.clone();
        let report_pending = self.terminal_report_pending.clone();
        let recovery_sender = self.terminal_recovery.sender();
        let stopped = self.terminal_recovery.stopped();
        // Decided once, here; the progress feeds follow the same decision.
        // The plugin and the job's planner agree on which tasks copy data:
        // the scheduler charged the budget for exactly those.
        let metering = TaskMetering::decide(
            plugin.copies_data(&context.info),
            self.managed.is_some(),
            task_uses_egress(&context.info),
        );
        context.set_metering(metering);
        let managed_task = self
            .managed
            .clone()
            .filter(|_| metering == TaskMetering::Budget)
            .map(|admission| {
                let price = task_price(&context.info);
                (admission.clone(), ManagedTask::enqueue(admission, price))
            });
        // A task outside the cluster-wide budget does not spend from it; it
        // only answers to this worker's own ceiling.
        let gate = match (metering, &self.managed) {
            (TaskMetering::Unmetered, _) => None,
            (TaskMetering::Gate, Some(admission)) => admission.local.clone(),
            _ => self.inflight_gate.clone(),
        };
        let sampled_bytes = self.sampled_bytes.clone();
        let declared_bytes = task_inflight_bytes(&context.info);
        let slot_guard = slot;
        let class_semaphore = limits.and_then(|limits| limits.concurrent.clone());
        let metrics = self.metrics;
        let kind = envelope.task_kind;
        let admitted_metric = metrics
            .admitted
            .as_ref()
            .map(|metric| InFlightMetric::new(metric, kind));

        // `ClusterConf::default()` carries a zero duration because only
        // `init()` parses the string form; fall back to the configured default
        // so the queued heartbeat never spins without waiting.
        let report_interval = if self.report_interval.is_zero() {
            default_task_report_interval()
        } else {
            self.report_interval
        };
        let heartbeat_interval =
            queued_heartbeat_interval(report_interval, self.task_stale_timeout);
        let initial_heartbeat_delay = queued_heartbeat_delay(
            &context.info.task_id,
            self.task_stale_timeout,
            heartbeat_interval,
        );
        let heartbeat_reporter = reporter.clone();
        let heartbeat_rt = self.rt.clone();
        // Spawn task with concurrency control: the count slot, and for a task
        // under the cluster-wide budget its quota, for any other task the
        // adaptive byte reservation when enabled.
        self.rt.spawn(async move {
            let before_start = |outcome: TaskOutcome, progress| super::TaskExecution {
                terminal_report: reporter.client().map(|client| TaskTerminalReport {
                    progress,
                    // A plugin can publish a Completed result and still return
                    // an error (e.g. its own final report failed). The context
                    // keeps the frozen result, so carry it like
                    // TransferTaskRunner::run does; otherwise the fallback
                    // report would drop the payload the plugin committed.
                    result: context.progress_with_result().1,
                    client: Some(client),
                }),
                ..outcome.into()
            };
            let (turn, mut managed_task) = match managed_task {
                Some((admission, task)) => (
                    Some((admission, task.ticket, task.price.streams)),
                    Some(task),
                ),
                None => (None, None),
            };
            // A queued attempt holds no permit yet; report Loading progress in
            // its own task so a slow report endpoint never delays cancellation
            // or a freed execution permit.
            let queued_heartbeat = if context.info.transfer_report.is_some() {
                let reporter = heartbeat_reporter;
                let heartbeat_context = context.clone();
                let job_id = heartbeat_context.info.job.job_id.clone();
                let task_id = heartbeat_context.info.task_id.clone();
                Some(heartbeat_rt.spawn(async move {
                    tokio::time::sleep(initial_heartbeat_delay).await;
                    loop {
                        if heartbeat_context.is_cancel() {
                            break;
                        }
                        let progress = heartbeat_context.progress();
                        if let Err(err) = reporter.report(progress, None).await {
                            debug!(
                                "queued transfer task heartbeat report failed: job={} task={} err={}",
                                job_id, task_id, err
                            );
                        }
                        tokio::time::sleep(heartbeat_interval).await;
                    }
                }))
            } else {
                None
            };
            let permits = tokio::select! {
                biased;
                _ = context.wait_for_cancel() => None,
                permits = acquire_execution_permits(
                    semaphore,
                    class_semaphore,
                    turn,
                    gate.clone(),
                    context.info.clone(),
                    declared_bytes,
                ) => Some(permits),
            };
            if let Some(heartbeat) = queued_heartbeat {
                heartbeat.abort();
                // Wait for the aborted heartbeat to drop any in-flight report
                // future before the executor starts sending its own progress.
                let _ = heartbeat.await;
            }
            // Cancellation may race a permit becoming ready on another thread.
            let permits = permits.filter(|_| !context.is_cancel());
            let mut execution = match permits {
                None => Some(before_start(
                    TaskOutcome::Canceled,
                    context.set_canceled("task canceled before execution"),
                )),
                Some(Ok(_permits)) => {
                    // It stayed "queued" for the service until it held both
                    // its quota and its slot.
                    if let Some(task) = managed_task.as_mut() {
                        task.dequeue();
                    }
                    let _running_metric = metrics
                        .running
                        .as_ref()
                        .map(|metric| InFlightMetric::new(metric, kind));
                    let result = match runner.run(super::TaskExecCtx::new(context.clone())).await {
                        Ok(result) => Some(result),
                        Err(e) => {
                            // A plugin error must leave a recorded failure behind:
                            // dropping the attempt here would make the scheduler
                            // wait out the stale timeout and read the task as a
                            // vanished worker instead of one failed attempt.
                            // Cancellation wins: the plugin may return an error
                            // after the store flipped the flag, and the attempt
                            // must be reported as canceled, not failed.
                            if context.is_cancel() {
                                log::info!(
                                    "task {task_id}: executor returned after cancellation: {e}"
                                );
                                Some(before_start(
                                    TaskOutcome::Canceled,
                                    context.set_canceled("task canceled after executor error"),
                                ))
                            } else {
                                let message = format!("task executor failed: {e}");
                                log::error!("task {task_id}: {message}");
                                let progress = context.set_failed(&message);
                                Some(before_start(
                                    TaskOutcome::Failed {
                                        retryable: progress.loaded_size > 0,
                                        message,
                                    },
                                    progress,
                                ))
                            }
                        }
                    };
                    // The sample entry goes even when no gate takes the bytes.
                    let prev = sampled_bytes
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .remove(&sample_key(&context.info))
                        .unwrap_or(0);
                    if let Some(gate) = &gate {
                        gate.record_completed(context.live_bytes() - prev);
                    }
                    result
                }
                Some(Err(e)) => {
                    let message = format!("{class:?} task failed to acquire execution permit: {e}");
                    log::error!("task {task_id}: {message}");
                    let progress = context.set_failed(&message);
                    Some(before_start(
                        TaskOutcome::Failed {
                            retryable: true,
                            message,
                        },
                        progress,
                    ))
                }
            };

            // Notification retries must not occupy data-copy admission or
            // execution slots. Drop the gauge before making the admission
            // slots available again.
            drop(admitted_metric);
            drop(managed_task);
            drop(class_slot);
            drop(slot_guard);
            if let Some(terminal) = execution
                .as_mut()
                .and_then(|result| result.terminal_report.take())
            {
                let report = PendingReport {
                    task: retained,
                    progress: terminal.progress,
                    result: terminal.result,
                    client: terminal.client,
                };
                // Cancellation after data commit must not rewrite or suppress
                // the frozen result. Only replacement/shutdown interrupts it.
                let started = std::time::Instant::now();
                let outcome = deliver_with_capacity(
                    &report_pending,
                    &report_semaphore,
                    || report.send(),
                    || !report.task.is_current() || stopped.has_changed().is_err(),
                    ReportPolicy::default(),
                )
                .await;
                info!(
                    "terminal report finished: job={} task={} outcome={:?} elapsed_ms={}",
                    report.task.context.info.job.job_id,
                    task_id,
                    outcome,
                    started.elapsed().as_millis()
                );
                if !matches!(outcome, ReportOutcome::Accepted | ReportOutcome::Rejected)
                    && report.task.is_current()
                    && stopped.has_changed().is_ok()
                {
                    TerminalRecovery::defer(&recovery_sender, report);
                }
                // Otherwise the guard removes only this context and frees retention.
            } else if execution.is_some_and(|result| !result.remove_task) {
                retained.keep_for_probe();
            }
        });

        Ok(TaskSubmitResult::accepted())
    }

    pub fn cancel_job(&self, job_id: impl AsRef<str>) -> FsResult<()> {
        let job_id = job_id.as_ref();
        let all_task = self.tasks.cancel(job_id);

        debug!(
            "Successfully canceled {} tasks for job {}",
            all_task.len(),
            job_id
        );
        Ok(())
    }

    pub fn query_transfer_task(
        &self,
        job_id: &str,
        task_id: &str,
        run_id: u64,
        attempt_id: u64,
        worker_session_id: &str,
    ) -> Option<(WorkerTaskProgress, Option<TransferTaskResult>)> {
        let task = self.tasks.get(task_id)?;
        if task.info.job.job_id != job_id
            || !transfer_report_matches(
                task.info.transfer_report.as_ref(),
                run_id,
                attempt_id,
                worker_session_id,
            )
        {
            return None;
        }
        Some(task.progress_with_result())
    }

    fn progress_reporter(&self, context: Arc<TaskContext>) -> FsResult<ProgressReporter> {
        ProgressReporter::new(
            context,
            &self.fs,
            self.transfer_client.as_ref(),
            self.fs
                .fs_context()
                .conf()
                .job
                .worker_max_inline_result_bytes,
        )
    }

    pub fn supported_task_kinds(&self) -> Vec<TransferKind> {
        self.registry.supported_kinds()
    }
    pub fn get_fs_context(&self) -> Arc<FsContext> {
        self.fs.fs_context()
    }

    pub fn available_worker_task_permits(&self) -> usize {
        self.worker_task_semaphore.available_permits()
    }
}

fn transfer_report_matches(
    report: Option<&TransferTaskReportInfo>,
    run_id: u64,
    attempt_id: u64,
    worker_session_id: &str,
) -> bool {
    matches!(
        report,
        Some(report)
            if report.run_id == run_id
                && report.attempt_id == attempt_id
                && report.worker_session_id == worker_session_id
    )
}

struct ClassLimits {
    concurrent: Option<Arc<Semaphore>>,
    queue: Option<(Arc<AtomicUsize>, usize)>,
}

impl ClassLimits {
    fn from_job(job: &JobConf) -> HashMap<ResourceClass, Self> {
        let limits = &job.worker_task_class_limits;
        [
            (ResourceClass::Network, limits.network),
            (ResourceClass::Remote, limits.remote),
            (ResourceClass::DiskIo, limits.disk_io),
            (ResourceClass::Cpu, limits.cpu),
        ]
        .into_iter()
        .filter(|(_, limit)| {
            limit.max_concurrent_tasks.is_some() || limit.max_queued_tasks.is_some()
        })
        .map(|(class, limit)| {
            (
                class,
                Self {
                    concurrent: limit
                        .max_concurrent_tasks
                        .map(|limit| Arc::new(Semaphore::new(limit))),
                    queue: limit
                        .max_queued_tasks
                        .map(|limit| (Arc::new(AtomicUsize::new(0)), limit)),
                },
            )
        })
        .collect()
    }
}

fn admit_task(
    global: &Arc<AtomicUsize>,
    global_limit: usize,
    class: ResourceClass,
    limits: Option<&ClassLimits>,
) -> Result<(Option<AdmissionSlot>, AdmissionSlot), TaskSubmitResult> {
    // A class rejection doesn't touch the global budget. On global rejection,
    // the class guard drops and rolls back its reservation.
    let class_slot = limits
        .and_then(|limits| limits.queue.as_ref())
        .map(|(admitted, limit)| {
            AdmissionSlot::reserve(admitted, *limit).map_err(|mut rejection| {
                rejection.reject_reason = format!("{:?} class {}", class, rejection.reject_reason);
                rejection
            })
        })
        .transpose()?;
    Ok((class_slot, AdmissionSlot::reserve(global, global_limit)?))
}

async fn acquire_execution_slots(
    global: Arc<Semaphore>,
    class: Option<Arc<Semaphore>>,
) -> Result<(OwnedSemaphorePermit, Option<OwnedSemaphorePermit>), String> {
    let class_permit = match class {
        Some(class) => Some(class.acquire_owned().await.map_err(|err| err.to_string())?),
        None => None,
    };
    Ok((
        global
            .acquire_owned()
            .await
            .map_err(|err| err.to_string())?,
        class_permit,
    ))
}

/// Permits a task holds while it runs, released together.
type ExecutionPermits = (
    OwnedSemaphorePermit,
    Option<OwnedSemaphorePermit>,
    Option<InflightPermit>,
    Option<InflightPermit>,
);

/// A task under the cluster-wide budget (`managed`: the admission, the task's
/// place in line, its connections) needs its quota, connections and bytes,
/// and the count slots. It takes all of them or none, in arrival order, and
/// holds nothing while it waits for any of them. A slot held while waiting
/// for quota would keep tasks outside the budget from running on a worker
/// that has no quota; quota held while waiting for a slot would be reported
/// to the service as in use, and the service would leave it with a worker
/// that is not using it.
///
/// Any other task takes the count slots, then the local byte gate, as it
/// always did.
async fn acquire_execution_permits(
    global: Arc<Semaphore>,
    class: Option<Arc<Semaphore>>,
    managed: Option<(Arc<ManagedAdmission>, u64, i64)>,
    gate: Option<Arc<InflightBytesGate>>,
    task: TransferTaskInfo,
    declared_bytes: i64,
) -> Result<ExecutionPermits, String> {
    match managed {
        Some((admission, ticket, count)) => {
            let (streams, bytes) = (&admission.streams, &admission.bytes);
            let cost = priced_inflight_bytes(&task, declared_bytes);
            loop {
                // In arrival order: the caller leaves the line once it holds
                // what this returns.
                if !admission.is_first(ticket) {
                    admission.turn_changed().await;
                    continue;
                }
                // Looking costs nothing; reserving and giving back would wake
                // every other waiter each time.
                if !streams.fits(count) {
                    streams.changed().await;
                    continue;
                }
                if !bytes.fits(cost) {
                    bytes.changed().await;
                    continue;
                }
                let (permit, class_permit) =
                    acquire_execution_slots(global.clone(), class.clone()).await?;
                // The quota may have gone while this task waited for a slot:
                // then everything goes back and it waits for quota again.
                let Some(stream_permit) = streams.try_acquire(count) else {
                    continue;
                };
                let Some(inflight) = bytes.try_acquire(cost) else {
                    continue;
                };
                return Ok((permit, class_permit, Some(stream_permit), Some(inflight)));
            }
        }
        None => {
            let (permit, class_permit) = acquire_execution_slots(global, class).await?;
            let inflight = match gate {
                Some(gate) => {
                    let cost = priced_inflight_bytes(&task, declared_bytes);
                    Some(gate.acquire(cost).await)
                }
                None => None,
            };
            Ok((permit, class_permit, None, inflight))
        }
    }
}

/// Outcome of publishing a submission into the task map.
enum Published {
    /// The context is the current attempt; run it under this admission slot.
    Run {
        runner: Box<dyn JobExecutor>,
        class_slot: Option<AdmissionSlot>,
        slot: AdmissionSlot,
        retention: OwnedSemaphorePermit,
    },
    /// The submission repeats the current attempt: nothing was admitted and
    /// nothing was replaced.
    Duplicate,
    /// Stale attempt or over the admission bound.
    Rejected(TaskSubmitResult),
}

/// Make `context` the current attempt for its task id.
///
/// The executor is created before the map or the running attempt changes, so a
/// factory error returns `Err` with no admission reserved, no context
/// published and the previous attempt still running and not canceled.
fn publish(
    tasks: &TaskStore,
    admit: impl Fn() -> Result<(Option<AdmissionSlot>, AdmissionSlot), TaskSubmitResult>,
    envelope: &TaskEnvelope,
    context: Arc<TaskContext>,
    reserve_retention: impl FnOnce() -> Result<OwnedSemaphorePermit, TaskSubmitResult>,
    create_executor: impl FnOnce() -> FsResult<Box<dyn JobExecutor>>,
) -> FsResult<Published> {
    let task_id = envelope.task_id.clone();

    match tasks.map().entry(task_id.clone()) {
        Entry::Occupied(mut occ) => {
            let old_envelope =
                TaskEnvelope::from_transfer_task(&occ.get().info, envelope.task_kind);
            if envelope.has_same_attempt(&old_envelope) {
                let report = context.info.transfer_report.as_ref().unwrap();
                debug!(
                    "ignore duplicate transfer task submit: job={} run={} task={} attempt={} source={} target={}",
                    context.info.job.job_id,
                    report.run_id,
                    task_id,
                    report.attempt_id,
                    context.info.source_path,
                    context.info.target_path,
                );
                return Ok(Published::Duplicate);
            }
            if envelope.is_older_than(&old_envelope) {
                let new_report = context.info.transfer_report.as_ref().unwrap();
                let old_report = occ.get().info.transfer_report.as_ref().unwrap();
                return Ok(Published::Rejected(TaskSubmitResult::rejected(format!(
                    "Reject stale transfer task {} run {} attempt {}, current run {} attempt {}",
                    task_id,
                    new_report.run_id,
                    new_report.attempt_id,
                    old_report.run_id,
                    old_report.attempt_id
                ))));
            }

            // A supersede replaces the context, so it needs its own slot: the
            // old runner releases its slot when it notices the cancel.
            let (class_slot, slot) = match admit() {
                Ok(slots) => slots,
                Err(rejected) => return Ok(Published::Rejected(rejected)),
            };
            let retention = match reserve_retention() {
                Ok(permit) => permit,
                Err(rejected) => return Ok(Published::Rejected(rejected)),
            };

            let runner = create_executor()?;
            let old = occ.insert(context.clone());
            old.set_canceled("superseded by new submit");
            warn!(
                "cancel duplicate task {} (source_path={})",
                old.info.task_id, old.info.source_path
            );

            Ok(Published::Run {
                runner,
                class_slot,
                slot,
                retention,
            })
        }

        Entry::Vacant(vac) => {
            let (class_slot, slot) = match admit() {
                Ok(slots) => slots,
                Err(rejected) => return Ok(Published::Rejected(rejected)),
            };
            let retention = match reserve_retention() {
                Ok(permit) => permit,
                Err(rejected) => return Ok(Published::Rejected(rejected)),
            };

            let runner = create_executor()?;
            vac.insert(context.clone());

            Ok(Published::Run {
                runner,
                class_slot,
                slot,
                retention,
            })
        }
    }
}

/// Holds one admission slot for the life of a runner.
///
/// Releasing in `Drop` (rather than at the end of the spawned future) means a
/// panic inside the runner cannot leak capacity and slowly close the worker's
/// admission bound.
struct AdmissionSlot {
    admitted: Arc<AtomicUsize>,
}

impl AdmissionSlot {
    fn reserve(admitted: &Arc<AtomicUsize>, limit: usize) -> Result<Self, TaskSubmitResult> {
        reserve_slot(admitted, limit)?;
        Ok(Self {
            admitted: admitted.clone(),
        })
    }
}

impl Drop for AdmissionSlot {
    fn drop(&mut self) {
        release_admission(&self.admitted);
    }
}

/// Releases the admission slot a finished runner held.
fn release_admission(admitted: &AtomicUsize) {
    let previous = admitted.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(
        previous > 0,
        "admission slot released without a reservation"
    );
}

/// Reserve one slot against `limit`, atomically.
///
/// Kept separate from [`TaskManager`] so the concurrency of the admission path
/// can be exercised without a running cluster.
fn count_price_fallback() {
    if let Some(counter) = INFLIGHT_PRICE_FALLBACK.as_ref() {
        counter.inc();
    }
}

/// What a task can really keep in flight: its read pipeline, capped by the
/// source object length.
fn priced_inflight_bytes(task: &TransferTaskInfo, declared: i64) -> i64 {
    if task.source_meta.len > 0 && !task.source_meta.is_dir {
        declared.min(task.source_meta.len)
    } else {
        count_price_fallback();
        declared
    }
}

fn probe_sample_interval(probe_window: Duration, report_interval: Duration) -> Duration {
    probe_window.max(report_interval)
}

fn default_task_report_interval() -> Duration {
    DurationUnit::from_str(JobConf::DEFAULT_TASK_REPORT_INTERVAL)
        .expect("default task report interval must be valid")
        .as_duration()
}

fn default_task_stale_timeout() -> Duration {
    DurationUnit::from_str(TransferConf::DEFAULT_TASK_STALE_TIMEOUT)
        .expect("default transfer task stale timeout must be valid")
        .as_duration()
}

/// Interval between queued attempt heartbeats. Never sleep past half the stale
/// window, otherwise the next heartbeat can arrive after the deadline renewed
/// by the previous one; keep a 1ms floor so the loop always yields.
fn queued_heartbeat_interval(report_interval: Duration, stale_timeout: Duration) -> Duration {
    report_interval
        .min(stale_timeout / 2)
        .max(Duration::from_millis(1))
}

/// Delay before a queued attempt's first heartbeat. Waiting half the stale
/// timeout means tasks admitted before then send no queued report at all, and
/// the per-task offset spreads the heartbeats of one dispatch wave.
fn queued_heartbeat_delay(
    task_id: &str,
    stale_timeout: Duration,
    report_interval: Duration,
) -> Duration {
    let half = stale_timeout / 2;
    let jitter_span = report_interval.min(stale_timeout / 4);
    let span_nanos = u64::try_from(jitter_span.as_nanos()).unwrap_or(u64::MAX);
    if span_nanos == 0 {
        return half;
    }
    let mut hash: u64 = 14695981039346656037;
    for byte in task_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1099511628211);
    }
    half.saturating_add(Duration::from_nanos(hash % span_nanos))
}

fn sample_key(info: &TransferTaskInfo) -> String {
    let (run_id, attempt_id) = info
        .transfer_report
        .as_ref()
        .map(|report| (report.run_id, report.attempt_id))
        .unwrap_or((0, 0));
    format!("{}:{}:{}", info.task_id, run_id, attempt_id)
}

/// Feed the bytes tasks copied since the last call into the gate's goodput.
/// With `budget_only`, only tasks holding quota from the cluster-wide budget
/// are counted: the budget is probed against their bytes alone. Tasks admitted
/// outside any gate are never counted.
fn feed_task_progress(
    gate: &InflightBytesGate,
    tasks: &TaskStore,
    sampled: &Mutex<HashMap<String, i64>>,
    budget_only: bool,
) {
    let mut fresh = 0i64;
    let mut sampled = sampled.lock().unwrap_or_else(|err| err.into_inner());
    for ctx in tasks.all() {
        // Finished contexts may stay in the store for terminal-report retries
        // or probe-only retention. Their final delta belongs to the completion
        // flush; sampling them again would count the whole task twice.
        if ctx.get_state().is_finish() || ctx.is_cancel() {
            continue;
        }
        match ctx.metering() {
            TaskMetering::Unmetered => continue,
            TaskMetering::Gate if budget_only => continue,
            _ => {}
        }
        let size = ctx.live_bytes();
        if size <= 0 {
            continue;
        }
        let key = sample_key(&ctx.info);
        let prev = sampled.get(&key).copied().unwrap_or(0);
        if size > prev {
            sampled.insert(key, size);
            fresh += size - prev;
        }
    }
    if fresh > 0 {
        gate.record_completed(fresh);
    }
}

/// The worker's side of the quota sync: report, apply the grant, repeat.
struct QuotaSync {
    client: TransferClient,
    admission: Arc<ManagedAdmission>,
    tasks: TaskStore,
    sampled: Arc<Mutex<HashMap<String, i64>>>,
    worker_id: u32,
    session: String,
    interval: Duration,
}

impl QuotaSync {
    async fn run(mut self) {
        let mut seq = 0u64;
        let mut controller_id: Option<String> = None;
        let mut quota_bytes = 0i64;
        let mut failures = 0u64;
        let mut unmanaged = false;
        let mut conflict = false;
        let mut last = Instant::now();
        loop {
            // A worker with tasks waiting for quota asks again soon; a task
            // arriving or finishing asks at once.
            let admission = self.admission.clone();
            let starved = admission.bytes.waiters() > 0 || admission.streams.waiters() > 0;
            let wait = if starved {
                self.interval.min(QUOTA_STARVED_INTERVAL)
            } else {
                self.interval
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = admission.kick.notified() => {}
            }
            if let Some(rest) = QUOTA_MIN_SYNC_GAP.checked_sub(last.elapsed()) {
                tokio::time::sleep(rest).await;
            }
            last = Instant::now();

            feed_task_progress(&admission.bytes, &self.tasks, &self.sampled, true);
            seq += 1;
            let peak_bytes = admission.bytes.take_sync_peak();
            let (max_task_bytes, max_task_streams) = admission.live().max();
            let request = SyncTransferWorkerRequest {
                worker_id: Some(self.worker_id),
                worker_session_id: Some(self.session.clone()),
                seq: Some(seq),
                controller_id: controller_id.clone(),
                quota_bytes: Some(quota_bytes),
                used_bytes: Some(admission.bytes.used_bytes()),
                queued_bytes: Some(admission.queued_bytes.load(Ordering::Acquire).max(0)),
                peak_bytes: Some(peak_bytes),
                max_task_bytes: Some(max_task_bytes),
                completed_bytes_total: Some(admission.bytes.snapshot().completed_bytes),
                released_bytes_total: Some(admission.released_bytes.load(Ordering::Acquire)),
                released_tasks_total: Some(admission.released_tasks.load(Ordering::Acquire)),
                used_streams: Some(admission.streams.used_bytes()),
                queued_streams: Some(admission.queued_streams.load(Ordering::Acquire).max(0)),
                max_task_streams: Some(max_task_streams),
                congestion_errors_total: Some(curvine_ufs_api::egress_retries_total()),
            };
            let answer = tokio::time::timeout(QUOTA_SYNC_TIMEOUT, self.client.sync_worker(request))
                .await
                .map(|answer| answer.and_then(checked_answer));
            let (managed, response) = match answer {
                Ok(Ok(answer)) => answer,
                failed => {
                    // The peak is a per-report figure; the totals carry
                    // themselves over to the next report.
                    admission.bytes.restore_sync_peak(peak_bytes);
                    let reason = match failed {
                        Ok(Err(err)) => err.to_string(),
                        _ => "timed out".to_string(),
                    };
                    Self::sync_failed(&mut failures, &reason);
                    continue;
                }
            };
            if failures > 0 {
                info!("transfer quota sync recovered after {failures} failed attempts");
                failures = 0;
            }

            if !managed {
                // The service runs no cluster-wide budget, so nobody would
                // ever grant a quota: admit on the local limits alone.
                if !std::mem::replace(&mut unmanaged, true) {
                    warn!(
                        "transfer.global_adaptive_concurrency is enabled on this worker but not on the transfer service; admitting tasks without a cluster-wide budget"
                    );
                }
                quota_bytes = 0;
                admission.bytes.set_target(admission.local_max_bytes);
                admission.streams.set_target(NO_STREAM_LIMIT);
                Self::publish_quota(0, -1);
                continue;
            }
            unmanaged = false;
            controller_id = response.controller_id;
            let granted = response.quota_bytes.unwrap_or(0).max(0);
            // Report what is enforced: that is what a restarted service
            // inherits as this worker's share.
            quota_bytes = granted.min(admission.local_max_bytes);
            let quota_streams = response.quota_streams.unwrap_or(-1);
            admission.bytes.set_target(quota_bytes);
            admission.streams.set_target(if quota_streams < 0 {
                NO_STREAM_LIMIT
            } else {
                quota_streams
            });
            Self::publish_quota(granted, quota_streams.max(-1));
            if let Some(millis) = response.sync_interval_ms.filter(|millis| *millis > 0) {
                self.interval = Duration::from_millis(millis as u64).max(QUOTA_MIN_SYNC_GAP);
            }
            let now_conflict = response.conflict.unwrap_or(false);
            if now_conflict && !conflict {
                log::error!(
                    "more than one transfer service is answering this cluster's workers; transfer.global_adaptive_concurrency needs exactly one, and dispatch stays blocked until the others are stopped"
                );
            }
            conflict = now_conflict;
        }
    }

    /// Quota as granted; -1 streams means no connection limit.
    fn publish_quota(bytes: i64, streams: i64) {
        if let Some(gauge) = QUOTA_BYTES.as_ref() {
            gauge.set(bytes);
        }
        if let Some(gauge) = QUOTA_STREAMS.as_ref() {
            gauge.set(streams);
        }
    }

    /// The worker keeps the quota it has: a short outage of the transfer
    /// service must not stall work that is already here, and no new controlled
    /// work arrives while the service cannot hear this worker.
    fn sync_failed(failures: &mut u64, reason: &str) {
        *failures += 1;
        if let Some(counter) = QUOTA_SYNC_FAILURES.as_ref() {
            counter.inc();
        }
        if *failures == 1 || (*failures).is_multiple_of(60) {
            warn!(
                "transfer quota sync failed ({} in a row), keeping the last quota: {}",
                failures, reason
            );
        }
    }
}

/// Reads `managed` out of a sync answer. It is `optional` on the wire and
/// mandatory here: an answer without it is a failed sync, so the worker keeps
/// the quota it holds. Reading its absence as `false` would open the gates to
/// the local limits on the word of a peer that never said the cluster has no
/// budget.
fn checked_answer(
    response: SyncTransferWorkerResponse,
) -> FsResult<(bool, SyncTransferWorkerResponse)> {
    match response.managed {
        Some(managed) => Ok((managed, response)),
        None => Err(FsError::common(
            "SyncTransferWorkerResponse is missing managed",
        )),
    }
}

fn reserve_slot(admitted: &AtomicUsize, limit: usize) -> Result<(), TaskSubmitResult> {
    if limit == 0 {
        admitted.fetch_add(1, Ordering::AcqRel);
        return Ok(());
    }

    let mut current = admitted.load(Ordering::Acquire);
    loop {
        if current >= limit {
            return Err(TaskSubmitResult::queue_full(current, limit));
        }
        match admitted.compare_exchange_weak(
            current,
            current + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return Ok(()),
            Err(observed) => current = observed,
        }
    }
}

#[cfg(test)]
#[path = "task_resource_tests.rs"]
mod task_resource_tests;

#[cfg(test)]
#[path = "task_result_tests.rs"]
mod task_result_tests;

#[cfg(test)]
mod tests {
    use super::{
        admit_task, priced_inflight_bytes, publish, queued_heartbeat_delay,
        queued_heartbeat_interval, release_admission, reserve_slot, sample_key, AdmissionSlot,
        JobExecutor, JobRegistry, ManagedAdmission, Published, TaskContext, TaskEnvelope,
        TaskManager, TaskMetering, TaskStore, TaskSubmitResult,
    };
    use crate::worker::task::{JobFuture, JobPlugin, ProgressReporter, ResourceClass, TaskOutcome};
    use curvine_config::ClusterConf;
    use curvine_error::{FsError, FsResult};
    use curvine_model::{
        MountInfo, StorageType, TransferJobInfo, TransferKind, TransferTaskInfo,
        TransferTaskReportInfo, TtlAction, WorkerAddress, WorkerTaskState,
    };
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn dropping_manager_aborts_the_probe_driver() {
        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.job.adaptive_concurrency.enabled = true;
        conf.job.adaptive_concurrency.min_bytes = 1024;
        conf.job.adaptive_concurrency.max_bytes = 1024 * 1024;
        conf.job.adaptive_concurrency.window = std::time::Duration::from_millis(20);
        conf.job.task_report_interval = std::time::Duration::from_millis(20);

        let manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let gate = Arc::downgrade(
            manager
                .inflight_gate
                .as_ref()
                .expect("adaptive mode must create the gate"),
        );
        assert!(manager.probe_task.is_some());
        drop(manager);

        // Abort is asynchronous; yield long enough for the aborted loop to drop
        // its gate clone. Without Drop::abort the loop keeps running and this
        // weak reference stays live.
        rt.block_on(async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        });
        assert!(
            gate.upgrade().is_none(),
            "probe driver outlived its TaskManager"
        );
    }

    #[test]
    fn queued_heartbeat_delay_stays_inside_the_stale_window() {
        let stale = Duration::from_secs(60);
        let interval = Duration::from_secs(10);
        for task_id in ["task-a", "task-b", "task-c", "task-d"] {
            let delay = queued_heartbeat_delay(task_id, stale, interval);
            assert!(
                delay >= stale / 2,
                "delay must wait at least half the stale timeout"
            );
            assert!(
                delay < stale,
                "delay plus jitter must stay before the stale deadline"
            );
        }
    }

    #[test]
    fn queued_heartbeat_interval_stays_inside_the_stale_window() {
        let stale = Duration::from_secs(60);
        let interval = queued_heartbeat_interval(Duration::from_secs(10), stale);
        assert_eq!(interval, Duration::from_secs(10));
        assert!(interval <= stale / 2);
        assert!(interval >= Duration::from_millis(1));

        // A report interval larger than half the stale window is clamped.
        let clamped = queued_heartbeat_interval(Duration::from_secs(10), Duration::from_secs(20));
        assert_eq!(clamped, Duration::from_secs(10));
        assert!(clamped <= Duration::from_secs(20) / 2);

        // Degenerate inputs still yield a non-zero interval.
        let floor = queued_heartbeat_interval(Duration::ZERO, Duration::ZERO);
        assert_eq!(floor, Duration::from_millis(1));
    }

    #[test]
    fn admission_price_uses_captured_source_len_without_head() {
        let mut task = task(1, 1);
        task.source_meta.len = 128 * 1024;
        assert_eq!(priced_inflight_bytes(&task, 4 * 1024 * 1024), 128 * 1024);

        task.source_meta.len = 0;
        assert_eq!(
            priced_inflight_bytes(&task, 4 * 1024 * 1024),
            4 * 1024 * 1024
        );
    }

    fn task(run_id: u64, attempt_id: u64) -> TransferTaskInfo {
        TransferTaskInfo {
            job: TransferJobInfo {
                job_id: "job".to_string(),
                source_path: "source".to_string(),
                target_path: "target".to_string(),
                block_size: 4096,
                replicas: 1,
                storage_type: StorageType::default(),
                ttl_ms: 0,
                ttl_action: TtlAction::default(),
                mount_info: MountInfo::default(),
                create_time: 0,
                overwrite: None,
            },
            task_id: "task".to_string(),
            worker: WorkerAddress::default(),
            source_path: "source".to_string(),
            target_path: "target".to_string(),
            create_time: 0,
            source_read_plan_json: String::new(),
            source_meta: Default::default(),
            transfer_report: Some(TransferTaskReportInfo {
                run_id,
                attempt_id,
                worker_id: 1,
                worker_session_id: "session".to_string(),
                report_target: String::new(),
                report_endpoints: vec!["127.0.0.1:9010".to_string()],
            }),
        }
    }

    fn envelope(task: &TransferTaskInfo) -> TaskEnvelope {
        TaskEnvelope::from_transfer_task(task, TransferKind::Load)
    }

    struct NoopExecutor;

    impl JobExecutor for NoopExecutor {
        fn run(self: Box<Self>, _: super::super::TaskExecCtx) -> JobFuture {
            Box::pin(async { Ok(TaskOutcome::Completed.into()) })
        }
    }

    fn failing_factory() -> FsResult<Box<dyn JobExecutor>> {
        Err(FsError::common("plugin cannot build an executor"))
    }

    struct FailingPlugin;

    impl JobPlugin for FailingPlugin {
        fn task_kinds(&self) -> Vec<TransferKind> {
            vec![TransferKind::Load]
        }

        fn name(&self) -> &'static str {
            "failing-test-plugin"
        }

        fn resource_class(&self) -> ResourceClass {
            ResourceClass::Cpu
        }

        fn create_executor(
            &self,
            _task: Arc<TaskContext>,
            _reporter: ProgressReporter,
        ) -> FsResult<Box<dyn JobExecutor>> {
            failing_factory()
        }
    }

    struct ErroringExecutor;

    impl JobExecutor for ErroringExecutor {
        fn run(self: Box<Self>, _: super::super::TaskExecCtx) -> JobFuture {
            Box::pin(async { Err(FsError::common("plugin executor crashed")) })
        }
    }

    struct ErroringPlugin;

    impl JobPlugin for ErroringPlugin {
        fn task_kinds(&self) -> Vec<TransferKind> {
            vec![TransferKind::Load]
        }

        fn name(&self) -> &'static str {
            "erroring-test-plugin"
        }

        fn resource_class(&self) -> ResourceClass {
            ResourceClass::Cpu
        }

        fn create_executor(
            &self,
            _task: Arc<TaskContext>,
            _reporter: ProgressReporter,
        ) -> FsResult<Box<dyn JobExecutor>> {
            Ok(Box::new(ErroringExecutor))
        }
    }

    #[test]
    fn executor_error_records_a_failed_attempt_instead_of_dropping_it() {
        let rt = Arc::new(AsyncRuntime::single());
        let conf = ClusterConf::default();
        let mut manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let mut registry = JobRegistry::new();
        registry.register(ErroringPlugin).unwrap();
        manager.registry = Arc::new(registry);

        manager.submit_task(task(1, 1)).unwrap();
        let context = manager
            .tasks
            .map()
            .get("task")
            .expect("submission publishes the attempt")
            .value()
            .clone();
        rt.block_on(async {
            for _ in 0..300 {
                if context.get_state() == WorkerTaskState::Failed {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        });
        assert_eq!(context.get_state(), WorkerTaskState::Failed);
        assert!(
            context
                .progress()
                .message
                .contains("plugin executor crashed"),
            "unexpected message: {}",
            context.progress().message
        );
    }

    #[test]
    fn submit_task_with_kind_rolls_back_when_plugin_factory_fails() {
        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.job.worker_max_queued_tasks = 2;
        let mut manager = TaskManager::with_rt(rt, &conf, "session").unwrap();
        let mut registry = JobRegistry::new();
        registry.register(FailingPlugin).unwrap();
        manager.registry = Arc::new(registry);

        let submit = |attempt_id| {
            let error = manager
                .submit_task_with_kind(TransferKind::Load, task(1, attempt_id))
                .err()
                .expect("a factory error must reach the submitter");
            assert!(error.to_string().contains("cannot build an executor"));
        };
        submit(1);
        assert!(!manager.tasks.contains("task"));
        assert_eq!(manager.admitted.load(Ordering::Acquire), 0);

        // Hold an admission slot on behalf of the old runner without spawning it.
        assert!(reserve_slot(&manager.admitted, manager.max_queued_tasks).is_ok());
        let _running_slot = AdmissionSlot {
            admitted: manager.admitted.clone(),
        };
        let running = Arc::new(TaskContext::new(task(1, 1)));
        running.update_state(WorkerTaskState::Loading, "test attempt running");
        manager
            .tasks
            .map()
            .insert("task".to_string(), running.clone());

        submit(2);
        assert_eq!(manager.admitted.load(Ordering::Acquire), 1);
        let published = manager.tasks.map().get("task").expect("old attempt stays");
        assert!(Arc::ptr_eq(published.value(), &running));
        assert_eq!(running.get_state(), WorkerTaskState::Loading);
    }

    /// A resync-kind plugin whose tasks all copy data, or all do not.
    struct ResyncTestPlugin {
        copies_data: bool,
        /// The context of the task an executor was last built for.
        built_for: Arc<Mutex<Option<Arc<TaskContext>>>>,
    }

    impl JobPlugin for ResyncTestPlugin {
        fn task_kinds(&self) -> Vec<TransferKind> {
            vec![TransferKind::Resync]
        }

        fn name(&self) -> &'static str {
            "resync-test-plugin"
        }

        fn resource_class(&self) -> ResourceClass {
            ResourceClass::Cpu
        }

        fn copies_data(&self, _task: &TransferTaskInfo) -> bool {
            self.copies_data
        }

        fn create_executor(
            &self,
            task: Arc<TaskContext>,
            _reporter: ProgressReporter,
        ) -> FsResult<Box<dyn JobExecutor>> {
            *self.built_for.lock().unwrap() = Some(task);
            ok_factory()
        }
    }

    /// A worker under the cluster-wide budget with both gates closed, running
    /// one resync-kind task from an object store, with a goodput sample
    /// already recorded under the task's key.
    fn managed_resync_submission(
        copies_data: bool,
    ) -> (TaskManager, Arc<ManagedAdmission>, Arc<TaskContext>) {
        let rt = Arc::new(AsyncRuntime::single());
        let conf = ClusterConf::default();
        let mut manager = TaskManager::with_rt(rt, &conf, "session").unwrap();
        let mut registry = JobRegistry::new();
        let built_for = Arc::new(Mutex::new(None));
        registry
            .register(ResyncTestPlugin {
                copies_data,
                built_for: built_for.clone(),
            })
            .unwrap();
        manager.registry = Arc::new(registry);
        let admission = Arc::new(ManagedAdmission::new(i64::MAX, false));
        manager.inflight_gate = Some(admission.bytes.clone());
        manager.managed = Some(admission.clone());

        let mut submitted = task(1, 1);
        submitted.source_path = "s3://bucket/key".to_string();
        assert!(super::task_uses_egress(&submitted));
        let key = sample_key(&submitted);
        manager.sampled_bytes.lock().unwrap().insert(key, 7);
        manager
            .submit_task_with_kind(TransferKind::Resync, submitted)
            .unwrap();
        // Not looked up in the task map: a task that copies nothing may
        // have run to its end and left the map by now.
        let context = built_for.lock().unwrap().clone().unwrap();
        (manager, admission, context)
    }

    /// A task that copies nothing runs with both gates closed, holds no
    /// quota, and leaves no goodput sample behind.
    #[test]
    fn a_task_that_copies_nothing_runs_outside_the_cluster_wide_budget() {
        let (manager, admission, context) = managed_resync_submission(false);
        assert_eq!(context.metering(), TaskMetering::Unmetered);
        assert_eq!(admission.queued_bytes.load(Ordering::Acquire), 0);
        assert_eq!(admission.live().max(), (0, 0));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !manager.sampled_bytes.lock().unwrap().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the resync task did not run to its completion flush"
            );
            thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(admission.released_tasks.load(Ordering::Acquire), 0);
        assert_eq!(admission.bytes.snapshot().completed_bytes, 0);
    }

    /// The same task, when it copies data, waits for quota like a load.
    #[test]
    fn a_resync_task_that_copies_data_waits_for_quota() {
        let (manager, admission, context) = managed_resync_submission(true);
        assert_eq!(context.metering(), TaskMetering::Budget);
        let (bytes, streams) = admission.live().max();
        assert!(bytes > 0 && streams > 0);
        assert_eq!(admission.queued_bytes.load(Ordering::Acquire), bytes);
        // The gates are closed, so it has not run to its completion flush.
        thread::sleep(std::time::Duration::from_millis(200));
        assert_eq!(manager.sampled_bytes.lock().unwrap().len(), 1);
        assert_eq!(admission.released_tasks.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_copying_task_outside_the_budget_answers_to_the_local_gate() {
        // Not across the egress, or on a worker under no cluster-wide budget.
        assert_eq!(TaskMetering::decide(true, true, false), TaskMetering::Gate);
        assert_eq!(TaskMetering::decide(true, false, true), TaskMetering::Gate);
        assert_eq!(TaskMetering::decide(true, true, true), TaskMetering::Budget);
    }

    #[test]
    fn review_regression_probe_only_retention_blocks_new_submissions_but_not_duplicates() {
        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.job.worker_max_queued_tasks = 1;
        conf.job.worker_max_concurrent_tasks = 1;
        let manager = TaskManager::with_rt(rt, &conf, "session").unwrap();
        let context = manager.tasks.insert(task(1, 1));
        let frozen = context.update_progress(4096, 4096, true);
        super::RetainedTask::new(
            context.clone(),
            manager.tasks.clone(),
            manager.terminal_recovery.reserve().unwrap(),
        )
        .keep_for_probe();
        manager.cancel_job("job").unwrap();
        let (probed, result) = manager
            .query_transfer_task("job", "task", 1, 1, "session")
            .expect("frozen terminal progress stays queryable");
        assert_eq!(result, None);
        assert_eq!(
            serde_json::to_value(probed).unwrap(),
            serde_json::to_value(frozen).unwrap()
        );
        assert!(manager
            .query_transfer_task("job", "task", 1, 2, "session")
            .is_none());
        assert!(manager.submit_task(task(1, 1)).unwrap().accepted);
        let mut another = task(1, 1);
        another.task_id = "another".into();
        let rejected = manager.submit_task(another).unwrap();
        assert!(!rejected.accepted && rejected.retryable);
        assert!(rejected
            .reject_reason
            .contains("terminal result capacity full"));
        assert_eq!(manager.tasks.len(), 1);
        assert_eq!(manager.admitted.load(Ordering::Acquire), 0);
        drop(context);
        drop(manager.tasks.remove("task"));
        assert!(manager.terminal_recovery.reserve().is_some());
    }

    fn reserve_test_retention() -> Result<tokio::sync::OwnedSemaphorePermit, TaskSubmitResult> {
        Ok(Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap())
    }

    fn ok_factory() -> FsResult<Box<dyn JobExecutor>> {
        Ok(Box::new(NoopExecutor))
    }

    /// A factory error must not reserve admission, publish a context or touch
    /// the running attempt.
    #[test]
    fn a_failed_factory_reserves_nothing_on_an_empty_slot() {
        let tasks = TaskStore::new();
        let admitted = Arc::new(AtomicUsize::new(0));
        let submitted = task(1, 1);
        let context = Arc::new(TaskContext::new(submitted.clone()));

        let retention = Arc::new(tokio::sync::Semaphore::new(1));
        let error = publish(
            &tasks,
            || admit_task(&admitted, 8, ResourceClass::Network, None),
            &envelope(&submitted),
            context,
            || Ok(retention.clone().try_acquire_owned().unwrap()),
            failing_factory,
        )
        .err()
        .expect("a factory error must reach the caller");

        assert!(error.to_string().contains("cannot build an executor"));
        assert_eq!(retention.available_permits(), 1);
        assert!(
            !tasks.contains("task"),
            "a rejected submission must not be published"
        );
        assert_eq!(
            admitted.load(Ordering::Acquire),
            0,
            "a rejected submission must not keep its admission slot"
        );
    }

    /// The supersede path admits a second slot before the factory runs; a
    /// factory error must release it again and leave the old attempt running.
    #[test]
    fn a_failed_factory_keeps_the_running_attempt_and_frees_its_slot() {
        let tasks = TaskStore::new();
        let admitted = Arc::new(AtomicUsize::new(0));
        let running = Arc::new(TaskContext::new(task(1, 1)));
        tasks.map().insert("task".to_string(), running.clone());
        assert!(reserve_slot(&admitted, 8).is_ok());
        assert_eq!(admitted.load(Ordering::Acquire), 1);

        let newer = task(1, 2);
        let retention = Arc::new(tokio::sync::Semaphore::new(1));
        let error = publish(
            &tasks,
            || admit_task(&admitted, 8, ResourceClass::Network, None),
            &envelope(&newer),
            Arc::new(TaskContext::new(newer.clone())),
            || Ok(retention.clone().try_acquire_owned().unwrap()),
            failing_factory,
        )
        .err()
        .expect("a factory error must reach the caller");

        assert!(error.to_string().contains("cannot build an executor"));
        assert_eq!(retention.available_permits(), 1);
        assert_eq!(
            admitted.load(Ordering::Acquire),
            1,
            "the extra supersede slot must be released when the factory fails"
        );
        let published = tasks.map().get("task").expect("old attempt stays").clone();
        assert!(
            Arc::ptr_eq(&published, &running),
            "the superseded attempt must not be replaced"
        );
        assert_ne!(
            published.get_state(),
            curvine_model::WorkerTaskState::Canceled,
            "the running attempt must not be canceled when the factory fails"
        );
    }

    /// The happy path still replaces the old attempt and cancels it.
    #[test]
    fn a_published_supersede_cancels_the_old_attempt() {
        let tasks = TaskStore::new();
        let admitted = Arc::new(AtomicUsize::new(0));
        let running = Arc::new(TaskContext::new(task(1, 1)));
        tasks.map().insert("task".to_string(), running.clone());
        assert!(reserve_slot(&admitted, 8).is_ok());

        let newer = task(1, 2);
        let newer_context = Arc::new(TaskContext::new(newer.clone()));
        let published = publish(
            &tasks,
            || admit_task(&admitted, 8, ResourceClass::Network, None),
            &envelope(&newer),
            newer_context.clone(),
            reserve_test_retention,
            ok_factory,
        )
        .expect("a working factory must publish");
        assert!(matches!(published, Published::Run { .. }));

        let current = tasks
            .map()
            .get("task")
            .expect("new attempt published")
            .clone();
        assert!(Arc::ptr_eq(&current, &newer_context));
        assert_eq!(
            running.get_state(),
            curvine_model::WorkerTaskState::Canceled,
            "the replaced attempt must be canceled"
        );
        assert_eq!(admitted.load(Ordering::Acquire), 2);
    }

    /// A duplicate attempt is neither admitted nor rebuilt.
    #[test]
    fn a_duplicate_submission_builds_no_executor() {
        let tasks = TaskStore::new();
        let admitted = Arc::new(AtomicUsize::new(0));
        let running = TaskContext::new(task(1, 1));
        tasks.map().insert("task".to_string(), Arc::new(running));
        assert!(reserve_slot(&admitted, 8).is_ok());

        let duplicate = task(1, 1);
        let published = publish(
            &tasks,
            || admit_task(&admitted, 8, ResourceClass::Network, None),
            &envelope(&duplicate),
            Arc::new(TaskContext::new(duplicate.clone())),
            || panic!("a duplicate must not reserve retention"),
            || panic!("a duplicate must not build an executor"),
        )
        .expect("a duplicate is not an error");
        assert!(matches!(published, Published::Duplicate));
        assert_eq!(admitted.load(Ordering::Acquire), 1);
    }

    #[test]
    fn retention_backpressure_does_not_publish_or_cancel_an_attempt() {
        for replacing in [false, true] {
            let tasks = TaskStore::new();
            let admitted = Arc::new(AtomicUsize::new(0));
            let running = Arc::new(TaskContext::new(task(1, 1)));
            running.update_state(WorkerTaskState::Loading, "running");
            if replacing {
                tasks.map().insert("task".into(), running.clone());
            }
            let newer = task(1, 2);
            let result = publish(
                &tasks,
                || admit_task(&admitted, 8, ResourceClass::Network, None),
                &envelope(&newer),
                Arc::new(TaskContext::new(newer.clone())),
                || Err(TaskSubmitResult::retention_full(1)),
                || panic!("backpressure must not build an executor"),
            )
            .unwrap();
            let Published::Rejected(rejected) = result else {
                panic!("must reject")
            };
            assert!(rejected.retryable);
            assert_eq!(admitted.load(Ordering::Acquire), 0);
            if replacing {
                assert!(Arc::ptr_eq(tasks.get("task").unwrap().value(), &running));
                assert_eq!(running.get_state(), WorkerTaskState::Loading);
            } else {
                assert!(!tasks.contains("task"));
            }
        }
    }

    #[test]
    fn admission_backpressure_releases_retention() {
        let tasks = TaskStore::new();
        let admitted = Arc::new(AtomicUsize::new(1));
        let retention = Arc::new(tokio::sync::Semaphore::new(1));
        let submitted = task(1, 1);
        let result = publish(
            &tasks,
            || admit_task(&admitted, 1, ResourceClass::Network, None),
            &envelope(&submitted),
            Arc::new(TaskContext::new(submitted.clone())),
            || Ok(retention.clone().try_acquire_owned().unwrap()),
            || panic!("backpressure must not build an executor"),
        )
        .unwrap();
        assert!(matches!(
            result,
            Published::Rejected(TaskSubmitResult {
                retryable: true,
                ..
            })
        ));
        assert_eq!(retention.available_permits(), 1);
        assert_eq!(admitted.load(Ordering::Acquire), 1);
        assert!(!tasks.contains("task"));
    }

    #[test]
    fn admission_never_exceeds_the_limit_under_contention() {
        const LIMIT: usize = 8;
        const THREADS: usize = 32;

        let admitted = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(THREADS));
        let accepted = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let admitted = admitted.clone();
                let barrier = barrier.clone();
                let accepted = accepted.clone();
                thread::spawn(move || {
                    barrier.wait();
                    if reserve_slot(&admitted, LIMIT).is_ok() {
                        accepted.fetch_add(1, Ordering::AcqRel);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }

        assert_eq!(
            accepted.load(Ordering::Acquire),
            LIMIT,
            "exactly the configured number of slots may be handed out"
        );
        assert_eq!(admitted.load(Ordering::Acquire), LIMIT);
    }

    /// A panic inside the runner must not leak capacity: the slot is released by
    /// `Drop`, not by the code path that follows the runner.
    #[test]
    fn a_panicking_runner_still_releases_its_slot() {
        use super::AdmissionSlot;
        use std::panic::AssertUnwindSafe;

        let admitted = Arc::new(AtomicUsize::new(1));
        assert!(
            reserve_slot(&admitted, 1).is_err(),
            "the only slot is taken"
        );

        let guard = AdmissionSlot {
            admitted: admitted.clone(),
        };
        let released = std::panic::catch_unwind(AssertUnwindSafe(move || {
            let _guard = guard;
            panic!("runner blew up");
        }));
        assert!(released.is_err(), "the test did not panic");
        assert_eq!(
            admitted.load(Ordering::Acquire),
            0,
            "an unwinding runner left its admission slot reserved"
        );
    }

    #[test]
    fn a_released_slot_is_available_again() {
        let admitted = AtomicUsize::new(0);
        assert!(reserve_slot(&admitted, 1).is_ok());
        let rejected = reserve_slot(&admitted, 1).expect_err("queue is full");
        assert!(rejected.retryable);
        release_admission(&admitted);
        assert!(reserve_slot(&admitted, 1).is_ok());
    }

    #[test]
    fn a_full_queue_is_retryable_and_says_how_full() {
        let admitted = AtomicUsize::new(10);
        let rejected = reserve_slot(&admitted, 10).expect_err("queue is full");
        assert!(!rejected.accepted);
        assert!(
            rejected.retryable,
            "a full queue must be retryable; the task is fine, the worker is busy"
        );
        assert!(
            rejected.reject_reason.contains("10 tasks pending"),
            "reason should say how full the queue is: {}",
            rejected.reject_reason
        );
    }

    #[test]
    fn zero_disables_the_queue_limit() {
        let admitted = AtomicUsize::new(usize::MAX - 1);
        assert!(reserve_slot(&admitted, 0).is_ok());
    }

    #[test]
    fn a_verdict_rejection_is_not_retryable() {
        let rejected = TaskSubmitResult::rejected("stale transfer task");
        assert!(!rejected.accepted);
        assert!(!rejected.retryable);
    }
}

#[cfg(test)]
mod progress_feed_tests {
    use super::*;
    use curvine_model::{StorageType, TtlAction, WorkerAddress};

    fn task(id: &str) -> TransferTaskInfo {
        TransferTaskInfo {
            job: curvine_model::TransferJobInfo {
                job_id: "j".to_string(),
                source_path: "s3://bucket/".to_string(),
                target_path: "/cv/".to_string(),
                block_size: 0,
                replicas: 1,
                storage_type: StorageType::Disk,
                ttl_ms: 0,
                ttl_action: TtlAction::None,
                mount_info: Default::default(),
                create_time: 0,
                overwrite: None,
            },
            task_id: id.to_string(),
            worker: WorkerAddress::default(),
            source_path: format!("s3://bucket/{id}"),
            target_path: format!("/cv/{id}"),
            create_time: 0,
            source_read_plan_json: String::new(),
            source_meta: Default::default(),
            transfer_report: None,
        }
    }

    #[test]
    fn probe_sampling_uses_the_slower_report_interval() {
        use std::time::Duration;
        assert_eq!(
            probe_sample_interval(Duration::from_secs(2), Duration::from_secs(10)),
            Duration::from_secs(10)
        );
        assert_eq!(
            probe_sample_interval(Duration::from_secs(10), Duration::from_secs(2)),
            Duration::from_secs(10)
        );
    }

    #[test]
    fn sample_keys_are_scoped_to_run_and_attempt() {
        let mut info = task("same");
        info.transfer_report = Some(curvine_model::TransferTaskReportInfo {
            run_id: 7,
            attempt_id: 1,
            worker_id: 1,
            worker_session_id: "s".to_string(),
            report_target: String::new(),
            report_endpoints: Vec::new(),
        });
        let first = sample_key(&info);
        info.transfer_report.as_mut().unwrap().attempt_id = 2;
        assert_ne!(first, sample_key(&info));
    }

    #[test]
    fn progress_feed_ignores_finished_contexts() {
        let gate = InflightBytesGate::new(1024 * 1024);
        let store = TaskStore::new();
        let sampled = Mutex::new(HashMap::new());
        let ctx = store.insert(task("finished"));
        ctx.update_progress(100, 1000, false);
        ctx.update_state(WorkerTaskState::Completed, "done");
        feed_task_progress(&gate, &store, &sampled, false);
        assert_eq!(gate.snapshot().completed_bytes, 0);
    }

    #[test]
    fn progress_feed_counts_only_new_bytes() {
        let gate = InflightBytesGate::new(1024 * 1024);
        let store = TaskStore::new();
        let sampled = Mutex::new(HashMap::new());
        let first = store.insert(task("t1"));
        let second = store.insert(task("t2"));

        first.update_progress(100, 1000, false);
        feed_task_progress(&gate, &store, &sampled, false);
        assert_eq!(gate.snapshot().completed_bytes, 100);

        first.update_progress(400, 1000, false);
        second.update_progress(50, 500, false);
        feed_task_progress(&gate, &store, &sampled, false);
        assert_eq!(gate.snapshot().completed_bytes, 450);

        feed_task_progress(&gate, &store, &sampled, false);
        assert_eq!(gate.snapshot().completed_bytes, 450);
    }

    #[test]
    fn the_budget_feed_counts_only_tasks_holding_quota() {
        let gate = InflightBytesGate::new(1024 * 1024);
        let store = TaskStore::new();
        let sampled = Mutex::new(HashMap::new());
        let budget = store.insert(task("budget"));
        budget.set_metering(TaskMetering::Budget);
        let local = store.insert(task("local"));
        // A task that copies nothing, such as a metadata-only resync task.
        let resync = store.insert(task("resync"));
        resync.set_metering(TaskMetering::Unmetered);
        for ctx in [&budget, &local, &resync] {
            ctx.update_progress(100, 1000, false);
        }

        feed_task_progress(&gate, &store, &sampled, true);
        assert_eq!(gate.snapshot().completed_bytes, 100);
        let keys: Vec<_> = sampled.lock().unwrap().keys().cloned().collect();
        assert_eq!(keys, vec![sample_key(&budget.info)]);
    }

    #[test]
    fn no_feed_counts_a_task_admitted_outside_the_gates() {
        let gate = InflightBytesGate::new(1024 * 1024);
        let store = TaskStore::new();
        let sampled = Mutex::new(HashMap::new());
        let resync = store.insert(task("resync"));
        resync.set_metering(TaskMetering::Unmetered);
        resync.update_progress(100, 1000, false);

        feed_task_progress(&gate, &store, &sampled, false);
        assert_eq!(gate.snapshot().completed_bytes, 0);
        assert!(sampled.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod managed_admission_tests {
    use super::*;
    use curvine_fs_api::RpcCode;
    use curvine_net::net::NetUtils;
    use curvine_rpc::handler::{HandlerService, MessageHandler};
    use curvine_rpc::message::{Message, MessageBuilder};
    use curvine_rpc::server::{RpcServer, ServerConf};
    use curvine_runtime::runtime::AsyncRuntime;
    use std::future::Future;
    use std::sync::atomic::AtomicBool;

    /// What a fake transfer service saw and what it answers.
    #[derive(Default)]
    struct FakeService {
        managed: AtomicBool,
        /// Answer without saying whether the service runs a budget.
        omit_managed: AtomicBool,
        requests: Mutex<Vec<SyncTransferWorkerRequest>>,
    }

    struct FakeHandler(Arc<FakeService>);

    impl MessageHandler for FakeHandler {
        type Error = FsError;

        fn handle(&self, msg: &Message) -> FsResult<Message> {
            assert_eq!(RpcCode::from(msg.code()), RpcCode::SyncTransferWorker);
            let request: SyncTransferWorkerRequest = msg.parse_header()?;
            self.0.requests.lock().unwrap().push(request);
            let managed = self.0.managed.load(Ordering::Relaxed);
            let answer = if self.0.omit_managed.load(Ordering::Relaxed) {
                // Neither "managed" nor "unmanaged", with a quota that no
                // reading of such an answer may apply.
                SyncTransferWorkerResponse {
                    managed: None,
                    quota_bytes: Some(1),
                    quota_streams: Some(1),
                    ..Default::default()
                }
            } else {
                SyncTransferWorkerResponse {
                    managed: Some(managed),
                    controller_id: managed.then(|| "controller-1".to_string()),
                    quota_bytes: managed.then_some(48 * 1024 * 1024),
                    quota_streams: managed.then_some(12),
                    sync_interval_ms: Some(100),
                    conflict: Some(false),
                }
            };
            Ok(MessageBuilder::success_with_header(msg, answer).build())
        }
    }

    struct FakeHandlerService(Arc<FakeService>);

    impl HandlerService for FakeHandlerService {
        type Item = FakeHandler;

        fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
            FakeHandler(self.0.clone())
        }
    }

    fn wait_for(what: &str, condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// A worker with the cluster-wide budget on that syncs with `service`
    /// every 100 ms once its quota sync is started. The runtime serves the
    /// fake service.
    fn managed_worker(service: &Arc<FakeService>) -> (Arc<AsyncRuntime>, TaskManager) {
        let rt = Arc::new(AsyncRuntime::single());
        let port = NetUtils::hold_available_port();
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 1;
        server_conf.worker_threads = 1;
        let server =
            RpcServer::with_rt(rt.clone(), server_conf, FakeHandlerService(service.clone()));
        let mut listener = server.start();
        rt.block_on(listener.wait_running()).unwrap();

        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![format!("127.0.0.1:{port}")];
        conf.transfer.global_adaptive_concurrency.enabled = true;
        conf.transfer.global_adaptive_concurrency.sync_interval = Duration::from_millis(100);
        let manager =
            TaskManager::with_rt(Arc::new(AsyncRuntime::single()), &conf, "session-1").unwrap();
        (rt, manager)
    }

    #[test]
    fn a_managed_worker_reports_to_the_service_and_applies_its_quota() {
        let service = Arc::new(FakeService::default());
        service.managed.store(true, Ordering::Relaxed);
        let (rt, mut manager) = managed_worker(&service);
        let admission = manager.managed.clone().expect("the worker is managed");
        // Closed until the service has answered: it does not know this worker
        // yet, so it cannot have sent it controlled work.
        assert_eq!(admission.bytes.target_bytes(), 0);
        assert_eq!(admission.streams.target_bytes(), 0);

        manager.start_quota_sync(42);
        wait_for("the first grant", || {
            admission.bytes.target_bytes() == 48 * 1024 * 1024
                && admission.streams.target_bytes() == 12
        });
        wait_for("a sync that echoes the controller", || {
            service
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request.controller_id.as_deref() == Some("controller-1"))
        });
        {
            let requests = service.requests.lock().unwrap();
            let first = &requests[0];
            assert_eq!(first.worker_id, Some(42));
            assert_eq!(first.worker_session_id.as_deref(), Some("session-1"));
            assert_eq!(first.seq, Some(1));
            assert_eq!(first.controller_id, None);
            assert_eq!(first.quota_bytes, Some(0));
            let echoed = requests
                .iter()
                .find(|request| request.controller_id.is_some())
                .unwrap();
            assert_eq!(echoed.quota_bytes, Some(48 * 1024 * 1024));
        }

        // A queued task is reported as queued, an admitted one as in flight,
        // a finished one as released.
        let price = TaskPrice {
            bytes: 16 * 1024 * 1024,
            streams: 4,
        };
        let mut task = ManagedTask::enqueue(admission.clone(), price);
        let report = |pick: fn(&SyncTransferWorkerRequest) -> bool| {
            service.requests.lock().unwrap().iter().any(pick)
        };
        wait_for("the queued task to be reported", || {
            report(|request| {
                request.queued_bytes == Some(16 * 1024 * 1024) && request.queued_streams == Some(4)
            })
        });
        let streams = rt.block_on(admission.streams.acquire(price.streams));
        let bytes = rt.block_on(admission.bytes.acquire(price.bytes));
        task.dequeue();
        wait_for("the running task to be reported", || {
            report(|request| {
                request.used_bytes == Some(16 * 1024 * 1024)
                    && request.used_streams == Some(4)
                    && request.queued_bytes == Some(0)
                    && request.max_task_bytes == Some(16 * 1024 * 1024)
                    && request.max_task_streams == Some(4)
            })
        });
        drop((streams, bytes, task));
        wait_for("the finished task to be reported", || {
            report(|request| {
                request.released_bytes_total == Some(16 * 1024 * 1024)
                    && request.released_tasks_total == Some(1)
                    && request.used_bytes == Some(0)
            })
        });

        // A service that runs no cluster-wide budget grants nothing, so the
        // worker opens its gates instead of waiting for a quota forever.
        service.managed.store(false, Ordering::Relaxed);
        wait_for("the gates to open", || {
            admission.bytes.target_bytes() == i64::MAX
                && admission.streams.target_bytes() == NO_STREAM_LIMIT
        });
    }

    #[test]
    fn an_answer_without_managed_is_a_failed_sync_that_keeps_the_quota() {
        let service = Arc::new(FakeService::default());
        service.managed.store(true, Ordering::Relaxed);
        let (_rt, mut manager) = managed_worker(&service);
        let admission = manager.managed.clone().expect("the worker is managed");
        manager.start_quota_sync(42);
        wait_for("the first grant", || {
            admission.bytes.target_bytes() == 48 * 1024 * 1024
                && admission.streams.target_bytes() == 12
        });

        let failed_syncs = || QUOTA_SYNC_FAILURES.as_ref().unwrap().get();
        let failed_before = failed_syncs();

        // Every report from index `seen` on is answered without the flag, and
        // the worker sends a report only once it is done with the previous
        // answer, so three such answers have been handled when a fourth
        // report arrives.
        service.omit_managed.store(true, Ordering::Relaxed);
        let seen = service.requests.lock().unwrap().len();
        wait_for("three answers without the flag to be handled", || {
            service.requests.lock().unwrap().len() > seen + 3
        });

        // Each was counted as a failed sync. The counter is the process's, so
        // other tests can only add to it.
        assert!(failed_syncs() >= failed_before + 3);

        // Taken for `false`, the answer would have opened the gates to the
        // local limits; taken for `true`, it would have set them to its quota
        // of 1 and replaced the controller.
        assert_eq!(admission.bytes.target_bytes(), 48 * 1024 * 1024);
        assert_eq!(admission.streams.target_bytes(), 12);
        let requests = service.requests.lock().unwrap();
        let last = requests.last().unwrap();
        assert_eq!(last.quota_bytes, Some(48 * 1024 * 1024));
        assert_eq!(last.controller_id.as_deref(), Some("controller-1"));
    }

    #[test]
    fn a_sync_answer_must_say_whether_the_service_runs_a_budget() {
        let answer = |managed| SyncTransferWorkerResponse {
            managed,
            quota_bytes: Some(1),
            ..Default::default()
        };
        assert!(checked_answer(answer(Some(true))).unwrap().0);
        assert!(!checked_answer(answer(Some(false))).unwrap().0);
        let err = checked_answer(answer(None)).unwrap_err();
        assert!(err.to_string().contains("missing managed"), "{err}");
    }

    #[test]
    fn a_task_canceled_while_queued_is_not_counted_as_released() {
        let admission = Arc::new(ManagedAdmission::new(i64::MAX, false));
        let task = ManagedTask::enqueue(
            admission.clone(),
            TaskPrice {
                bytes: 100,
                streams: 2,
            },
        );
        assert_eq!(admission.queued_bytes.load(Ordering::Acquire), 100);
        assert_eq!(admission.queued_streams.load(Ordering::Acquire), 2);
        assert_eq!(admission.live().max(), (100, 2));
        drop(task);
        assert_eq!(admission.queued_bytes.load(Ordering::Acquire), 0);
        assert_eq!(admission.queued_streams.load(Ordering::Acquire), 0);
        assert_eq!(admission.released_bytes.load(Ordering::Acquire), 0);
        assert_eq!(admission.released_tasks.load(Ordering::Acquire), 0);
        // The largest task follows the tasks the worker has now.
        assert_eq!(admission.live().max(), (0, 0));
    }

    fn poll_once<T>(rt: &AsyncRuntime, future: impl Future<Output = T>) -> Option<T> {
        rt.block_on(async {
            tokio::time::timeout(Duration::from_millis(100), future)
                .await
                .ok()
        })
    }

    #[test]
    fn a_task_holds_nothing_while_it_waits_for_quota_or_for_a_slot() {
        let rt = AsyncRuntime::single();
        let admission = Arc::new(ManagedAdmission::new(i64::MAX, false));
        let slots = Arc::new(Semaphore::new(1));
        let info = super::task_result_tests::sample_task();
        let enter =
            |bytes: i64| ManagedTask::enqueue(admission.clone(), TaskPrice { bytes, streams: 4 });
        let permits = |task: &ManagedTask| {
            acquire_execution_permits(
                slots.clone(),
                None,
                Some((admission.clone(), task.ticket, task.price.streams)),
                None,
                info.clone(),
                task.price.bytes,
            )
        };

        // Connections are on offer but bytes are not: the task takes nothing,
        // so the service does not see connections in use by a worker that
        // cannot run, and a task outside the budget still gets the slot.
        let mut first = enter(16);
        admission.streams.set_target(8);
        assert!(poll_once(&rt, permits(&first)).is_none());
        assert_eq!(admission.streams.used_bytes(), 0);
        assert_eq!(slots.available_permits(), 1);
        // The canceled wait left no waiter behind to keep the sync loop busy.
        assert_eq!(admission.bytes.waiters(), 0);
        assert_eq!(admission.streams.waiters(), 0);

        admission.bytes.set_target(16);
        let held = poll_once(&rt, permits(&first))
            .expect("the quota fits now")
            .unwrap();
        first.dequeue();
        assert_eq!(admission.streams.used_bytes(), 4);
        assert_eq!(admission.bytes.used_bytes(), 16);
        assert_eq!(slots.available_permits(), 0);

        // A second task: connections fit, bytes do not.
        let second = enter(16);
        assert!(poll_once(&rt, permits(&second)).is_none());
        assert_eq!(admission.streams.used_bytes(), 4);

        // Now its quota fits and the only count slot is taken: it must not
        // sit on quota the service would count as in use.
        admission.bytes.set_target(32);
        assert!(poll_once(&rt, permits(&second)).is_none());
        assert_eq!(admission.streams.used_bytes(), 4);
        assert_eq!(admission.bytes.used_bytes(), 16);

        drop(held);
        assert_eq!(admission.streams.used_bytes(), 0);
        assert_eq!(admission.bytes.used_bytes(), 0);
        assert_eq!(slots.available_permits(), 1);
    }

    #[test]
    fn quota_is_taken_in_arrival_order() {
        let rt = AsyncRuntime::single();
        let admission = Arc::new(ManagedAdmission::new(i64::MAX, false));
        admission.streams.set_target(100);
        admission.bytes.set_target(16);
        let slots = Arc::new(Semaphore::new(8));
        let info = super::task_result_tests::sample_task();
        let enter =
            |bytes: i64| ManagedTask::enqueue(admission.clone(), TaskPrice { bytes, streams: 4 });
        let permits = |task: &ManagedTask| {
            acquire_execution_permits(
                slots.clone(),
                None,
                Some((admission.clone(), task.ticket, task.price.streams)),
                None,
                info.clone(),
                task.price.bytes,
            )
        };

        let mut running = enter(8);
        let _held = poll_once(&rt, permits(&running)).unwrap().unwrap();
        running.dequeue();

        // A large task does not fit next to the running one. A small one
        // behind it would, and if it went ahead, and the next small one after
        // it, the large task would wait for as long as small ones keep coming.
        let large = enter(16);
        let mut small = enter(4);
        assert!(poll_once(&rt, permits(&large)).is_none());
        assert!(poll_once(&rt, permits(&small)).is_none());
        assert_eq!(admission.bytes.used_bytes(), 8);

        // The large task is canceled: the line moves on.
        drop(large);
        let _small_held = poll_once(&rt, permits(&small)).unwrap().unwrap();
        small.dequeue();
        assert_eq!(admission.bytes.used_bytes(), 12);
    }
}
