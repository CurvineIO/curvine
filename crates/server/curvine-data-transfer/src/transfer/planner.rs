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

use crate::common::UfsFactory;
use crate::concurrency::{task_price, task_uses_egress, TaskPrice};
use crate::job_worker_client::legacy_load_task_request;
use crate::transfer::planner_registry::PlannerRegistry;
use crate::transfer::{job_mount_snapshot, ClusterMetadataCache, MountSnapshot, TransferMetrics};
use async_trait::async_trait;
use curvine_client_core::file::CurvineFileSystem;
use curvine_config::{ClientConf, LoadTransferDefaults};
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::{FileSystem, ListStream, Path};
use curvine_model::ListOptions;
use curvine_model::{
    encode_task_envelope, FileStatus, MountInfo, TransferCommand, TransferJobInfo,
    TransferJobRecord, TransferKind, TransferSourcePlan, TransferState, TransferTaskInfo,
    TransferTaskRecord, TransferTaskReportInfo, TransferTaskState, WorkerInfo,
};
use curvine_proto::{SubmitTaskRequest, TaskEnvelopeProto};
use curvine_runtime::common::LocalTime;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::MissedTickBehavior;

const CV_LIST_PAGE_SIZE: usize = 1_000;

/// Longest gap between two progress reports of a plan that is advancing.
pub(super) const PLANNING_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// Steps (listed entries, refreshed statuses, finished listings) a tree walk
/// takes in one poll of its future before it yields.
const WALK_STEPS_PER_POLL: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlanningProgress {
    pub discovered_files: u64,
    pub discovered_size: i64,
}

pub type PlanningProgressSink = Arc<dyn Fn(PlanningProgress) + Send + Sync>;

pub(crate) fn report_planning_progress(
    progress: Option<&PlanningProgressSink>,
    discovered_files: u64,
    discovered_size: i64,
    last_progress: &mut Instant,
    force: bool,
) {
    if force
        || discovered_files.is_multiple_of(1024)
        || last_progress.elapsed() >= PLANNING_PROGRESS_INTERVAL
    {
        if let Some(sink) = progress {
            sink(PlanningProgress {
                discovered_files,
                discovered_size,
            });
        }
        *last_progress = Instant::now();
    }
}

pub struct PlannedTransfer {
    pub tasks: Vec<TransferTaskRecord>,
    pub total_size: i64,
    pub skipped_files: usize,
    pub skipped_size: i64,
    pub cv_metadata_epoch: Option<u64>,
    /// Kind-specific plan summary persisted as the job message; the default
    /// byte/file summary is used when `None`.
    pub message: Option<String>,
}

/// Scheduler-selected attempt data, shared by both wire encodings.
pub struct TaskDispatchContext<'a> {
    pub task: &'a TransferTaskRecord,
    pub worker: &'a WorkerInfo,
    pub attempt_id: u64,
    pub now_ms: i64,
    pub report_endpoints: &'a [String],
}

/// Batch-scoped payload encoder prepared from the persisted job.
pub type TaskPayloadBuilder =
    Box<dyn Fn(&TaskDispatchContext<'_>) -> FsResult<SubmitTaskRequest> + Send + Sync>;

/// Batch-scoped pricing of a task against the cluster-wide in-flight budget.
/// `None` for a task whose UFS traffic does not cross the shared egress.
pub type TaskPricer = Box<dyn Fn(&TransferTaskRecord) -> Option<TaskPrice> + Send + Sync>;

#[async_trait]
pub trait TransferPlannerPlugin: Send + Sync {
    /// Kinds this implementation handles.
    ///
    /// A method (not an associated constant) so the registry can keep planners
    /// behind `dyn TransferPlannerPlugin` while implementations still expose a
    /// `const KINDS` for compile-time checks.
    fn kinds(&self) -> &'static [TransferKind];

    /// Apply kind-specific checks after the service validates command identity.
    fn validate_options(&self, command: &TransferCommand) -> FsResult<()>;

    fn validate_direction(
        &self,
        command: &TransferCommand,
        source: &Path,
        target: &Path,
    ) -> FsResult<()>;

    /// Select a mount for the submission, if this planner requires one.
    fn submit_mount_snapshot(
        &self,
        _command: &TransferCommand,
        _cache: &ClusterMetadataCache,
    ) -> FsResult<Option<MountSnapshot>> {
        Ok(None)
    }

    /// Opt in to legacy CV cache repair on an idempotent resubmission.
    fn auto_repair_eligible(&self, _kind: TransferKind, _state: TransferState) -> bool {
        false
    }

    /// Worker capability required to dispatch tasks from this planner.
    fn task_type(&self, kind: TransferKind) -> TransferKind;

    async fn plan(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer>;

    /// Prepare, once per batch, how this planner's tasks are priced against
    /// the cluster-wide in-flight budget. The default is "not at all": a
    /// planner that does not say what its tasks hold is dispatched without it.
    fn prepare_task_pricer(
        &self,
        _job: &TransferJobRecord,
        _context: &PlannerContext,
    ) -> FsResult<Option<TaskPricer>> {
        Ok(None)
    }

    /// Whether tasks of one job can differ in being priced. When they cannot,
    /// a batch the budget has stopped is left Pending without pricing the
    /// rest of it.
    fn task_prices_differ(&self) -> bool {
        false
    }

    /// Prepare a payload encoder once per batch. New kinds use the job's spec
    /// version and the task's opaque spec bytes in the protobuf envelope.
    fn prepare_task_payload(
        &self,
        job: &TransferJobRecord,
        _context: &PlannerContext,
    ) -> FsResult<TaskPayloadBuilder> {
        let spec_version = job.spec_version;
        let task_type = self.task_type(job.kind);
        Ok(Box::new(move |dispatch| {
            let task = dispatch.task;
            let envelope = TaskEnvelopeProto {
                job_id: task.job_id.clone(),
                task_id: task.task_id.clone(),
                run_id: task.run_id,
                attempt_id: dispatch.attempt_id,
                worker_id: Some(dispatch.worker.worker_id()),
                worker_session_id: dispatch.worker.worker_session_id.clone(),
                spec_version,
                task_type: Some(task_type.into()),
                // Even an empty versioned spec is explicitly present.
                spec: Some(task.spec_blob.clone()),
                report_endpoints: dispatch.report_endpoints.to_vec(),
            };
            Ok(SubmitTaskRequest {
                task_type: task_type.into(),
                task_command: encode_task_envelope(&envelope)?,
            })
        }))
    }
}

/// Shared planning resources. Submission hooks do not require this context.
pub struct PlannerContext {
    master_fs: CurvineFileSystem,
    factory: Arc<UfsFactory>,
    cache: ClusterMetadataCache,
    client_conf: ClientConf,
    max_tasks_per_transfer: usize,
    ufs_limiter: Arc<UfsEndpointLimiter>,
    transfer_defaults: LoadTransferDefaults,
}

impl PlannerContext {
    pub(super) fn new(
        master_fs: CurvineFileSystem,
        factory: Arc<UfsFactory>,
        cache: ClusterMetadataCache,
        client_conf: ClientConf,
        max_tasks_per_transfer: usize,
        ufs_max_concurrency_per_endpoint: usize,
        transfer_defaults: LoadTransferDefaults,
    ) -> Self {
        Self {
            master_fs,
            factory,
            cache,
            client_conf,
            max_tasks_per_transfer,
            ufs_limiter: Arc::new(UfsEndpointLimiter::new(ufs_max_concurrency_per_endpoint)),
            transfer_defaults,
        }
    }

    pub fn filesystem(&self) -> &CurvineFileSystem {
        &self.master_fs
    }

    pub fn cluster_cache(&self) -> &ClusterMetadataCache {
        &self.cache
    }

    pub(crate) fn client_conf(&self) -> &ClientConf {
        &self.client_conf
    }

    pub(crate) fn max_tasks_per_transfer(&self) -> usize {
        self.max_tasks_per_transfer
    }

    async fn plan_load_export(
        &self,
        job: &TransferJobRecord,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        let mount = job_mount_snapshot(job, &self.cache)?;
        self.plan_once(job, mount, progress, false).await
    }

    async fn plan_once(
        &self,
        job: &TransferJobRecord,
        mut mount: MountInfo,
        progress: Option<&PlanningProgressSink>,
        file_only: bool,
    ) -> FsResult<PlannedTransfer> {
        // Transfer-service jobs are planned here, not by the master load planner,
        // so the `[job]` transfer tuning has to be injected before the mount is
        // handed to the UFS reader and to every task info.
        self.transfer_defaults.apply(&mut mount.properties);
        let command = transfer_command(job)?;
        if job.kind == TransferKind::Load && !command.files.is_empty() {
            return self.plan_file_list(job, mount, &command, progress).await;
        }
        let source = Path::from_str(&job.source_path)?;
        let target = Path::from_str(&job.target_path)?;
        let source_status = self.get_status(&source, &mount).await?;
        if file_only && source_status.is_dir {
            return Err(FsError::common("batch Load entries must be files"));
        }
        let incremental_load = job.kind == TransferKind::Load && !source.is_cv() && target.is_cv();
        let target_status = if incremental_load {
            self.get_optional_status(&target, &mount).await?
        } else {
            None
        };
        validate_transfer_target(&source_status, target_status.as_ref(), &target)?;
        if source_status.is_dir && !incremental_load {
            self.validate_directory_target(&target, &mount).await?;
        }

        let walk_source = MountSource {
            context: self,
            mount: &mount,
        };
        // A listing keeps its endpoint permit until its stream ends, so a
        // walk as wide as the limiter could hold every permit and the status
        // calls of other plans would queue behind its listings. Half of them
        // stay free of this walk. A Curvine source has no limiter; the same
        // bound caps the listings one plan sends to the master.
        let mut walk = TreeWalk::new(
            &walk_source,
            job,
            &source,
            &target,
            incremental_load,
            self.max_tasks_per_transfer,
            self.ufs_limiter.max_per_endpoint / 2,
        );
        // Batch entries are immutable files whose source status was just fetched.
        walk.refresh_stale_sources = !file_only;
        walk.run(source_status, target_status, progress).await
    }

    /// Plan an explicit file list: `source_path`/`target_path` are the roots,
    /// and each listed file is mapped by its path relative to the source root.
    async fn plan_file_list(
        &self,
        job: &TransferJobRecord,
        mount: MountInfo,
        command: &TransferCommand,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        let source = Path::from_str(&job.source_path)?;
        let target = Path::from_str(&job.target_path)?;
        if source.is_cv() || !target.is_cv() {
            return err_box!(
                "load requires a UFS source and Curvine target: {} -> {}",
                source.full_path(),
                target.full_path()
            );
        }
        self.validate_directory_target(&target, &mount).await?;
        let incremental_load = job.kind == TransferKind::Load && !source.is_cv() && target.is_cv();
        let mut tasks = Vec::new();
        let mut total_size = 0;
        let mut skipped_files = 0;
        let mut skipped_size = 0;
        let mut discovered_files = 0u64;
        let mut discovered_size = 0i64;
        let mut last_progress = Instant::now();

        let mut seen = HashSet::new();
        for raw in &command.files {
            let path = resolve_file_list_path(&source, raw)?;
            crate::transfer::service::reject_relative_segments(&path)?;
            if !seen.insert(path.full_path().to_string()) {
                continue;
            }
            let task_target = append_relative_path(&source, &target, &path)?;
            let status = self.get_status(&path, &mount).await?;
            if status.is_dir {
                return err_box!(
                    "file list entry {} is a directory; list files only",
                    path.full_path()
                );
            }
            discovered_files = discovered_files.saturating_add(1);
            discovered_size = discovered_size.saturating_add(status.len);
            report_planning_progress(
                progress,
                discovered_files,
                discovered_size,
                &mut last_progress,
                false,
            );
            let target_status = if incremental_load {
                self.get_optional_status(&task_target, &mount).await?
            } else {
                None
            };
            validate_transfer_target(&status, target_status.as_ref(), &task_target)?;
            let unchanged =
                if incremental_load && unchanged_load_target(&status, target_status.as_ref()) {
                    true
                } else if incremental_load
                    && needs_source_status_refresh(&status, target_status.as_ref())
                {
                    let current_source_status = self.get_status(&path, &mount).await?;
                    unchanged_load_target(&current_source_status, target_status.as_ref())
                } else {
                    false
                };
            if unchanged {
                skipped_files += 1;
                skipped_size += status.len;
                continue;
            }
            let task_id = format!("{}_task_{}", job.job_id, tasks.len());
            let source_read_plan_json = self.source_read_plan_json(&path, &status).await?;
            total_size += status.len;
            tasks.push(TransferTaskRecord {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                task_id,
                attempt_id: 0,
                source_path: path.clone_uri(),
                target_path: task_target.clone_uri(),
                worker_id: 0,
                worker_session_id: String::new(),
                source_read_plan_json,
                report_target_json: String::new(),
                state: TransferTaskState::Pending,
                progress: Default::default(),
                spec_blob: Vec::new(),
                result_json: String::new(),
                retry_count: 0,
                attempt_started_at: 0,
                last_report_at: 0,
                stale_deadline_at: 0,
                updated_at: LocalTime::mills() as i64,
            });
            if tasks.len() > self.max_tasks_per_transfer {
                return err_box!(
                    "Transfer {} files exceeds {}",
                    job.job_id,
                    self.max_tasks_per_transfer
                );
            }
        }

        report_planning_progress(
            progress,
            discovered_files,
            discovered_size,
            &mut last_progress,
            true,
        );

        Ok(PlannedTransfer {
            tasks,
            total_size,
            skipped_files,
            skipped_size,
            cv_metadata_epoch: None,
            message: None,
        })
    }

    async fn validate_directory_target(&self, target: &Path, mount: &MountInfo) -> FsResult<()> {
        match self.get_status(target, mount).await {
            Ok(status) if status.is_dir => Ok(()),
            Ok(_) => err_box!(
                "Transfer target {} is a file; refusing to transfer directory into file",
                target.full_path()
            ),
            Err(FsError::FileNotFound(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    pub(crate) fn transfer_job_info(
        &self,
        job: &TransferJobRecord,
        mount: &MountInfo,
    ) -> TransferJobInfo {
        // Scheduler-built tasks come through here with a mount snapshot, which
        // may not have been through plan_once().
        let mut mount = mount.clone();
        self.transfer_defaults.apply(&mut mount.properties);
        transfer_job_info(job, &mount, &self.client_conf)
    }

    pub(crate) async fn get_status(&self, path: &Path, mount: &MountInfo) -> FsResult<FileStatus> {
        if path.is_cv() {
            let start = Instant::now();
            let result = self.master_fs.get_status(path).await;
            record_metadata_operation("cv", "get_status", result.is_ok(), start);
            result
        } else {
            let _permit = self.ufs_limiter.acquire(mount).await?;
            // Started with the permit in hand: time queued on the limiter is
            // not UFS latency.
            let start = Instant::now();
            let result = match self.factory.get_ufs(mount) {
                Ok(ufs) => ufs.get_status(path).await,
                Err(err) => Err(err),
            };
            record_metadata_operation("ufs", "get_status", result.is_ok(), start);
            result
        }
    }

    pub(crate) async fn get_optional_status(
        &self,
        path: &Path,
        mount: &MountInfo,
    ) -> FsResult<Option<FileStatus>> {
        match self.get_status(path, mount).await {
            Ok(status) => Ok(Some(status)),
            Err(FsError::FileNotFound(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn list_stream(&self, path: &Path, mount: &MountInfo) -> FsResult<ListStream> {
        if path.is_cv() {
            let start = Instant::now();
            let result = self
                .master_fs
                .list_stream(
                    path,
                    ListOptions {
                        limit: Some(CV_LIST_PAGE_SIZE),
                        ..Default::default()
                    },
                )
                .await;
            record_metadata_operation("cv", "list_stream", result.is_ok(), start);
            result
        } else {
            // The UFS lister is lazy: its pages are fetched while the stream is
            // polled, so the permit lives as long as the stream to bound the
            // LIST requests in flight per endpoint. A caller must drop the
            // stream before it waits for another permit of the same endpoint.
            let permit = self.ufs_limiter.acquire(mount).await?;
            let start = Instant::now();
            let result = match self.factory.get_ufs(mount) {
                Ok(ufs) => ufs.list_stream(path, ListOptions::default()).await,
                Err(err) => Err(err),
            };
            record_metadata_operation("ufs", "list_stream", result.is_ok(), start);
            result.map(|stream| {
                ListStream::new(stream.map(move |entry| {
                    let _held = &permit;
                    entry
                }))
            })
        }
    }

    async fn source_read_plan_json(&self, path: &Path, source: &FileStatus) -> FsResult<String> {
        let blocks = if path.is_cv() {
            let start = Instant::now();
            let blocks = self.master_fs.get_block_locations(path).await;
            record_metadata_operation("cv", "get_block_locations", blocks.is_ok(), start);
            Some(blocks?)
        } else {
            None
        };
        serde_json::to_string(&TransferSourcePlan {
            source: source.clone(),
            blocks,
        })
        .map_err(|_| {
            FsError::common(format!(
                "Unable to prepare the source read plan for {}",
                path.full_path()
            ))
        })
    }
}

/// Metadata operations of one tree walk. The planner backs them with the
/// master and the mount's UFS; tests substitute an in-memory tree.
pub(super) trait WalkSource: Sync {
    fn list_stream(&self, path: &Path) -> impl Future<Output = FsResult<ListStream>> + Send;

    fn get_status(&self, path: &Path) -> impl Future<Output = FsResult<FileStatus>> + Send;

    fn source_read_plan_json(
        &self,
        path: &Path,
        source: &FileStatus,
    ) -> impl Future<Output = FsResult<String>> + Send;
}

struct MountSource<'a> {
    context: &'a PlannerContext,
    mount: &'a MountInfo,
}

impl WalkSource for MountSource<'_> {
    async fn list_stream(&self, path: &Path) -> FsResult<ListStream> {
        self.context.list_stream(path, self.mount).await
    }

    async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        self.context.get_status(path, self.mount).await
    }

    async fn source_read_plan_json(&self, path: &Path, source: &FileStatus) -> FsResult<String> {
        self.context.source_read_plan_json(path, source).await
    }
}

/// A source directory waiting to be listed.
struct PendingDir {
    path: String,
    target_exists: bool,
}

/// A listed file whose skip decision needs a fresh source status.
struct StaleCandidate {
    status: FileStatus,
    path: Path,
    task_target: Path,
    target: FileStatus,
}

#[derive(Default)]
struct WalkTotals {
    tasks: Vec<TransferTaskRecord>,
    total_size: i64,
    skipped_files: usize,
    skipped_size: i64,
    discovered_files: u64,
    discovered_size: i64,
}

/// Breadth-first walk of a source tree that lists up to `fan_out` (at least
/// one) directories at a time. The listings are polled by the walk's own
/// future, so dropping it (the plan was cancelled, or another listing failed)
/// stops all of them.
pub(super) struct TreeWalk<'a, S> {
    source: &'a S,
    job: &'a TransferJobRecord,
    source_root: &'a Path,
    target_root: &'a Path,
    incremental_load: bool,
    pub(super) refresh_stale_sources: bool,
    max_tasks: usize,
    fan_out: usize,
    totals: Mutex<WalkTotals>,
    poll_budget: AtomicUsize,
}

impl<'a, S: WalkSource> TreeWalk<'a, S> {
    pub(super) fn new(
        source: &'a S,
        job: &'a TransferJobRecord,
        source_root: &'a Path,
        target_root: &'a Path,
        incremental_load: bool,
        max_tasks: usize,
        fan_out: usize,
    ) -> Self {
        Self {
            source,
            job,
            source_root,
            target_root,
            incremental_load,
            refresh_stale_sources: true,
            max_tasks,
            fan_out: fan_out.max(1),
            totals: Mutex::default(),
            poll_budget: AtomicUsize::new(0),
        }
    }

    pub(super) async fn run(
        self,
        root: FileStatus,
        root_target: Option<FileStatus>,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        let mut walk = pin!(self.walk(root, root_target, progress));
        // A source that never suspends (a local directory) would keep this
        // future ready, and the scheduler could not renew the plan lease.
        // Every poll gets a fresh budget; `step` yields once it is spent, in
        // each listing, so the walk as a whole returns to the runtime.
        poll_fn(|cx| {
            self.poll_budget
                .store(WALK_STEPS_PER_POLL, Ordering::Relaxed);
            walk.as_mut().poll(cx)
        })
        .await
    }

    async fn walk(
        &self,
        root: FileStatus,
        root_target: Option<FileStatus>,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        // Only directories wait here: a listed file becomes its task or its
        // skip while its directory is being listed.
        let mut frontier = VecDeque::new();
        if root.is_dir {
            frontier.push_back(PendingDir {
                path: root.path,
                target_exists: root_target.is_some(),
            });
        } else {
            let mut stale = Vec::new();
            self.visit_file(root, root_target.as_ref(), &mut stale)
                .await?;
            self.visit_stale(stale).await?;
        }

        let mut listings = FuturesUnordered::new();
        let mut report = tokio::time::interval_at(
            tokio::time::Instant::now() + PLANNING_PROGRESS_INTERVAL,
            PLANNING_PROGRESS_INTERVAL,
        );
        report.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut listed_dirs = 0u64;
        let mut reported_activity = 0u64;
        loop {
            while listings.len() < self.fan_out {
                let Some(dir) = frontier.pop_front() else {
                    break;
                };
                listings.push(self.list_dir(dir));
            }
            let listed = tokio::select! {
                biased;
                _ = report.tick() => {
                    // The timer bounds the sink to one update per interval. It
                    // reports whenever the walk moved, so a stretch of
                    // directories without files still refreshes the reported
                    // state; a listing that is stuck does not.
                    let discovered = self.discovered();
                    let activity = listed_dirs.saturating_add(discovered.discovered_files);
                    if activity != reported_activity {
                        reported_activity = activity;
                        if let Some(sink) = progress {
                            sink(discovered);
                        }
                    }
                    continue;
                }
                listed = listings.next() => listed,
            };
            let Some(subdirs) = listed.transpose()? else {
                break;
            };
            frontier.extend(subdirs);
            listed_dirs += 1;
            self.step().await;
        }

        if let Some(sink) = progress {
            sink(self.discovered());
        }
        let totals = std::mem::take(&mut *self.totals.lock());
        Ok(PlannedTransfer {
            tasks: totals.tasks,
            total_size: totals.total_size,
            skipped_files: totals.skipped_files,
            skipped_size: totals.skipped_size,
            cv_metadata_epoch: None,
            message: None,
        })
    }

    /// List one directory, planning its files as they arrive, and return its
    /// subdirectories.
    async fn list_dir(&self, dir: PendingDir) -> FsResult<Vec<PendingDir>> {
        let path = Path::from_str(&dir.path)?;
        let target_children = if self.incremental_load && dir.target_exists {
            let target_path = append_relative_path(self.source_root, self.target_root, &path)?;
            let mut children = HashMap::new();
            let mut stream = self.source.list_stream(&target_path).await?;
            while let Some(status) = stream.next().await {
                let status = status?;
                self.step().await;
                children.insert(status.name.clone(), status);
            }
            children
        } else {
            HashMap::new()
        };

        let mut subdirs = Vec::new();
        let mut stale = Vec::new();
        let mut stream = self.source.list_stream(&path).await?;
        while let Some(child) = stream.next().await {
            let child = child?;
            self.step().await;
            let target_status = target_children.get(&child.name);
            if child.is_dir {
                subdirs.push(PendingDir {
                    path: child.path,
                    target_exists: target_status.is_some(),
                });
                continue;
            }
            {
                let mut totals = self.totals.lock();
                totals.discovered_files = totals.discovered_files.saturating_add(1);
                totals.discovered_size = totals.discovered_size.saturating_add(child.len);
            }
            self.visit_file(child, target_status, &mut stale).await?;
        }
        // A UFS listing holds its endpoint permit until the stream is dropped
        // and a status refresh takes a permit of the same endpoint. Refreshing
        // under the stream could leave every permit with a listing that waits
        // for a second one.
        drop(stream);
        self.visit_stale(stale).await?;
        Ok(subdirs)
    }

    /// Skip or plan a listed file. A file whose decision needs a fresh source
    /// status is handed back in `stale` instead.
    async fn visit_file(
        &self,
        status: FileStatus,
        target_status: Option<&FileStatus>,
        stale: &mut Vec<StaleCandidate>,
    ) -> FsResult<()> {
        let path = Path::from_str(&status.path)?;
        let task_target = append_relative_path(self.source_root, self.target_root, &path)?;
        validate_transfer_target(&status, target_status, &task_target)?;
        if self.incremental_load {
            if unchanged_load_target(&status, target_status) {
                self.skip(&status);
                return Ok(());
            }
            if let Some(target) = target_status.filter(|target| {
                self.refresh_stale_sources && needs_source_status_refresh(&status, Some(target))
            }) {
                stale.push(StaleCandidate {
                    target: target.clone(),
                    status,
                    path,
                    task_target,
                });
                return Ok(());
            }
        }
        self.push_task(&path, &task_target, &status).await
    }

    async fn visit_stale(&self, stale: Vec<StaleCandidate>) -> FsResult<()> {
        for file in stale {
            self.step().await;
            let current = self.source.get_status(&file.path).await?;
            if unchanged_load_target(&current, Some(&file.target)) {
                self.skip(&file.status);
            } else {
                self.push_task(&file.path, &file.task_target, &file.status)
                    .await?;
            }
        }
        Ok(())
    }

    /// Take one step from the budget of the current poll. Once it is spent the
    /// caller yields, and so does every other listing at its next step; the
    /// next poll of the walk starts a new budget.
    async fn step(&self) {
        // One task polls the whole walk, so load and store cannot interleave.
        match self.poll_budget.load(Ordering::Relaxed) {
            0 => tokio::task::yield_now().await,
            left => self.poll_budget.store(left - 1, Ordering::Relaxed),
        }
    }

    fn skip(&self, status: &FileStatus) {
        let mut totals = self.totals.lock();
        totals.skipped_files += 1;
        totals.skipped_size += status.len;
    }

    async fn push_task(
        &self,
        path: &Path,
        task_target: &Path,
        status: &FileStatus,
    ) -> FsResult<()> {
        let source_read_plan_json = self.source.source_read_plan_json(path, status).await?;
        // Listings finish in any order; the index is taken under the lock, so
        // task ids stay unique and dense whatever the order.
        let mut totals = self.totals.lock();
        let task_id = format!("{}_task_{}", self.job.job_id, totals.tasks.len());
        totals.total_size += status.len;
        totals.tasks.push(TransferTaskRecord {
            job_id: self.job.job_id.clone(),
            run_id: self.job.run_id,
            task_id,
            attempt_id: 0,
            source_path: path.clone_uri(),
            target_path: task_target.clone_uri(),
            worker_id: 0,
            worker_session_id: String::new(),
            source_read_plan_json,
            report_target_json: String::new(),
            state: TransferTaskState::Pending,
            progress: Default::default(),
            spec_blob: Vec::new(),
            result_json: String::new(),
            retry_count: 0,
            attempt_started_at: 0,
            last_report_at: 0,
            stale_deadline_at: 0,
            updated_at: LocalTime::mills() as i64,
        });
        if totals.tasks.len() > self.max_tasks {
            return err_box!(
                "Transfer {} files exceeds {}",
                self.job.job_id,
                self.max_tasks
            );
        }
        Ok(())
    }

    fn discovered(&self) -> PlanningProgress {
        let totals = self.totals.lock();
        PlanningProgress {
            discovered_files: totals.discovered_files,
            discovered_size: totals.discovered_size,
        }
    }
}

#[derive(Clone)]
pub struct TransferPlanner {
    registry: Arc<PlannerRegistry>,
    context: Arc<PlannerContext>,
}

impl TransferPlanner {
    pub fn new(
        master_fs: CurvineFileSystem,
        factory: Arc<UfsFactory>,
        cache: ClusterMetadataCache,
        client_conf: ClientConf,
        max_tasks_per_transfer: usize,
        ufs_max_concurrency_per_endpoint: usize,
        transfer_defaults: LoadTransferDefaults,
    ) -> Self {
        Self {
            registry: PlannerRegistry::with_builtin(),
            context: Arc::new(PlannerContext::new(
                master_fs,
                factory,
                cache,
                client_conf,
                max_tasks_per_transfer,
                ufs_max_concurrency_per_endpoint,
                transfer_defaults,
            )),
        }
    }

    pub fn with_planner_registry(mut self, registry: Arc<PlannerRegistry>) -> Self {
        self.registry = registry;
        self
    }

    pub async fn plan(
        &self,
        job: &TransferJobRecord,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        self.registry
            .get(job.kind)?
            .plan(job, &self.context, progress)
            .await
    }

    pub(super) async fn plan_batch_file(
        &self,
        job: &TransferJobRecord,
    ) -> FsResult<PlannedTransfer> {
        let mount = job_mount_snapshot(job, &self.context.cache)?;
        self.context.plan_once(job, mount, None, true).await
    }

    pub(crate) fn prepare_task_payload(
        &self,
        job: &TransferJobRecord,
    ) -> FsResult<TaskPayloadBuilder> {
        self.registry
            .get(job.kind)?
            .prepare_task_payload(job, &self.context)
    }

    pub(crate) fn prepare_task_pricer(
        &self,
        job: &TransferJobRecord,
    ) -> FsResult<Option<TaskPricer>> {
        self.registry
            .get(job.kind)?
            .prepare_task_pricer(job, &self.context)
    }

    pub(crate) fn task_prices_differ(&self, kind: TransferKind) -> FsResult<bool> {
        Ok(self.registry.get(kind)?.task_prices_differ())
    }

    pub(crate) fn task_type(&self, kind: TransferKind) -> FsResult<TransferKind> {
        Ok(self.registry.get(kind)?.task_type(kind))
    }

    pub fn registry(&self) -> Arc<PlannerRegistry> {
        self.registry.clone()
    }
}

/// Compatibility rules for the existing Load and Export kinds.
pub struct LoadExportPlanner;

impl LoadExportPlanner {
    pub const KINDS: &'static [TransferKind] = &[TransferKind::Load, TransferKind::Export];
}

#[async_trait]
impl TransferPlannerPlugin for LoadExportPlanner {
    fn kinds(&self) -> &'static [TransferKind] {
        Self::KINDS
    }

    fn validate_options(&self, command: &TransferCommand) -> FsResult<()> {
        let Some(value) = command.options.get(TransferCommand::REPLICAS_OPTION) else {
            return Ok(());
        };
        if command.kind != TransferKind::Load {
            return Err(FsError::common(
                "replicas is supported only for load transfers",
            ));
        }
        match value.parse::<i32>() {
            Ok(replicas) if replicas > 0 => Ok(()),
            _ => Err(FsError::common(
                "transfer replicas must be a positive integer",
            )),
        }
    }

    fn validate_direction(
        &self,
        command: &TransferCommand,
        source: &Path,
        target: &Path,
    ) -> FsResult<()> {
        let load = command.kind == TransferKind::Load;
        if source.is_cv() != load && target.is_cv() == load {
            Ok(())
        } else {
            Err(FsError::common(format!(
                "Invalid {:?} direction: source={}, target={}",
                command.kind, command.source_path, command.target_path
            )))
        }
    }

    fn submit_mount_snapshot(
        &self,
        command: &TransferCommand,
        cache: &ClusterMetadataCache,
    ) -> FsResult<Option<MountSnapshot>> {
        let source = Path::from_str(&command.source_path)?;
        let target = Path::from_str(&command.target_path)?;
        cache
            .find_mount_with_refresh(command.kind, &source, &target, |mount| {
                matches_load_export_mount(command.kind, &source, &target, mount)
            })
            .map(Some)
    }

    fn auto_repair_eligible(&self, kind: TransferKind, state: TransferState) -> bool {
        kind == TransferKind::Load
            && matches!(
                state,
                TransferState::Completed | TransferState::PartialSuccess
            )
    }

    fn task_type(&self, kind: TransferKind) -> TransferKind {
        if kind == TransferKind::Load {
            TransferKind::Load
        } else {
            TransferKind::Export
        }
    }

    async fn plan(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        context.plan_load_export(job, progress).await
    }

    fn prepare_task_pricer(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
    ) -> FsResult<Option<TaskPricer>> {
        let mount = job_mount_snapshot(job, &context.cache)?;
        let job_info = context.transfer_job_info(job, &mount);
        Ok(Some(Box::new(move |task| {
            // The same task description the worker prices, so the scheduler
            // and the worker's gate agree on what the task holds.
            let source_meta =
                serde_json::from_str::<TransferSourcePlan>(&task.source_read_plan_json)
                    .map(|plan| plan.source)
                    .unwrap_or_default();
            let info = TransferTaskInfo {
                job: job_info.clone(),
                task_id: task.task_id.clone(),
                worker: Default::default(),
                source_path: task.source_path.clone(),
                target_path: task.target_path.clone(),
                create_time: 0,
                source_read_plan_json: String::new(),
                source_meta,
                transfer_report: None,
            };
            task_uses_egress(&info).then(|| task_price(&info))
        })))
    }

    fn prepare_task_payload(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
    ) -> FsResult<TaskPayloadBuilder> {
        let mount = job_mount_snapshot(job, &context.cache)?;
        let job_info = context.transfer_job_info(job, &mount);
        let kind = job.kind;
        Ok(Box::new(move |dispatch| {
            let task = dispatch.task;
            let worker = dispatch.worker;
            let source_meta =
                serde_json::from_str::<TransferSourcePlan>(&task.source_read_plan_json)
                    .map(|plan| plan.source)
                    .unwrap_or_default();
            legacy_load_task_request(
                kind,
                &TransferTaskInfo {
                    job: job_info.clone(),
                    task_id: task.task_id.clone(),
                    worker: worker.address.clone(),
                    source_path: task.source_path.clone(),
                    target_path: task.target_path.clone(),
                    create_time: dispatch.now_ms,
                    source_read_plan_json: task.source_read_plan_json.clone(),
                    source_meta,
                    transfer_report: Some(TransferTaskReportInfo {
                        run_id: task.run_id,
                        attempt_id: dispatch.attempt_id,
                        worker_id: worker.worker_id(),
                        worker_session_id: worker.worker_session_id.clone(),
                        report_target: dispatch
                            .report_endpoints
                            .first()
                            .cloned()
                            .unwrap_or_default(),
                        report_endpoints: dispatch.report_endpoints.to_vec(),
                    }),
                },
            )
        }))
    }
}

pub(crate) fn matches_load_export_mount(
    kind: TransferKind,
    source: &Path,
    target: &Path,
    mount: &MountInfo,
) -> bool {
    let (ufs, cv) = match kind {
        TransferKind::Load | TransferKind::Resync => (source, target),
        TransferKind::Export => (target, source),
    };
    Path::has_prefix(ufs.display_path(), &mount.ufs_path)
        && Path::has_prefix(cv.display_path(), &mount.cv_path)
}

/// `--file-list` entries are relative to the source root unless they carry
/// their own scheme. Resolve a bare `a.parquet` against `source` before the
/// containment check; otherwise it would be parsed as a Curvine path.
pub(crate) fn resolve_file_list_path(source: &Path, raw: &str) -> FsResult<Path> {
    if raw.contains("://") {
        Ok(Path::from_str(raw)?)
    } else {
        Ok(Path::from_str(format!(
            "{}/{}",
            source.full_path().trim_end_matches('/'),
            raw.trim_start_matches('/')
        ))?)
    }
}

pub(crate) fn unchanged_load_target(source: &FileStatus, target: Option<&FileStatus>) -> bool {
    let Some(target) = target else {
        return false;
    };
    !target.is_dir && target.is_complete() && target.cv_valid(Some(source))
}

pub(crate) fn needs_source_status_refresh(
    source: &FileStatus,
    target: Option<&FileStatus>,
) -> bool {
    let Some(target) = target else {
        return false;
    };
    !target.is_dir
        && target.is_complete()
        && target.cv_valid(None)
        && target.len == source.len
        && target.storage_policy.ufs_mtime != source.mtime
}

fn validate_transfer_target(
    source: &FileStatus,
    target: Option<&FileStatus>,
    target_path: &Path,
) -> FsResult<()> {
    let Some(target) = target else {
        return Ok(());
    };
    if source.is_dir && !target.is_dir {
        return err_box!(
            "Transfer target {} is a file; refusing to transfer directory into file",
            target_path.full_path()
        );
    }
    if !source.is_dir && target.is_dir {
        return err_box!(
            "Transfer target {} is a directory; refusing to overwrite directory with file",
            target_path.full_path()
        );
    }
    Ok(())
}

pub(crate) fn transfer_job_info(
    job: &TransferJobRecord,
    mount: &MountInfo,
    client_conf: &ClientConf,
) -> TransferJobInfo {
    let command = transfer_command(job).ok();
    let overwrite = command
        .as_ref()
        .map(|command| command.overwrite())
        .unwrap_or(true);
    TransferJobInfo {
        job_id: job.job_id.clone(),
        source_path: job.source_path.clone(),
        target_path: job.target_path.clone(),
        replicas: command
            .as_ref()
            .and_then(|command| command.replicas())
            .or(mount.replicas)
            .unwrap_or(client_conf.replicas),
        block_size: command
            .as_ref()
            .and_then(|command| command.block_size())
            .or(mount.block_size)
            .unwrap_or(client_conf.block_size),
        storage_type: command
            .as_ref()
            .and_then(|command| command.storage_type())
            .or(mount.storage_type)
            .unwrap_or(client_conf.storage_type),
        ttl_ms: command
            .as_ref()
            .and_then(|command| command.ttl_ms())
            .unwrap_or(mount.ttl_ms),
        // A command option must never turn an fs_mode mount's export into a
        // delete: the TTL executor journals a Delete and the UFS replay would
        // delete the object. Only a cache-mode mount may carry Delete.
        ttl_action: if mount.write_type == curvine_model::WriteType::FsMode {
            mount.ttl_action
        } else {
            command
                .as_ref()
                .and_then(|command| command.ttl_action())
                .unwrap_or(mount.ttl_action)
        },
        mount_info: mount.clone(),
        create_time: job.created_at,
        overwrite: Some(overwrite),
    }
}

struct UfsEndpointLimiter {
    max_per_endpoint: usize,
    semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
}

impl UfsEndpointLimiter {
    fn new(max_per_endpoint: usize) -> Self {
        Self {
            max_per_endpoint,
            semaphores: Mutex::new(HashMap::new()),
        }
    }

    async fn acquire(&self, mount: &MountInfo) -> FsResult<OwnedSemaphorePermit> {
        let endpoint = ufs_endpoint_key(mount);
        let semaphore = {
            let mut semaphores = self.semaphores.lock();
            semaphores
                .entry(endpoint)
                .or_insert_with(|| Arc::new(Semaphore::new(self.max_per_endpoint)))
                .clone()
        };
        semaphore
            .acquire_owned()
            .await
            .map_err(|_| FsError::common("Transfer planning is stopping; retry shortly"))
    }
}

fn ufs_endpoint_key(mount: &MountInfo) -> String {
    let Ok(path) = Path::from_str(&mount.ufs_path) else {
        return mount.ufs_path.clone();
    };
    match path.scheme() {
        Some("file") => "file://".to_string(),
        Some(scheme) => format!("{}://{}", scheme, path.authority().unwrap_or("")),
        None => mount.ufs_path.clone(),
    }
}

fn record_metadata_operation(
    source: &'static str,
    operation: &'static str,
    success: bool,
    start: Instant,
) {
    if let Ok(metrics) = TransferMetrics::get() {
        metrics.observe_metadata_operation(
            source,
            operation,
            if success { "success" } else { "error" },
            start.elapsed().as_micros(),
        );
    }
}

pub(crate) fn append_relative_path(
    source_root: &Path,
    target_root: &Path,
    source: &Path,
) -> FsResult<Path> {
    let source_root_text = normalized_path_text(source_root);
    let source_text = normalized_path_text(source);
    let target_root_text = normalized_path_text(target_root);
    let source_root_prefix = if source_root_text == "/" {
        "/".to_string()
    } else {
        format!("{}/", source_root_text.trim_end_matches('/'))
    };

    let relative = if source_text == source_root_text {
        ""
    } else {
        source_text
            .strip_prefix(source_root_prefix.as_str())
            .ok_or_else(|| {
                FsError::common(format!(
                    "Source path {} is not under transfer root {}",
                    source.full_path(),
                    source_root.full_path()
                ))
            })?
    };

    let target = if relative.is_empty() {
        target_root_text
    } else {
        format!("{}/{}", target_root_text.trim_end_matches('/'), relative)
    };
    Ok(Path::from_str(target)?)
}

pub(crate) fn transfer_command(job: &TransferJobRecord) -> FsResult<TransferCommand> {
    serde_json::from_str(&job.command_json).map_err(|_| {
        FsError::common(format!(
            "Stored transfer command for job {} is invalid",
            job.job_id
        ))
    })
}

fn normalized_path_text(path: &Path) -> String {
    if path.is_cv() {
        path.path().trim_end_matches('/').to_string()
    } else {
        path.full_path().trim_end_matches('/').to_string()
    }
}
