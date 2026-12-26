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

use std::collections::HashMap;
use std::sync::{mpsc, Arc};

use crossbeam::channel;
use curvine_config::DEFAULT_ENABLED_TRANSFER_KINDS;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_model::{
    summarize_transfer_tasks, FileStatus, MountInfo, TransferCommand, TransferJobRecord,
    TransferKind, TransferListFilter, TransferProgress, TransferState, TransferTaskCounts,
    TransferTaskRecord, TransferTaskReport, TransferTaskState, WorkerAddress,
};
use curvine_proto::{
    ListTransferTenantsRequest, ListTransferTenantsResponse, ListTransfersRequest,
    ListTransfersResponse, SetTransferConcurrencyTargetRequest,
    SetTransferConcurrencyTargetResponse, SubmitTransferRequest, SyncTransferWorkerRequest,
    SyncTransferWorkerResponse, TransferConcurrencyRequest, TransferConcurrencyResponse,
    TransferJobStatusProto, TransferProgressProto, TransferTaskReportRequest,
    TransferTaskStateProto, TransferTaskStatusProto, TransferTaskSummaryProto,
    TransferTenantSummaryProto,
};
use curvine_runtime::common::LocalTime;
use curvine_runtime::common::SerdeUtils;
use log::{info, warn};
use parking_lot::Mutex;
use prost::Message;
use std::time::{Duration, Instant};
use uuid::Uuid;

use super::task_result::StoredTaskResult;
use crate::concurrency::{
    ConcurrencyController, ControllerSnapshot, LimitsUpdate, Refused, WorkerUsage,
};
use crate::transfer::{ClusterMetadataCache, PlannerRegistry, TransferMetrics, TransferStore};

const PROGRESS_REPORT_COALESCE_BATCH: usize = 256;

const TRANSFER_PROTOCOL_VERSION: u32 = 1;
const TRANSFER_FILES_PROTOCOL_VERSION: u32 = 2;
const DEFAULT_LIST_PAGE_SIZE: usize = 20;
const MAX_LIST_PAGE_SIZE: usize = 1000;
/// Minimum interval between auto-repair retries for the same load job_key.
/// Prevents submit storms when a broken CV target keeps failing to load.
pub(crate) const AUTO_REPAIR_COOLDOWN_MS: i64 = 60 * 1000;

type TransferStatusPage = (
    TransferJobRecord,
    TransferTaskCounts,
    Vec<TransferTaskStatusProto>,
    Option<String>,
);
/// A task page plus the distinct workers on the job, for the job detail
/// response.
pub(crate) type TransferStatusWithWorkersPage = (
    TransferJobRecord,
    TransferTaskCounts,
    Vec<TransferTaskStatusProto>,
    Option<String>,
    Vec<WorkerAddress>,
);
type TransferWatchPage = (
    TransferJobRecord,
    TransferTaskCounts,
    Vec<TransferTaskStatusProto>,
    Option<String>,
    bool,
);

/// Filters for a job's task page. The summary counts still describe the whole
/// job; only the returned task rows are narrowed.
#[derive(Clone, Debug, Default)]
pub struct TransferTaskFilter {
    /// Case-insensitive substring of the source or target path.
    pub path: Option<String>,
    pub state: Option<TransferTaskState>,
    /// Worker id, session id, hostname or address (`ip:port`), case-insensitive.
    /// A numeric value addresses one worker id exactly.
    pub worker: Option<String>,
}

impl TransferTaskFilter {
    pub fn is_empty(&self) -> bool {
        self.path.is_none() && self.state.is_none() && self.worker.is_none()
    }

    /// Normalize the text needles once, so a filtered page does not redo
    /// `trim`/lowercase for every task.
    fn prepare(&self) -> PreparedTaskFilter {
        let needle = |value: &Option<String>| {
            value
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_ascii_lowercase)
        };
        PreparedTaskFilter {
            path: needle(&self.path),
            state: self.state,
            worker: needle(&self.worker),
        }
    }
}

/// A [`TransferTaskFilter`] with its needles trimmed and lowercased once.
struct PreparedTaskFilter {
    path: Option<String>,
    state: Option<TransferTaskState>,
    worker: Option<String>,
}

impl PreparedTaskFilter {
    fn matches(&self, task: &TransferTaskRecord, address: Option<&WorkerAddress>) -> bool {
        if let Some(path) = self.path.as_deref() {
            if !task.source_path.to_ascii_lowercase().contains(path)
                && !task.target_path.to_ascii_lowercase().contains(path)
            {
                return false;
            }
        }
        if let Some(state) = self.state {
            if task.state != state {
                return false;
            }
        }
        if let Some(worker) = self.worker.as_deref() {
            if !task_matches_worker(task, worker, address) {
                return false;
            }
        }
        true
    }
}

/// A numeric worker filter addresses one worker id exactly; any other value is
/// a case-insensitive fragment of the session, hostname or `ip:port`. Matching
/// a numeric value as a substring would make `7` hit `192.0.2.7` and a single
/// digit hit arbitrary UUID sessions.
pub(super) fn task_matches_worker(
    task: &TransferTaskRecord,
    needle: &str,
    address: Option<&WorkerAddress>,
) -> bool {
    if let Ok(worker_id) = needle.parse::<u32>() {
        return task.worker_id == worker_id;
    }
    task.worker_session_id.to_ascii_lowercase().contains(needle)
        || address.is_some_and(|address| {
            address.ip_addr.to_ascii_lowercase().contains(needle)
                || address.hostname.to_ascii_lowercase().contains(needle)
                || format!("{}:{}", address.ip_addr, address.rpc_port).eq_ignore_ascii_case(needle)
        })
}

pub struct TransferService<S> {
    store: Arc<S>,
    batch_load: Option<(usize, usize)>,
    enabled_kinds: Arc<[TransferKind]>,
    cache: Option<ClusterMetadataCache>,
    planners: Arc<PlannerRegistry>,
    task_stale_timeout_ms: i64,
    report_dispatcher: Option<TransferReportDispatcher<S>>,
    /// Cluster-wide in-flight budget; `None` when workers admit on their own.
    concurrency: Option<Arc<ConcurrencyController>>,
    /// job_key -> last auto-repair attempt time (ms).
    /// Cooldown is per-process / per-replica, not shared across transfer instances.
    auto_repair_last_attempt_ms: Arc<Mutex<HashMap<String, i64>>>,
}

impl<S> Clone for TransferService<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            batch_load: self.batch_load,
            enabled_kinds: self.enabled_kinds.clone(),
            cache: self.cache.clone(),
            planners: self.planners.clone(),
            task_stale_timeout_ms: self.task_stale_timeout_ms,
            report_dispatcher: self.report_dispatcher.clone(),
            concurrency: self.concurrency.clone(),
            auto_repair_last_attempt_ms: self.auto_repair_last_attempt_ms.clone(),
        }
    }
}

impl<S> TransferService<S>
where
    S: TransferStore,
{
    pub fn new(store: Arc<S>) -> Self {
        Self::with_task_stale_timeout(store, Duration::from_secs(60))
    }

    pub fn with_task_stale_timeout(store: Arc<S>, task_stale_timeout: Duration) -> Self {
        Self {
            store,
            batch_load: None,
            enabled_kinds: DEFAULT_ENABLED_TRANSFER_KINDS.into(),
            cache: None,
            planners: PlannerRegistry::with_builtin(),
            task_stale_timeout_ms: i64::try_from(task_stale_timeout.as_millis())
                .unwrap_or(i64::MAX),
            report_dispatcher: None,
            concurrency: None,
            auto_repair_last_attempt_ms: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_report_queue(
        store: Arc<S>,
        task_stale_timeout: Duration,
        task_report_queue_size: usize,
        task_report_workers: usize,
    ) -> FsResult<Self> {
        let mut service = Self::with_task_stale_timeout(store.clone(), task_stale_timeout);
        service.report_dispatcher = Some(TransferReportDispatcher::new(
            store,
            service.task_stale_timeout_ms,
            task_report_queue_size,
            task_report_workers,
        )?);
        Ok(service)
    }

    pub fn with_cache(
        store: Arc<S>,
        cache: ClusterMetadataCache,
        task_stale_timeout: Duration,
    ) -> Self {
        Self {
            cache: Some(cache),
            ..Self::with_task_stale_timeout(store, task_stale_timeout)
        }
    }

    pub fn with_cache_and_report_queue(
        store: Arc<S>,
        cache: ClusterMetadataCache,
        task_stale_timeout: Duration,
        task_report_queue_size: usize,
        task_report_workers: usize,
    ) -> FsResult<Self> {
        Ok(Self {
            cache: Some(cache),
            ..Self::with_report_queue(
                store,
                task_stale_timeout,
                task_report_queue_size,
                task_report_workers,
            )?
        })
    }

    #[cfg(feature = "transfer-server")]
    pub(super) fn with_batch_load(mut self, enabled: bool, size: usize, max_files: usize) -> Self {
        self.batch_load = enabled.then_some((size, max_files));
        self
    }

    pub(super) fn with_enabled_kinds(mut self, kinds: Vec<TransferKind>) -> Self {
        self.enabled_kinds = kinds.into();
        self
    }

    pub fn with_planner_registry(mut self, planners: Arc<PlannerRegistry>) -> Self {
        self.planners = planners;
        self
    }

    pub fn with_concurrency(mut self, controller: Option<Arc<ConcurrencyController>>) -> Self {
        self.concurrency = controller;
        self
    }

    /// Resolve the address of the worker that ran a task attempt. `None` when
    /// the transfer service has no cluster snapshot (tests) or the worker is
    /// no longer live.
    pub fn worker_address(&self, worker_id: u32, worker_session_id: &str) -> Option<WorkerAddress> {
        self.cache
            .as_ref()?
            .worker_address(worker_id, worker_session_id)
    }

    pub fn submit_transfer(&self, req: SubmitTransferRequest) -> FsResult<TransferJobRecord> {
        let job = self.submit_transfer_inner(req, true, None)?;
        self.record_submit_accepted(&job);
        Ok(job)
    }

    pub(super) fn submit_load_hints(
        &self,
        req: curvine_proto::SubmitLoadHintsRequest,
    ) -> FsResult<curvine_proto::SubmitLoadHintsResponse> {
        use curvine_proto::{LoadHintResult, SubmitLoadHintsResponse};
        let Some((_, limit)) = self.batch_load else {
            return Err(FsError::unsupported("batch Load hints"));
        };
        if req.sources.is_empty()
            || req.sources.len() > limit
            || req.request_id.is_empty()
            || req.wire_size() > curvine_proto::LOAD_HINT_BYTES
        {
            return Err(FsError::invalid_argument(
                "invalid batch Load hint count or request ID",
            ));
        }
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| FsError::common("no mount snapshot"))?;
        let (src, dst) = parse_transfer_paths(&req.source_root, &req.target_root)?;
        let mount = cache.find_mount(TransferKind::Load, &src, &dst, |m| {
            m.mount_id == req.mount_id
                && m.ufs_path == req.source_root
                && m.cv_path == req.target_root
        })?;
        if !mount.auto_cache
            || mount
                .load_hint_fingerprint()
                .map_err(|_| FsError::common("invalid mount configuration"))?
                != req.mount_fingerprint
        {
            return Err(FsError::invalid_argument(
                "auto-cache mount changed or was disabled",
            ));
        }
        let snapshot = cache.snapshot();
        let mut files = Vec::new();
        let mut results = Vec::new();
        for raw in req.sources {
            let checked = (|| -> FsResult<()> {
                let path = Path::from_str(&raw)?;
                reject_relative_segments(&path)?;
                let target = super::planner::append_relative_path(&src, &dst, &path)?;
                let resolved = snapshot
                    .mounts
                    .iter()
                    .filter(|candidate| Path::has_prefix(target.path(), &candidate.cv_path))
                    .max_by_key(|candidate| candidate.cv_path.len());
                if resolved != Some(&mount) {
                    return Err(FsError::invalid_argument("hint resolves to another mount"));
                }
                Ok(())
            })();
            let error = checked.err().map(|e| e.to_string());
            if error.is_none() {
                files.push(raw);
            }
            results.push(LoadHintResult {
                accepted: false,
                error,
                retryable: None,
            });
        }
        if !files.is_empty() {
            // Retain the narrowest containing directory for target conflict
            // checks, also when a legacy submitter shares this mount.
            let first = Path::from_str(&files[0])?;
            let mut root = first
                .parent()?
                .filter(|p| Path::has_prefix(p.full_path(), src.full_path()))
                .unwrap_or_else(|| src.clone());
            while root.full_path() != src.full_path()
                && !files
                    .iter()
                    .all(|file| Path::has_prefix(file, root.full_path()))
            {
                root = root.parent()?.unwrap_or_else(|| src.clone());
            }
            let target = super::planner::append_relative_path(&src, &dst, &root)?;
            let command = TransferCommand {
                kind: TransferKind::Load,
                source_path: root.clone_uri(),
                target_path: target.clone_uri(),
                client_request_id: req.request_id,
                submitter: "curvine-client".into(),
                files,
                ..Default::default()
            };
            let admitted = self.submit_transfer_inner(
                SubmitTransferRequest {
                    kind: command.kind as i32,
                    source_path: command.source_path.clone(),
                    target_path: command.target_path.clone(),
                    client_request_id: command.client_request_id.clone(),
                    submitter: command.submitter.clone(),
                    tenant: command.tenant.clone(),
                    command: encode_transfer_command(&command)?,
                    protocol_version: Some(TRANSFER_FILES_PROTOCOL_VERSION),
                },
                false,
                Some(&mount),
            );
            // A lost response can replay the same request. Only report success
            // once the store has acknowledged the page transaction.
            let job = admitted?;
            self.record_submit_accepted(&job);
            for item in &mut results {
                item.accepted = item.error.is_none();
            }
        }
        Ok(SubmitLoadHintsResponse { results })
    }

    fn submit_transfer_inner(
        &self,
        req: SubmitTransferRequest,
        allow_auto_repair: bool,
        expected_mount: Option<&MountInfo>,
    ) -> FsResult<TransferJobRecord> {
        validate_protocol_version(req.protocol_version)?;
        let kind = transfer_kind(req.kind)?;
        if !self.enabled_kinds.contains(&kind) {
            record_submit_metric(kind, "disabled");
            return Err(FsError::common(format!(
                "Transfer kind {} is disabled by transfer.enabled_kinds",
                kind.as_str()
            )));
        }
        let planner = self.planners.get(kind)?;
        let client_request_id = if req.client_request_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            req.client_request_id.clone()
        };
        let mut command = TransferCommand {
            kind,
            source_path: req.source_path.clone(),
            target_path: req.target_path.clone(),
            client_request_id: client_request_id.clone(),
            submitter: req.submitter.clone(),
            tenant: req.tenant.clone(),
            options: Default::default(),
            files: Vec::new(),
        };
        if !req.command.is_empty() {
            command = decode_transfer_command(&req.command)?;
            if command.kind != kind
                || command.source_path != req.source_path
                || command.target_path != req.target_path
                || command.client_request_id != client_request_id
                || command.submitter != req.submitter
                || command.tenant != req.tenant
            {
                return Err(FsError::common(format!(
                    "Transfer command payload does not match request identity fields: request kind={:?}, source={}, target={}, client request id={}, submitter={}, tenant={}; payload kind={:?}, source={}, target={}, client request id={}, submitter={}, tenant={}",
                    kind,
                    req.source_path,
                    req.target_path,
                    client_request_id,
                    req.submitter,
                    req.tenant,
                    command.kind,
                    command.source_path,
                    command.target_path,
                    command.client_request_id,
                    command.submitter,
                    command.tenant,
                )));
            }
        }
        planner.validate_options(&command)?;
        let (source, target) = parse_transfer_paths(&command.source_path, &command.target_path)?;
        planner.validate_direction(&command, &source, &target)?;
        command.target_path = normalized_transfer_path(&target);
        let snapshot = match &self.cache {
            Some(cache) => planner
                .submit_mount_snapshot(&command, cache)?
                .map(|mount| {
                    if expected_mount.is_some_and(|expected| expected != &mount.mount) {
                        return Err(FsError::invalid_argument(
                            "auto-cache mount changed during submission",
                        ));
                    }
                    TransferSubmitSnapshot::from_mount(mount, &command)
                })
                .transpose()?
                .unwrap_or_default(),
            None => TransferSubmitSnapshot::default(),
        };
        let now_ms = now_ms();
        let command_json = String::from_utf8(encode_transfer_command(&command)?)
            .map_err(|_| FsError::common("Unable to prepare the transfer command"))?;
        let batch_files = if let Some((_, limit)) = self.batch_load {
            if kind == TransferKind::Load && !command.files.is_empty() {
                Some(super::batch_load::manifest_files(&command, limit)?)
            } else {
                None
            }
        } else {
            None
        };
        let job = TransferJobRecord {
            job_key: command.job_key(),
            job_id: Uuid::new_v4().to_string(),
            run_id: 1,
            kind,
            source_path: command.source_path.clone(),
            target_path: command.target_path.clone(),
            command_json,
            spec_version: 0,
            spec_blob: Vec::new(),
            mount_snapshot_json: snapshot.mount_snapshot_json,
            secret_ref_json: "{}".to_string(),
            cluster_snapshot_version: snapshot.cluster_snapshot_version,
            cv_metadata_epoch: None,
            state: TransferState::Pending,
            owner: String::new(),
            lease_epoch: 0,
            lease_expire_at: 0,
            cancel_requested: false,
            summary: TransferProgress::default(),
            client_request_id: command.client_request_id,
            submitter: command.submitter,
            tenant: command.tenant,
            created_at: now_ms,
            updated_at: now_ms,
        };
        if let (Some(files), Some((size, _))) = (batch_files, self.batch_load) {
            return self
                .store
                .load_batches()
                .ok_or_else(|| FsError::common("batch Load store unavailable"))?
                .admit(job, files, size, expected_mount.is_some());
        }
        let job = self.store.create_or_get_by_request_id_checked(job)?;
        if allow_auto_repair && planner.auto_repair_eligible(job.kind, job.state) {
            self.maybe_auto_repair_terminal_load(job)
        } else {
            Ok(job)
        }
    }

    fn record_submit_accepted(&self, job: &TransferJobRecord) {
        record_submit_metric(job.kind, "accepted");
        info!(
            "transfer submit accepted job_id={} run_id={} kind={:?} tenant={} submitter={} source={} target={} state={:?}",
            job.job_id,
            job.run_id,
            job.kind,
            job.tenant,
            job.submitter,
            job.source_path,
            job.target_path,
            job.state
        );
    }

    /// When auto_cache reuses a stable client_request_id, a Completed/PartialSuccess Load can
    /// leave behind an unusable CV cache target (`!is_complete` or `!cv_valid`). Re-submits
    /// then keep returning that job and never reload. If the CV target is still invalid, retry
    /// once (with cooldown) so load can repair the shell without racing an in-flight job.
    ///
    /// Failed/Canceled are intentionally excluded: callers should use explicit retry or a new
    /// request id rather than treating same-id re-submit as an implicit retry.
    fn maybe_auto_repair_terminal_load(
        &self,
        job: TransferJobRecord,
    ) -> FsResult<TransferJobRecord> {
        let Some(cache) = &self.cache else {
            return Ok(job);
        };

        let target = match Path::from_str(&job.target_path) {
            Ok(path) => path,
            Err(err) => {
                warn!(
                    "skip auto-repair for job {} target {}: invalid path: {}",
                    job.job_id, job.target_path, err
                );
                return Ok(job);
            }
        };
        if !target.is_cv() {
            return Ok(job);
        }

        // Check cooldown before get_status so same-id storms do not hammer Master.
        let now = now_ms();
        {
            let last_attempts = self.auto_repair_last_attempt_ms.lock();
            if let Some(last) = last_attempts.get(&job.job_key).copied() {
                if auto_repair_in_cooldown(last, now) {
                    info!(
                        "skip auto-repair for job_key={} target={} due to cooldown ({} ms remaining)",
                        job.job_key,
                        job.target_path,
                        AUTO_REPAIR_COOLDOWN_MS - now.saturating_sub(last)
                    );
                    return Ok(job);
                }
            }
        }

        let needs_repair = match cache.get_status_blocking(&target) {
            Ok(status) if status.is_dir => {
                info!(
                    "skip auto-repair for job {} target {}: directory target is not auto-repaired",
                    job.job_id, job.target_path
                );
                false
            }
            Ok(status) => cv_cache_target_needs_repair(&status),
            Err(FsError::FileNotFound(_)) => true,
            Err(err) => {
                warn!(
                    "skip auto-repair for job {} target {}: status check failed: {}",
                    job.job_id, job.target_path, err
                );
                return Ok(job);
            }
        };
        if !needs_repair {
            return Ok(job);
        }

        // Another run for this job_key may already be repairing; do not burn cooldown.
        let has_active_job = match self.store.has_active_transfer_by_key(&job.job_key) {
            Ok(active) => active,
            Err(err) => {
                warn!(
                    "skip auto-repair for job_key={} target={}: active job lookup failed: {}",
                    job.job_key, job.target_path, err
                );
                return Ok(job);
            }
        };
        if has_active_job {
            info!(
                "skip auto-repair for job_key={} target={}: active transfer already running",
                job.job_key, job.target_path
            );
            return Ok(job);
        }

        {
            let now = now_ms();
            let mut last_attempts = self.auto_repair_last_attempt_ms.lock();
            // Re-check under write lock in case another submit raced past the early check.
            if let Some(last) = last_attempts.get(&job.job_key).copied() {
                if auto_repair_in_cooldown(last, now) {
                    info!(
                        "skip auto-repair for job_key={} target={} due to cooldown ({} ms remaining)",
                        job.job_key,
                        job.target_path,
                        AUTO_REPAIR_COOLDOWN_MS - now.saturating_sub(last)
                    );
                    return Ok(job);
                }
            }
            last_attempts.retain(|_, ts| auto_repair_in_cooldown(*ts, now));
            last_attempts.insert(job.job_key.clone(), now);
        }

        info!(
            "auto-repair completed load job_id={} state={:?} target={} still invalid; retrying",
            job.job_id, job.state, job.target_path
        );
        match self.retry_transfer_inner(&job.job_id) {
            Ok(repaired) => Ok(repaired),
            Err(err) => {
                // Concurrent submit may have won the race after our active-job check.
                warn!(
                    "auto-repair retry failed for job_id={} target={}: {}; returning original job",
                    job.job_id, job.target_path, err
                );
                Ok(job)
            }
        }
    }

    pub fn check_store_available(&self) -> FsResult<()> {
        self.store.check_available()
    }

    pub fn default_target_for_source(&self, kind: TransferKind, source: &str) -> FsResult<String> {
        let cache = self.cache.as_ref().ok_or_else(|| {
            FsError::common("Cluster metadata is unavailable; target_path is required")
        })?;
        cache.target_path_for_source(kind, &Path::from_str(source)?)
    }

    /// Mount table snapshot behind target derivation. The REST layer exposes
    /// only the path fields; mount properties may contain credentials.
    pub fn mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| FsError::common("Cluster metadata is unavailable; retry shortly"))?;
        Ok(cache.snapshot().mounts)
    }

    pub fn get_transfer_by_request(
        &self,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        self.store
            .get_transfer_by_request(submitter, client_request_id)
    }

    pub fn get_transfer(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        self.store
            .get_transfer(job_id)?
            .ok_or_else(|| FsError::job_not_found(job_id))
    }

    fn batch_store_for_job(&self, job_id: &str) -> Option<&dyn super::LoadBatchStore> {
        self.store
            .load_batches()
            .filter(|_| job_id.starts_with(super::BATCH_RUN_PREFIX))
    }

    pub(super) fn get_transfer_metadata(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        match self.batch_store_for_job(job_id) {
            Some(batches) => batches.batch_metadata(job_id),
            None => self.get_transfer(job_id),
        }
    }

    pub fn retry_transfer(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        let job = self.retry_transfer_inner(job_id)?;
        self.record_submit_accepted(&job);
        Ok(job)
    }

    fn retry_transfer_inner(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        let job = self.get_transfer(job_id)?;
        if !matches!(
            job.state,
            TransferState::Completed
                | TransferState::Failed
                | TransferState::Canceled
                | TransferState::PartialSuccess
        ) {
            return Err(FsError::common(format!(
                "Only completed, failed, canceled, or partially successful transfers can be rerun; job {} is currently {}",
                job_id,
                transfer_state_name(job.state)
            )));
        }

        let mut command = decode_transfer_command(job.command_json.as_bytes())?;
        command.client_request_id = Uuid::new_v4().to_string();
        // Nested auto-repair must stay off: retry already opens a fresh request_id run.
        self.submit_transfer_inner(
            SubmitTransferRequest {
                kind: command.kind as i32,
                source_path: command.source_path.clone(),
                target_path: command.target_path.clone(),
                client_request_id: command.client_request_id.clone(),
                submitter: command.submitter.clone(),
                tenant: command.tenant.clone(),
                command: encode_transfer_command(&command)?,
                protocol_version: Some(TRANSFER_PROTOCOL_VERSION),
            },
            false,
            None,
        )
    }

    pub fn get_transfer_status(
        &self,
        job_id: &str,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<TransferStatusPage> {
        let (job, counts) = if let Some(batches) = self.batch_store_for_job(job_id) {
            batches.batch_status(job_id)?
        } else {
            let job = self.get_transfer(job_id)?;
            let progress = self.store.list_task_progress(&job.job_id, job.run_id)?;
            (job, summarize_transfer_tasks(&progress, now_ms()).counts)
        };
        let total = usize::try_from(
            counts.pending
                + counts.running
                + counts.completed
                + counts.failed
                + counts.canceled
                + counts.stale,
        )
        .map_err(|_| FsError::common("task count exceeds addressable page range"))?;
        let (tasks, next_page_token) =
            self.page_tasks(&job, &counts, total, page_size, page_token)?;
        Ok((job, counts, tasks, next_page_token))
    }

    /// Job detail with a filtered task page and the distinct workers that
    /// appear on the job's tasks, for UI filter options.
    ///
    /// Batch runs keep the upstream summary-only path: their per-file rows live
    /// in the batch store, not the regular task table, so they expose no
    /// filtered page and no worker facets.
    pub fn get_transfer_status_with_workers(
        &self,
        job_id: &str,
        page_size: Option<u32>,
        page_token: Option<String>,
        filter: &TransferTaskFilter,
    ) -> FsResult<TransferStatusWithWorkersPage> {
        if self.batch_store_for_job(job_id).is_some() {
            let (job, counts, tasks, next_page_token) =
                self.get_transfer_status(job_id, page_size, page_token)?;
            return Ok((job, counts, tasks, next_page_token, Vec::new()));
        }
        let job = self.get_transfer(job_id)?;
        let tasks = self.store.list_task_progress(&job.job_id, job.run_id)?;
        let counts = summarize_transfer_tasks(&tasks, now_ms()).counts;
        let workers = self.task_workers(&tasks);
        let total = tasks.len();
        if filter.is_empty() {
            drop(tasks);
            let (page, next_page_token) =
                self.page_tasks(&job, &counts, total, page_size, page_token)?;
            return Ok((job, counts, page, next_page_token, workers));
        }
        let prepared = filter.prepare();
        let needs_address = prepared.worker.is_some();
        let filtered: Vec<_> = tasks
            .into_iter()
            .filter(|task| {
                // Resolving an address reads the cluster snapshot and clones
                // its strings; only a worker filter consumes it.
                let address = needs_address
                    .then(|| self.worker_address(task.worker_id, &task.worker_session_id))
                    .flatten();
                prepared.matches(task, address.as_ref())
            })
            .collect();
        let (page, next_page_token) =
            page_task_records(&job, &counts, filtered, page_size, page_token)?;
        Ok((job, counts, page, next_page_token, workers))
    }

    /// Distinct workers that appear on the job's tasks. A worker that is no
    /// longer live still yields its numeric id so the UI can filter by it.
    fn task_workers(&self, tasks: &[TransferTaskRecord]) -> Vec<WorkerAddress> {
        let mut seen = std::collections::HashSet::new();
        let mut workers = Vec::new();
        for task in tasks {
            if task.worker_id == 0 || !seen.insert(task.worker_id) {
                continue;
            }
            workers.push(
                self.worker_address(task.worker_id, &task.worker_session_id)
                    .unwrap_or(WorkerAddress {
                        worker_id: task.worker_id,
                        ..Default::default()
                    }),
            );
        }
        workers.sort_unstable_by_key(|worker| worker.worker_id);
        workers
    }

    /// One page of transfer jobs, before the proto conversion.
    fn list_transfer_records(
        &self,
        req: ListTransfersRequest,
        excluded_submitters: Vec<String>,
    ) -> FsResult<(Vec<TransferJobRecord>, Option<String>)> {
        let page_size = bounded_page_size(req.page_size);
        let offset = parse_page_token(req.page_token)?;
        let filter = TransferListFilter {
            kind: req.kind.map(transfer_kind).transpose()?,
            state: req.state.map(transfer_state).transpose()?,
            submitter: non_empty_filter(req.submitter),
            excluded_submitters,
            tenant: non_empty_filter(req.tenant),
            path: non_empty_filter(req.path),
            limit: page_size + 1,
            offset,
        };
        let mut jobs = self.store.list_transfers(filter)?;
        let next_page_token = if jobs.len() > page_size {
            jobs.truncate(page_size);
            Some((offset + page_size).to_string())
        } else {
            None
        };
        Ok((jobs, next_page_token))
    }

    pub fn list_transfers(&self, req: ListTransfersRequest) -> FsResult<ListTransfersResponse> {
        self.list_transfers_excluding(req, Vec::new())
    }

    /// `list_transfers` with submitters to leave out, for callers that want
    /// Curvine's own background work (see `INTERNAL_SUBMITTERS`) hidden.
    pub fn list_transfers_excluding(
        &self,
        req: ListTransfersRequest,
        excluded_submitters: Vec<String>,
    ) -> FsResult<ListTransfersResponse> {
        let (jobs, next_page_token) = self.list_transfer_records(req, excluded_submitters)?;
        Ok(ListTransfersResponse {
            max_load_hints: self.batch_load.map(|(_, limit)| limit as u64),
            supports_batch_load: Some(
                self.batch_load.is_some() && self.enabled_kinds.contains(&TransferKind::Load),
            ),
            jobs: jobs.into_iter().map(job_to_proto).collect(),
            next_page_token,
        })
    }

    pub fn list_tenant_summaries(
        &self,
        req: ListTransferTenantsRequest,
    ) -> FsResult<ListTransferTenantsResponse> {
        let page_size = bounded_page_size(req.page_size);
        let offset = parse_page_token(req.page_token)?;
        let mut summaries = self.store.list_tenant_summaries(page_size + 1, offset)?;
        let next_page_token = if summaries.len() > page_size {
            summaries.truncate(page_size);
            Some((offset + page_size).to_string())
        } else {
            None
        };
        Ok(ListTransferTenantsResponse {
            tenants: summaries
                .into_iter()
                .map(|summary| TransferTenantSummaryProto {
                    tenant: summary.tenant,
                    pending: summary.pending,
                    executing: summary.executing,
                    completed: summary.completed,
                    failed: summary.failed,
                    canceled: summary.canceled,
                    total: summary.total,
                    partial_success: summary.partial_success,
                })
                .collect(),
            next_page_token,
        })
    }

    pub fn watch_transfer(
        &self,
        job_id: &str,
        since_updated_at: Option<u64>,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<TransferWatchPage> {
        let (job, counts, tasks, next_page_token) =
            self.get_transfer_status(job_id, page_size, page_token)?;
        let changed = since_updated_at
            .map(|since| job.updated_at as u64 > since)
            .unwrap_or(true);
        Ok((job, counts, tasks, next_page_token, changed))
    }

    pub fn request_cancel(&self, job_id: &str, run_id: Option<u64>) -> FsResult<TransferState> {
        let job = self.get_transfer(job_id)?;
        let target_run_id = run_id.unwrap_or(job.run_id);
        if target_run_id == job.run_id
            && (job.state == TransferState::Canceling || job.state.is_terminal())
        {
            return Ok(job.state);
        }
        if !self.store.request_cancel(job_id, target_run_id, now_ms())? {
            let current = self.get_transfer(job_id)?;
            if target_run_id == current.run_id
                && (current.state == TransferState::Canceling || current.state.is_terminal())
            {
                return Ok(current.state);
            }
            return Err(FsError::common(format!(
                "Transfer {} run {} cannot be canceled because it is not active",
                job_id, target_run_id
            )));
        }
        Ok(self.get_transfer(job_id)?.state)
    }

    /// A worker's periodic admission report; the answer is its quota.
    pub fn sync_worker(
        &self,
        req: SyncTransferWorkerRequest,
    ) -> FsResult<SyncTransferWorkerResponse> {
        // Checked before anything else, so a service that runs no budget
        // refuses a malformed report too instead of answering it.
        let usage = worker_usage_from_proto(req)?;
        let Some(controller) = &self.concurrency else {
            // The worker is configured for a cluster-wide budget this service
            // does not run. Say so instead of handing out a made-up quota.
            return Ok(SyncTransferWorkerResponse {
                managed: Some(false),
                ..Default::default()
            });
        };
        let grant = controller.sync(usage, Instant::now());
        Ok(SyncTransferWorkerResponse {
            managed: Some(true),
            controller_id: Some(grant.controller_id),
            quota_bytes: Some(grant.quota_bytes),
            quota_streams: Some(grant.quota_streams),
            sync_interval_ms: Some(grant.sync_interval.as_millis().min(u32::MAX as u128) as u32),
            conflict: Some(grant.conflict),
        })
    }

    /// The state of the cluster-wide budget, after applying any limits the
    /// request sets.
    pub fn concurrency_status(
        &self,
        req: TransferConcurrencyRequest,
    ) -> FsResult<TransferConcurrencyResponse> {
        let Some(controller) = &self.concurrency else {
            let changes = req.max_connections.is_some()
                || req.max_bandwidth.is_some()
                || req.min_stream_rate.is_some()
                || req.min_inflight_bytes.is_some()
                || req.max_inflight_bytes.is_some()
                || req.paused.is_some();
            if changes {
                return Err(FsError::invalid_argument(
                    "transfer.global_adaptive_concurrency is not enabled on this transfer service; there are no limits to change",
                ));
            }
            return Ok(TransferConcurrencyResponse {
                enabled: Some(false),
                ..Default::default()
            });
        };
        if req.max_connections.is_some_and(|value| value < 0) {
            return Err(FsError::invalid_argument(
                "max_connections must be 0 (unlimited) or greater",
            ));
        }
        if req.min_inflight_bytes.is_some_and(|value| value <= 0) {
            return Err(FsError::invalid_argument(
                "min_inflight_bytes must be greater than 0",
            ));
        }
        if req.max_inflight_bytes.is_some_and(|value| value <= 0) {
            return Err(FsError::invalid_argument(
                "max_inflight_bytes must be greater than 0",
            ));
        }
        let now = Instant::now();
        controller
            .update_limits(
                LimitsUpdate {
                    max_connections: req.max_connections,
                    max_bandwidth: req.max_bandwidth,
                    min_stream_rate: req.min_stream_rate,
                    min_bytes: req.min_inflight_bytes,
                    max_bytes: req.max_inflight_bytes,
                    paused: req.paused,
                },
                now,
            )
            .map_err(refused)?;
        Ok(concurrency_status_to_proto(controller.snapshot(now)))
    }

    /// Debugging aid, not configuration: set the budget the probe is at,
    /// once, and answer with the state of the budget after that. See
    /// [`ConcurrencyController::override_target`].
    pub fn set_concurrency_target(
        &self,
        req: SetTransferConcurrencyTargetRequest,
    ) -> FsResult<SetTransferConcurrencyTargetResponse> {
        // `optional` on the wire and mandatory here. Checked before anything
        // else, so a service that runs no budget refuses a malformed request
        // for what it is.
        let target_bytes = req.target_bytes.ok_or_else(|| {
            FsError::invalid_argument("SetTransferConcurrencyTargetRequest is missing target_bytes")
        })?;
        Ok(SetTransferConcurrencyTargetResponse {
            status: Some(self.override_concurrency_target(target_bytes)?),
        })
    }

    /// [`Self::set_concurrency_target`] for a caller in this process.
    pub fn override_concurrency_target(
        &self,
        target_bytes: i64,
    ) -> FsResult<TransferConcurrencyResponse> {
        let Some(controller) = &self.concurrency else {
            return Err(FsError::invalid_argument(
                "transfer.global_adaptive_concurrency is not enabled on this transfer service; there is no budget to set",
            ));
        };
        let now = Instant::now();
        controller
            .override_target(target_bytes, now)
            .map_err(refused)?;
        Ok(concurrency_status_to_proto(controller.snapshot(now)))
    }

    pub fn report_task(&self, req: TransferTaskReportRequest) -> FsResult<bool> {
        validate_protocol_version(req.protocol_version)?;
        validate_report_result(&req)?;
        let state = transfer_task_state(req.state)?;
        if let Some(dispatcher) = &self.report_dispatcher {
            return dispatcher.report_task(req, state);
        }
        let now_ms = now_ms();
        let report = TransferTaskReport {
            job_id: req.job_id,
            run_id: req.run_id,
            task_id: req.task_id,
            attempt_id: req.attempt_id,
            worker_id: req.worker_id,
            worker_session_id: req.worker_session_id,
            state,
            progress: progress_from_proto(req.progress),
            result_inline: req.result_inline,
            result_ref: req.result_ref,
            result_size: req.result_size,
            now_ms,
            stale_deadline_at: now_ms.saturating_add(self.task_stale_timeout_ms),
        };
        self.store.update_task_report(report)
    }

    fn page_tasks(
        &self,
        job: &TransferJobRecord,
        counts: &TransferTaskCounts,
        total: usize,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<(Vec<TransferTaskStatusProto>, Option<String>)> {
        let offset = parse_page_token(page_token)?;
        let page_size = (page_size.unwrap_or(0) as usize).min(MAX_LIST_PAGE_SIZE);
        if page_size == 0 || offset >= total {
            return Ok((Vec::new(), None));
        }
        // Reserve ample space for RPC framing, tags, continuation and Watch fields.
        const MAX_STATUS_BYTES: usize = curvine_rpc::message::MAX_FRAME_SIZE as usize - 4096;
        let mut bytes =
            job_to_proto(job.clone()).encoded_len() + task_summary_to_proto(*counts).encoded_len();
        let mut page = Vec::new();
        'page: while page.len() < page_size {
            let next = offset + page.len();
            if next >= total {
                break;
            }
            // Read in small batches instead of materializing a count-sized page of blobs.
            let limit = (page_size - page.len()).min(16);
            let rows = self
                .store
                .list_task_page(&job.job_id, job.run_id, next, limit)?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let task = task_to_proto(row)?;
                let size = task.encoded_len().saturating_add(16);
                if bytes.saturating_add(size) > MAX_STATUS_BYTES {
                    if page.is_empty() {
                        return Err(FsError::common(
                            "Single transfer task status exceeds RPC response budget",
                        ));
                    }
                    break 'page;
                }
                bytes += size;
                page.push(task);
            }
        }
        let next = offset + page.len();
        let token = (!page.is_empty() && next < total).then(|| next.to_string());
        Ok((page, token))
    }
}

/// Pages already-filtered task records under the same RPC byte budget as
/// [`TransferService::page_tasks`].
fn page_task_records(
    job: &TransferJobRecord,
    counts: &TransferTaskCounts,
    tasks: Vec<TransferTaskRecord>,
    page_size: Option<u32>,
    page_token: Option<String>,
) -> FsResult<(Vec<TransferTaskStatusProto>, Option<String>)> {
    let offset = parse_page_token(page_token)?;
    let page_size = (page_size.unwrap_or(0) as usize).min(MAX_LIST_PAGE_SIZE);
    let total = tasks.len();
    if page_size == 0 || offset >= total {
        return Ok((Vec::new(), None));
    }
    const MAX_STATUS_BYTES: usize = curvine_rpc::message::MAX_FRAME_SIZE as usize - 4096;
    let mut bytes =
        job_to_proto(job.clone()).encoded_len() + task_summary_to_proto(*counts).encoded_len();
    let mut page = Vec::new();
    for task in tasks.into_iter().skip(offset) {
        if page.len() >= page_size {
            break;
        }
        let task = task_to_proto(task)?;
        let size = task.encoded_len().saturating_add(16);
        if bytes.saturating_add(size) > MAX_STATUS_BYTES {
            if page.is_empty() {
                return Err(FsError::common(
                    "Single transfer task status exceeds RPC response budget",
                ));
            }
            break;
        }
        bytes += size;
        page.push(task);
    }
    let next = offset + page.len();
    let token = (!page.is_empty() && next < total).then(|| next.to_string());
    Ok((page, token))
}

struct TransferReportEnvelope {
    queued_at: std::time::Instant,
    req: TransferTaskReportRequest,
    state: TransferTaskState,
    reply: Option<mpsc::Sender<FsResult<bool>>>,
}

fn batch_success_id(envelope: &TransferReportEnvelope) -> Option<String> {
    let req = &envelope.req;
    if envelope.state != TransferTaskState::Completed
        || req.result_inline.is_some()
        || req.result_ref.is_some()
    {
        return None;
    }
    super::batch_load::report_file_id(&req.job_id, req.run_id, &req.task_id)
}

#[derive(Hash, Eq, PartialEq)]
struct ProgressReportKey {
    job_id: String,
    run_id: u64,
    task_id: String,
    attempt_id: u64,
    worker_session_id: String,
}

impl ProgressReportKey {
    fn new(envelope: &TransferReportEnvelope) -> Self {
        Self {
            job_id: envelope.req.job_id.clone(),
            run_id: envelope.req.run_id,
            task_id: envelope.req.task_id.clone(),
            attempt_id: envelope.req.attempt_id,
            worker_session_id: envelope.req.worker_session_id.clone(),
        }
    }
}

struct TransferReportDispatcher<S> {
    progress_sender: channel::Sender<TransferReportEnvelope>,
    terminal_sender: channel::Sender<TransferReportEnvelope>,
    _store: Arc<S>,
}

impl<S> Clone for TransferReportDispatcher<S> {
    fn clone(&self) -> Self {
        Self {
            progress_sender: self.progress_sender.clone(),
            terminal_sender: self.terminal_sender.clone(),
            _store: self._store.clone(),
        }
    }
}

impl<S> TransferReportDispatcher<S>
where
    S: TransferStore,
{
    fn new(
        store: Arc<S>,
        task_stale_timeout_ms: i64,
        queue_size: usize,
        workers: usize,
    ) -> FsResult<Self> {
        let (progress_sender, progress_receiver) =
            channel::bounded::<TransferReportEnvelope>(queue_size.max(1));
        let (terminal_sender, terminal_receiver) =
            channel::bounded::<TransferReportEnvelope>(queue_size.max(1));
        let worker_count = workers.max(1);
        Self::spawn_report_workers(
            "progress",
            progress_receiver,
            store.clone(),
            task_stale_timeout_ms,
            worker_count,
        )?;
        Self::spawn_report_workers(
            "terminal",
            terminal_receiver,
            store.clone(),
            task_stale_timeout_ms,
            worker_count,
        )?;
        if let Ok(metrics) = TransferMetrics::get() {
            metrics.set_report_queue_len_by_lane(0, 0);
        }
        Ok(Self {
            progress_sender,
            terminal_sender,
            _store: store,
        })
    }

    fn spawn_report_workers(
        lane: &'static str,
        receiver: channel::Receiver<TransferReportEnvelope>,
        store: Arc<S>,
        task_stale_timeout_ms: i64,
        worker_count: usize,
    ) -> FsResult<()> {
        for index in 0..worker_count {
            let receiver = receiver.clone();
            let store = store.clone();
            std::thread::Builder::new()
                .name(format!("transfer-report-{lane}-{index}"))
                .spawn(move || {
                    // Nobody waits for a progress report, so that lane drains a
                    // whole window to coalesce. A terminal reporter waits for
                    // its batch, so that lane takes no more than the store
                    // applies in one transaction.
                    let coalesce = lane == "progress";
                    let batch_size = if coalesce {
                        PROGRESS_REPORT_COALESCE_BATCH
                    } else {
                        store.report_batch_size()
                    };
                    while let Ok(first) = receiver.recv() {
                        let envelopes = drain_report_batch(&receiver, first, batch_size, coalesce);
                        Self::apply_report_window(&store, task_stale_timeout_ms, envelopes);
                    }
                })
                .map_err(|_| FsError::common("Unable to start the transfer report processor"))?;
        }
        Ok(())
    }

    fn apply_report_window(
        store: &S,
        task_stale_timeout_ms: i64,
        envelopes: Vec<TransferReportEnvelope>,
    ) {
        let apply_jobs = |group| {
            apply_reports_by_job(group, task_stale_timeout_ms, |reports| {
                store.update_task_reports(reports)
            })
        };
        let Some(batches) = store.load_batches() else {
            return apply_jobs(envelopes);
        };

        // Preserve arrival order between file and job report paths. Only consecutive
        // file completions can share the cross-file completion transaction.
        let mut pending = envelopes
            .into_iter()
            .map(|e| (batch_success_id(&e), e))
            .peekable();
        while let Some((id, first)) = pending.next() {
            if let Some(id) = id {
                let mut successes = vec![(id, first)];
                while let Some((Some(id), e)) = pending.next_if(|(id, _)| id.is_some()) {
                    successes.push((id, e));
                }
                let result = batches.complete_files(
                    successes
                        .iter()
                        .map(|(id, e)| (id.clone(), e.req.progress.loaded_size))
                        .collect(),
                );
                for (id, envelope) in successes {
                    if let Some(reply) = envelope.reply {
                        let ack = result
                            .as_ref()
                            .map(|ids| ids.contains(&id))
                            .map_err(|e| FsError::transfer_store_unavailable(e.to_string()));
                        let _ = reply.send(ack);
                    }
                }
            } else {
                let mut jobs = vec![first];
                while let Some((_, e)) = pending.next_if(|(id, _)| id.is_none()) {
                    jobs.push(e);
                }
                apply_jobs(jobs);
            }
        }
    }

    fn report_task(
        &self,
        req: TransferTaskReportRequest,
        state: TransferTaskState,
    ) -> FsResult<bool> {
        // Result-bearing reports are never coalesced or acknowledged before
        // the store checks the attempt and commits the result.
        let wait_store_result = state.is_terminal()
            || req.result_inline.is_some()
            || req.result_ref.is_some()
            || req.result_size.is_some();
        let (reply_tx, reply_rx) = if wait_store_result {
            let (tx, rx) = mpsc::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let lane = if wait_store_result {
            "terminal"
        } else {
            "progress"
        };
        let sender = if wait_store_result {
            &self.terminal_sender
        } else {
            &self.progress_sender
        };
        sender
            .try_send(TransferReportEnvelope {
                queued_at: std::time::Instant::now(),
                req,
                state,
                reply: reply_tx,
            })
            .map_err(|err| match err {
                channel::TrySendError::Full(_) => {
                    record_report_metric(&format!("{lane}_queue_full"));
                    FsError::transfer_overloaded(format!(
                        "Transfer task report queue is full; retry shortly ({lane})"
                    ))
                }
                channel::TrySendError::Disconnected(_) => {
                    record_report_metric(&format!("{lane}_unavailable"));
                    FsError::transfer_overloaded(format!(
                        "Transfer task report service is unavailable; retry shortly ({lane})"
                    ))
                }
            })?;
        if let Ok(metrics) = TransferMetrics::get() {
            let progress_len = self.progress_sender.len();
            let terminal_len = self.terminal_sender.len();
            metrics.set_report_queue_len(progress_len + terminal_len);
            metrics.set_report_queue_len_by_lane(progress_len, terminal_len);
        }
        let Some(reply_rx) = reply_rx else {
            record_report_metric("queued");
            return Ok(true);
        };
        let accepted = reply_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| {
                FsError::transfer_overloaded(
                    "Transfer task report was not processed in time; retry shortly",
                )
            })??;
        record_report_metric(if accepted { "accepted" } else { "rejected" });
        Ok(accepted)
    }
}

fn record_submit_metric(kind: TransferKind, result: &str) {
    if let Ok(metrics) = TransferMetrics::get() {
        metrics.inc_submit(kind.as_str(), result);
    }
}

fn record_report_metric(result: &str) {
    if let Ok(metrics) = TransferMetrics::get() {
        metrics.inc_report(result);
    }
}

/// Take `first` and whatever else is already queued, up to `batch_size`
/// reports. A writer never waits for a batch to fill, so an idle queue adds no
/// latency and a backlog is drained in few store transactions. With
/// `coalesce`, only the newest queued report of each attempt is kept.
fn drain_report_batch(
    receiver: &channel::Receiver<TransferReportEnvelope>,
    first: TransferReportEnvelope,
    batch_size: usize,
    coalesce: bool,
) -> Vec<TransferReportEnvelope> {
    let mut envelopes = vec![first];
    while envelopes.len() < batch_size {
        let Ok(envelope) = receiver.try_recv() else {
            break;
        };
        envelopes.push(envelope);
    }
    if !coalesce {
        return envelopes;
    }
    envelopes
        .into_iter()
        .map(|envelope| (ProgressReportKey::new(&envelope), envelope))
        .collect::<HashMap<_, _>>()
        .into_values()
        .collect()
}

/// Apply drained reports one job at a time, in arrival order, and answer the
/// reporters of a job as soon as its reports are applied. A job therefore
/// waits for no transaction but its own, and a failing job fails alone.
fn apply_reports_by_job(
    envelopes: Vec<TransferReportEnvelope>,
    task_stale_timeout_ms: i64,
    mut apply: impl FnMut(Vec<TransferTaskReport>) -> Vec<FsResult<bool>>,
) {
    let mut jobs: Vec<Vec<TransferReportEnvelope>> = Vec::new();
    for envelope in envelopes {
        match jobs
            .iter_mut()
            .find(|job| job[0].req.job_id == envelope.req.job_id)
        {
            Some(job) => job.push(envelope),
            None => jobs.push(vec![envelope]),
        }
    }
    for job in jobs {
        apply_report_batch(job, task_stale_timeout_ms, &mut apply);
    }
}

/// Apply one drained batch through `apply`, which returns one result per
/// report in the order given, and answer every envelope with its own result.
fn apply_report_batch(
    envelopes: Vec<TransferReportEnvelope>,
    task_stale_timeout_ms: i64,
    apply: impl FnOnce(Vec<TransferTaskReport>) -> Vec<FsResult<bool>>,
) {
    let now_ms = now_ms();
    let batch = envelopes.len();
    let mut waiting = Vec::with_capacity(batch);
    let mut reports = Vec::with_capacity(batch);
    for envelope in envelopes {
        waiting.push((
            envelope.state,
            envelope.queued_at.elapsed().as_millis(),
            envelope.reply,
        ));
        reports.push(TransferTaskReport {
            job_id: envelope.req.job_id,
            run_id: envelope.req.run_id,
            task_id: envelope.req.task_id,
            attempt_id: envelope.req.attempt_id,
            worker_id: envelope.req.worker_id,
            worker_session_id: envelope.req.worker_session_id,
            state: envelope.state,
            progress: progress_from_proto(envelope.req.progress),
            result_inline: envelope.req.result_inline,
            result_ref: envelope.req.result_ref,
            result_size: envelope.req.result_size,
            now_ms,
            stale_deadline_at: now_ms.saturating_add(task_stale_timeout_ms),
        });
    }
    let store_started = std::time::Instant::now();
    let results = apply(reports);
    let store_ms = store_started.elapsed().as_millis();
    for ((state, queue_ms, reply), result) in waiting.into_iter().zip(results) {
        log::debug!(
            "transfer report processed: state={:?} batch={} queue_ms={} store_ms={}",
            state,
            batch,
            queue_ms,
            store_ms
        );
        match reply {
            Some(reply) => {
                let _ = reply.send(result);
            }
            None => match result {
                Ok(true) => record_report_metric("accepted_async"),
                Ok(false) => record_report_metric("rejected_async"),
                Err(err) => {
                    record_report_metric("failure_async");
                    log::warn!(
                        "async transfer task report update failed: state={:?}, err={}",
                        state,
                        err
                    );
                }
            },
        }
    }
}

struct TransferSubmitSnapshot {
    mount_snapshot_json: String,
    cluster_snapshot_version: u64,
}

impl TransferSubmitSnapshot {
    fn from_mount(snapshot: super::MountSnapshot, command: &TransferCommand) -> FsResult<Self> {
        let mount_snapshot_json = serde_json::to_string(&snapshot.mount).map_err(|_| {
            FsError::common(format!(
                "Unable to save the transfer mount snapshot for {} -> {}",
                command.source_path, command.target_path
            ))
        })?;
        Ok(Self {
            mount_snapshot_json,
            cluster_snapshot_version: snapshot.version,
        })
    }
}

impl Default for TransferSubmitSnapshot {
    fn default() -> Self {
        Self {
            mount_snapshot_json: "{}".to_string(),
            cluster_snapshot_version: 0,
        }
    }
}

fn validate_report_result(req: &TransferTaskReportRequest) -> FsResult<()> {
    validate_result_fields(
        req.result_inline.as_deref(),
        req.result_ref.as_deref(),
        req.result_size,
    )
}

pub(super) fn validate_result_fields(
    inline: Option<&[u8]>,
    reference: Option<&str>,
    size: Option<u64>,
) -> FsResult<()> {
    const MAX_INLINE_BYTES: usize = curvine_config::JobConf::MAX_INLINE_RESULT_BYTES;
    match (inline, reference, size) {
        (None, None, None) => Ok(()),
        (Some(bytes), None, Some(size))
            if bytes.len() <= MAX_INLINE_BYTES && size == bytes.len() as u64 =>
        {
            Ok(())
        }
        (None, Some(reference), _) if !reference.trim().is_empty() => Ok(()),
        _ => Err(FsError::invalid_argument(
            "Invalid transfer task result fields or inline result exceeds server limit",
        )),
    }
}

#[test]
fn invalid_report_result_fields_are_rejected() {
    let mut req = TransferTaskReportRequest::default();
    assert!(validate_report_result(&req).is_ok());
    req.result_inline = Some(vec![1]);
    req.result_size = Some(2);
    assert!(validate_report_result(&req).is_err());
    req.result_size = Some(1);
    assert!(validate_report_result(&req).is_ok());
    req.result_ref = Some("example".into());
    assert!(validate_report_result(&req).is_err());
    req.result_ref = None;
    let size = curvine_config::JobConf::DEFAULT_WORKER_MAX_INLINE_RESULT_BYTES + 1;
    req.result_inline = Some(vec![0; size]);
    req.result_size = Some(size as u64);
    assert!(validate_report_result(&req).is_err());
    req.result_inline = None;
    req.result_ref = Some(" ".into());
    assert!(validate_report_result(&req).is_err());
}

fn validate_protocol_version(protocol_version: Option<u32>) -> FsResult<()> {
    let protocol_version = protocol_version.unwrap_or(TRANSFER_PROTOCOL_VERSION);
    if !(TRANSFER_PROTOCOL_VERSION..=TRANSFER_FILES_PROTOCOL_VERSION).contains(&protocol_version) {
        return Err(FsError::common(format!(
            "Unsupported transfer protocol version {}, supported {}..={}",
            protocol_version, TRANSFER_PROTOCOL_VERSION, TRANSFER_FILES_PROTOCOL_VERSION
        )));
    }
    Ok(())
}

/// A worker's report as the controller books it. `worker_id`,
/// `worker_session_id` and `seq` are `optional` on the wire and mandatory
/// here: a report without one is refused, never booked to worker 0, an empty
/// session or sequence 0. Any other field the worker does not send counts as 0.
fn worker_usage_from_proto(req: SyncTransferWorkerRequest) -> FsResult<WorkerUsage> {
    let missing = |field: &str| {
        FsError::invalid_argument(format!("SyncTransferWorkerRequest is missing {field}"))
    };
    Ok(WorkerUsage {
        worker_id: req.worker_id.ok_or_else(|| missing("worker_id"))?,
        session: req
            .worker_session_id
            .ok_or_else(|| missing("worker_session_id"))?,
        seq: req.seq.ok_or_else(|| missing("seq"))?,
        controller_id: req.controller_id.unwrap_or_default(),
        quota_bytes: req.quota_bytes.unwrap_or(0),
        used_bytes: req.used_bytes.unwrap_or(0),
        queued_bytes: req.queued_bytes.unwrap_or(0),
        peak_bytes: req.peak_bytes.unwrap_or(0),
        max_task_bytes: req.max_task_bytes.unwrap_or(0),
        completed_bytes_total: req.completed_bytes_total.unwrap_or(0),
        released_bytes_total: req.released_bytes_total.unwrap_or(0),
        released_tasks_total: req.released_tasks_total.unwrap_or(0),
        used_streams: req.used_streams.unwrap_or(0),
        queued_streams: req.queued_streams.unwrap_or(0),
        max_task_streams: req.max_task_streams.unwrap_or(0),
        congestion_errors_total: req.congestion_errors_total.unwrap_or(0),
    })
}

fn refused(refused: Refused) -> FsError {
    FsError::invalid_argument(refused.to_string())
}

fn concurrency_status_to_proto(snapshot: ControllerSnapshot) -> TransferConcurrencyResponse {
    TransferConcurrencyResponse {
        enabled: Some(true),
        controller_id: Some(snapshot.controller_id),
        target_bytes: Some(snapshot.target_bytes),
        granted_bytes: Some(snapshot.granted_bytes),
        used_bytes: Some(snapshot.used_bytes),
        queued_bytes: Some(snapshot.queued_bytes),
        horizon_bytes: Some(snapshot.horizon_bytes),
        used_streams: Some(snapshot.used_streams),
        connection_cap: Some(snapshot.connection_cap),
        max_connections: Some(snapshot.max_connections),
        max_bandwidth: Some(snapshot.max_bandwidth),
        min_stream_rate: Some(snapshot.min_stream_rate),
        min_inflight_bytes: Some(snapshot.min_bytes),
        max_inflight_bytes: Some(snapshot.max_bytes),
        goodput_bytes_per_sec: Some(snapshot.goodput_bytes_per_sec),
        phase: Some(snapshot.phase.to_string()),
        workers: Some(snapshot.workers.min(u32::MAX as usize) as u32),
        conflict: Some(snapshot.conflict),
        paused: Some(snapshot.paused),
        windows_evaluated: Some(snapshot.windows_evaluated),
        windows_dropped_warmup: Some(snapshot.windows_dropped_warmup),
        windows_dropped_idle: Some(snapshot.windows_dropped_idle),
        windows_dropped_app_limited: Some(snapshot.windows_dropped_app_limited),
        congestion_cuts: Some(snapshot.congestion_cuts),
        congestion_errors: Some(snapshot.congestion_errors),
        dispatch_blocked_budget: Some(snapshot.dispatch_blocked_budget),
        overshoot_bytes: Some(snapshot.overshoot_bytes),
    }
}

fn bounded_page_size(page_size: Option<u32>) -> usize {
    page_size
        .map(|value| value as usize)
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_LIST_PAGE_SIZE)
        .min(MAX_LIST_PAGE_SIZE)
}

fn non_empty_filter(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let value = value.trim().to_string();
        if value.is_empty() {
            None
        } else {
            Some(value)
        }
    })
}

fn transfer_kind(kind: i32) -> FsResult<TransferKind> {
    TransferKind::try_from(kind)
        .map_err(|_| FsError::common(format!("Invalid transfer kind {}", kind)))
}

fn transfer_state(state: i32) -> FsResult<TransferState> {
    match state {
        1 => Ok(TransferState::Pending),
        2 => Ok(TransferState::Planning),
        3 => Ok(TransferState::Dispatching),
        4 => Ok(TransferState::Running),
        5 => Ok(TransferState::Canceling),
        6 => Ok(TransferState::Completed),
        7 => Ok(TransferState::Failed),
        8 => Ok(TransferState::Canceled),
        9 => Ok(TransferState::PartialSuccess),
        _ => Err(FsError::common(format!("Unknown transfer state {}", state))),
    }
}

fn transfer_state_name(state: TransferState) -> &'static str {
    match state {
        TransferState::Pending => "Pending",
        TransferState::Planning => "Planning",
        TransferState::Dispatching => "Dispatching",
        TransferState::Running => "Running",
        TransferState::Canceling => "Canceling",
        TransferState::Completed => "Completed",
        TransferState::Failed => "Failed",
        TransferState::Canceled => "Canceled",
        TransferState::PartialSuccess => "PartialSuccess",
    }
}

fn parse_transfer_paths(source: &str, target: &str) -> FsResult<(Path, Path)> {
    let source_path = Path::from_str(source)
        .map_err(|_| FsError::common(format!("Invalid transfer source path: {source}")))?;
    let target_path = Path::from_str(target)
        .map_err(|_| FsError::common(format!("Invalid transfer target path: {target}")))?;
    reject_relative_segments(&source_path)?;
    reject_relative_segments(&target_path)?;
    Ok((source_path, target_path))
}

pub(crate) fn reject_relative_segments(path: &Path) -> FsResult<()> {
    if path
        .path()
        .split('/')
        .any(|part| matches!(part, "." | ".."))
    {
        return Err(FsError::common(format!(
            "Invalid transfer path contains relative segment: {}",
            path.full_path()
        )));
    }
    Ok(())
}

fn normalized_transfer_path(path: &Path) -> String {
    let text = if path.is_cv() {
        path.path().to_string()
    } else {
        path.full_path().to_string()
    };
    let trimmed = text.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

fn transfer_task_state(state: i32) -> FsResult<TransferTaskState> {
    match state {
        1 => Ok(TransferTaskState::Pending),
        2 => Ok(TransferTaskState::Running),
        3 => Ok(TransferTaskState::Completed),
        4 => Ok(TransferTaskState::Failed),
        5 => Ok(TransferTaskState::Canceled),
        6 => Ok(TransferTaskState::Stale),
        _ => Err(FsError::common(format!(
            "Invalid transfer task state {}",
            state
        ))),
    }
}

fn progress_from_proto(value: TransferProgressProto) -> TransferProgress {
    TransferProgress {
        loaded_size: value.loaded_size,
        total_size: value.total_size,
        total_files: value.total_files.unwrap_or_default(),
        loaded_files: value.loaded_files.unwrap_or_default(),
        skipped_files: value.skipped_files.unwrap_or_default(),
        skipped_size: value.skipped_size.unwrap_or_default(),
        update_time: value.update_time,
        message: value.message,
    }
}

pub fn progress_to_proto(value: TransferProgress) -> TransferProgressProto {
    TransferProgressProto {
        loaded_size: value.loaded_size,
        total_size: value.total_size,
        update_time: value.update_time,
        message: value.message,
        total_files: Some(value.total_files),
        loaded_files: Some(value.loaded_files),
        skipped_files: Some(value.skipped_files),
        skipped_size: Some(value.skipped_size),
    }
}

pub fn task_summary_to_proto(value: TransferTaskCounts) -> TransferTaskSummaryProto {
    TransferTaskSummaryProto {
        pending: value.pending,
        running: value.running,
        completed: value.completed,
        failed: value.failed,
        canceled: value.canceled,
        stale: value.stale,
        completed_size: value.completed_size,
    }
}

fn task_to_proto(task: TransferTaskRecord) -> FsResult<TransferTaskStatusProto> {
    let mut status = TransferTaskStatusProto {
        task_id: task.task_id,
        attempt_id: task.attempt_id,
        source_path: task.source_path,
        target_path: task.target_path,
        worker_id: task.worker_id,
        worker_session_id: task.worker_session_id,
        state: task_state_code(task.state),
        progress: progress_to_proto(task.progress),
        retry_count: task.retry_count,
        updated_at: task.updated_at,
        result_inline: None,
        result_ref: None,
        result_size: None,
    };
    StoredTaskResult::populate_status(&task.result_json, &mut status)?;
    Ok(status)
}

pub fn job_to_proto(job: TransferJobRecord) -> TransferJobStatusProto {
    TransferJobStatusProto {
        job_id: job.job_id,
        run_id: job.run_id,
        kind: job.kind as i32,
        state: job.state as i32,
        source_path: job.source_path,
        target_path: job.target_path,
        progress: progress_to_proto(job.summary),
        submitter: job.submitter,
        tenant: job.tenant,
        created_at: job.created_at,
        updated_at: job.updated_at,
        owner: Some(job.owner),
        lease_epoch: Some(job.lease_epoch),
        lease_expire_at: Some(job.lease_expire_at),
        cv_metadata_epoch: job.cv_metadata_epoch,
    }
}

fn task_state_code(state: TransferTaskState) -> i32 {
    match state {
        TransferTaskState::Pending => TransferTaskStateProto::TransferTaskPending as i32,
        TransferTaskState::Running => TransferTaskStateProto::TransferTaskRunning as i32,
        TransferTaskState::Completed => TransferTaskStateProto::TransferTaskCompleted as i32,
        TransferTaskState::Failed => TransferTaskStateProto::TransferTaskFailed as i32,
        TransferTaskState::Canceled => TransferTaskStateProto::TransferTaskCanceled as i32,
        TransferTaskState::Stale => TransferTaskStateProto::TransferTaskStale as i32,
    }
}

fn parse_page_token(page_token: Option<String>) -> FsResult<usize> {
    match page_token.filter(|token| !token.is_empty()) {
        Some(token) => token.parse::<usize>().map_err(|_| {
            FsError::common("Invalid transfer page token; use a non-negative integer")
        }),
        None => Ok(0),
    }
}

fn now_ms() -> i64 {
    i64::try_from(LocalTime::mills()).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) fn auto_repair_eligible(kind: TransferKind, state: TransferState) -> bool {
    use super::{LoadExportPlanner, TransferPlannerPlugin};
    LoadExportPlanner.auto_repair_eligible(kind, state)
}

pub(crate) fn auto_repair_in_cooldown(last_attempt_ms: i64, now_ms: i64) -> bool {
    now_ms.saturating_sub(last_attempt_ms) < AUTO_REPAIR_COOLDOWN_MS
}

/// True when a CV cache path left by Load is not usable and should be reloaded.
///
/// Treat as invalid when the file is incomplete or `cv_valid(None)` fails
/// (e.g. `ufs_mtime==0`, no CV copy / `StorageState::Ufs`, expired).
pub(crate) fn cv_cache_target_needs_repair(status: &FileStatus) -> bool {
    if status.is_dir {
        return false;
    }
    !status.is_complete() || !status.cv_valid(None)
}

pub fn encode_transfer_command(command: &TransferCommand) -> FsResult<Vec<u8>> {
    Ok(SerdeUtils::serialize_json(command)?)
}

pub(crate) fn decode_transfer_command(bytes: &[u8]) -> FsResult<TransferCommand> {
    serde_json::from_slice(bytes).map_err(|_| FsError::common("Invalid transfer command payload"))
}

#[cfg(test)]
mod report_batch_tests {
    use super::*;

    fn envelope(
        job_id: &str,
        task_id: &str,
        loaded_size: i64,
    ) -> (TransferReportEnvelope, mpsc::Receiver<FsResult<bool>>) {
        let (reply, answer) = mpsc::channel();
        let envelope = TransferReportEnvelope {
            queued_at: std::time::Instant::now(),
            req: TransferTaskReportRequest {
                job_id: job_id.to_string(),
                run_id: 1,
                task_id: task_id.to_string(),
                attempt_id: 1,
                worker_session_id: "session".to_string(),
                progress: TransferProgressProto {
                    loaded_size,
                    ..Default::default()
                },
                ..Default::default()
            },
            state: TransferTaskState::Completed,
            reply: Some(reply),
        };
        (envelope, answer)
    }

    #[test]
    fn only_plain_batch_file_completions_can_share_a_transaction() {
        let id = format!("{}{}", crate::transfer::BATCH_FILE_PREFIX, Uuid::nil());
        let (mut file, _) = envelope(&id, &format!("{id}_task_0"), 10);
        assert_eq!(batch_success_id(&file).as_ref(), Some(&id));
        assert_eq!(batch_success_id(&envelope("job", "job_task_0", 10).0), None);

        file.state = TransferTaskState::Failed;
        assert_eq!(batch_success_id(&file), None);
        file.state = TransferTaskState::Completed;
        file.req.result_inline = Some(vec![1]);
        assert_eq!(batch_success_id(&file), None);
        file.req.result_inline = None;
        file.req.result_ref = Some("s3://bucket/result".into());
        assert_eq!(batch_success_id(&file), None);
        file.req.result_ref = None;
        file.req.run_id = 2;
        assert_eq!(batch_success_id(&file), None);
        file.req.run_id = 1;
        file.req.task_id = format!("{id}_task_1");
        assert_eq!(batch_success_id(&file), None);
    }

    #[cfg(feature = "transfer-store-postgres")]
    #[test]
    fn postgres_mixed_terminal_window_isolates_completion_errors_and_replies() {
        use crate::transfer::{
            service_test::pg_schema, store_test, LoadBatchStore, PostgresTransferStore,
        };

        let Some((url, _schema)) = pg_schema::test_store_url() else {
            eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping mixed report test");
            return;
        };
        let store = PostgresTransferStore::open(&url).unwrap();
        store.configure(true).unwrap();
        let mut job = store_test::job(TransferKind::Load);
        job.state = TransferState::Running;
        store
            .create_or_get_by_request_id_checked(job.clone())
            .unwrap();
        let mut task = store_test::task(&job);
        task.state = TransferTaskState::Running;
        task.attempt_id = 1;
        task.worker_session_id = "session".into();
        let (ordinary, ordinary_ack) = envelope(&job.job_id, &task.task_id, 100);
        store.insert_tasks(vec![task]).unwrap();

        let manifest = store_test::job_with_paths(
            TransferKind::Load,
            "manifest",
            "mixed-files",
            "file:///source",
            "/cache",
        );
        let paths = (0..5)
            .map(|i| (format!("file:///source/{i}"), format!("/cache/{i}")))
            .collect();
        store.admit(manifest, paths, 5, false).unwrap();
        assert!(store.advance(2).unwrap());
        let files = store.claim(60_000, 3, 5).unwrap();
        assert_eq!(files.len(), 5);
        let file = |i: usize, bytes| {
            let id = &files[i].job.job_id;
            let (mut report, ack) = envelope(id, &format!("{id}_task_0"), bytes);
            report.req.attempt_id = files[i].attempt;
            (report, ack)
        };
        let (a, a_ack) = file(0, 10);
        let (b, b_ack) = file(1, 20);
        let (c, c_ack) = file(2, 30);
        let (d, d_ack) = file(3, 40);
        let (mut failed, failed_ack) = file(4, 50);
        failed.state = TransferTaskState::Failed;
        let (replay, replay_ack) = file(0, 11);
        let missing_id = format!("{}{}", crate::transfer::BATCH_FILE_PREFIX, Uuid::nil());
        let (missing, missing_ack) = envelope(&missing_id, &format!("{missing_id}_task_0"), 60);

        // D rejects the entire C+D transaction, but not A+B across the ordinary
        // job boundary. Supply one drain window without relying on thread timing.
        let mut db = pg_schema::admin_client(&url).unwrap();
        db.batch_execute(
            "alter table transfer_load_files add constraint reject_d check (bytes <> 40)",
        )
        .unwrap();
        TransferReportDispatcher::apply_report_window(
            &store,
            60_000,
            vec![a, b, ordinary, c, d, failed, replay, missing],
        );
        for ack in [a_ack, b_ack, ordinary_ack, failed_ack, replay_ack] {
            assert!(ack.try_recv().unwrap().unwrap());
            assert!(ack.try_recv().is_err());
        }
        assert!(!missing_ack.try_recv().unwrap().unwrap());
        assert!(missing_ack.try_recv().is_err());
        for ack in [c_ack, d_ack] {
            let error = ack.try_recv().unwrap().unwrap_err();
            assert!(error.to_string().contains("reject_d"), "{error}");
            assert!(ack.try_recv().is_err());
        }
        let tasks = store.list_transfer_tasks(&job.job_id, job.run_id).unwrap();
        assert_eq!(tasks[0].state, TransferTaskState::Completed);
        assert_eq!(tasks[0].progress.loaded_size, 100);
        // A keeps the first completion's bytes, C+D remain leased, and the
        // failed file is queued for retry even though its report was accepted.
        for (file, expected) in files.iter().zip([(3, 10), (3, 20), (2, 0), (2, 0), (1, 0)]) {
            let row = db
                .query_one(
                    "select state, bytes from transfer_load_files where id=$1",
                    &[&file.id],
                )
                .unwrap();
            assert_eq!((row.get::<_, i32>(0), row.get::<_, i64>(1)), expected);
        }
    }

    /// A queue of `tasks` reports. Its sender stays open, so a writer that
    /// waited for more reports would hang.
    fn queue(
        tasks: usize,
    ) -> (
        channel::Sender<TransferReportEnvelope>,
        channel::Receiver<TransferReportEnvelope>,
    ) {
        let (sender, receiver) = channel::bounded(tasks);
        for index in 0..tasks {
            sender
                .send(envelope("job", &index.to_string(), 0).0)
                .unwrap();
        }
        (sender, receiver)
    }

    fn drain_task_ids(
        receiver: &channel::Receiver<TransferReportEnvelope>,
        batch_size: usize,
    ) -> Vec<String> {
        let first = receiver.recv().unwrap();
        drain_report_batch(receiver, first, batch_size, false)
            .into_iter()
            .map(|item| item.req.task_id)
            .collect()
    }

    #[test]
    fn a_writer_takes_what_is_queued_up_to_the_batch_size_of_the_store() {
        let (_open, receiver) = queue(7);
        assert_eq!(drain_task_ids(&receiver, 4), ["0", "1", "2", "3"]);
        assert_eq!(drain_task_ids(&receiver, 4), ["4", "5", "6"]);

        // A store that applies one report per transaction gets one report, so
        // no reporter waits behind another report's transaction.
        let (_open, receiver) = queue(3);
        assert_eq!(drain_task_ids(&receiver, 1), ["0"]);
        assert_eq!(receiver.len(), 2);
    }

    #[test]
    fn coalescing_keeps_the_newest_report_of_each_attempt() {
        let (sender, receiver) = channel::bounded(4);
        for (task_id, loaded_size) in [("a", 1), ("b", 5), ("a", 2), ("a", 3)] {
            sender
                .send(envelope("job", task_id, loaded_size).0)
                .unwrap();
        }

        let first = receiver.recv().unwrap();
        let mut kept: Vec<_> = drain_report_batch(&receiver, first, 4, true)
            .into_iter()
            .map(|item| (item.req.task_id, item.req.progress.loaded_size))
            .collect();
        kept.sort();
        assert_eq!(kept, [("a".to_string(), 3), ("b".to_string(), 5)]);
    }

    #[test]
    fn every_reporter_gets_the_answer_of_its_own_report() {
        let (envelopes, answers): (Vec<_>, Vec<_>) = ["a", "b", "c"]
            .into_iter()
            .map(|task_id| envelope("job", task_id, 0))
            .unzip();

        apply_report_batch(envelopes, 60_000, |reports| {
            reports
                .into_iter()
                .map(|report| match report.task_id.as_str() {
                    "a" => Ok(true),
                    "b" => Err(FsError::common("report b cannot be stored")),
                    _ => Ok(false),
                })
                .collect()
        });

        assert!(answers[0].try_recv().unwrap().unwrap());
        let failed = answers[1].try_recv().unwrap().unwrap_err();
        assert!(failed.to_string().contains("report b cannot be stored"));
        assert!(!answers[2].try_recv().unwrap().unwrap());
    }

    #[test]
    fn a_job_is_answered_before_the_next_job_is_applied() {
        let (envelopes, answers): (Vec<_>, Vec<_>) =
            [("first", "1"), ("second", "2"), ("first", "3")]
                .into_iter()
                .map(|(job_id, task_id)| envelope(job_id, task_id, 0))
                .unzip();
        let mut received: Vec<Option<FsResult<bool>>> = answers.iter().map(|_| None).collect();
        let collect_answers = |received: &mut Vec<Option<FsResult<bool>>>| {
            for (slot, answer) in received.iter_mut().zip(&answers) {
                if slot.is_none() {
                    *slot = answer.try_recv().ok();
                }
            }
        };

        let mut calls = Vec::new();
        apply_reports_by_job(envelopes, 60_000, |reports| {
            collect_answers(&mut received);
            let answered: Vec<bool> = received.iter().map(Option::is_some).collect();
            let task_ids: Vec<String> = reports.iter().map(|item| item.task_id.clone()).collect();
            let job_id = reports[0].job_id.clone();
            // The first job fails as a whole.
            let results = reports
                .iter()
                .map(|_| match job_id.as_str() {
                    "first" => Err(FsError::transfer_store_unavailable("first job is locked")),
                    _ => Ok(true),
                })
                .collect();
            calls.push((job_id, task_ids, answered));
            results
        });

        assert_eq!(
            calls,
            [
                (
                    "first".to_string(),
                    vec!["1".to_string(), "3".to_string()],
                    vec![false, false, false]
                ),
                (
                    "second".to_string(),
                    vec!["2".to_string()],
                    vec![true, false, true]
                ),
            ],
            "one store call per job, and a job is answered before the next one is applied"
        );
        collect_answers(&mut received);
        let received: Vec<_> = received.into_iter().map(Option::unwrap).collect();
        for failed in [&received[0], &received[2]] {
            let err = failed.as_ref().unwrap_err();
            assert_eq!(
                err.kind() as i32,
                curvine_error::ErrorKind::TransferStoreUnavailable as i32
            );
        }
        assert!(matches!(received[1], Ok(true)), "the other job is applied");
    }
}
