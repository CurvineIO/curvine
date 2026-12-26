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

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use curvine_error::FsError;
use curvine_model::{
    TransferCommand, TransferJobRecord, TransferKind, TransferState, TransferTaskState,
    WorkerAddress, INTERNAL_SUBMITTERS,
};
use curvine_proto::{
    ListTransferTenantsRequest, ListTransfersRequest, SubmitTransferRequest,
    TransferConcurrencyRequest, TransferConcurrencyResponse, TransferJobStatusProto,
    TransferKindProto, TransferProgressProto, TransferStateProto, TransferTaskStateProto,
    TransferTaskStatusProto, TransferTaskSummaryProto, TransferTenantSummaryProto,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

use super::service::{
    decode_transfer_command, job_to_proto, reject_relative_segments, TransferStatusWithWorkersPage,
    TransferTaskFilter,
};
use super::{task_summary_to_proto, TransferService, TransferStore, TransferStoreBackend};

const DEFAULT_JOB_PAGE_SIZE: u32 = 20;
const DEFAULT_TASK_PAGE_SIZE: u32 = 50;
const MAX_TASK_PAGE_SIZE: u32 = 1000;
/// Upper bound on submits that can hold a Tokio blocking-pool thread at once.
/// The web runtime's blocking pool is shared with the REST read handlers, so
/// a submit storm must not take all of it.
const MAX_CONCURRENT_SUBMITS: usize = 64;
/// A submit still running after this is reported as unavailable; submits are
/// idempotent by client_request_id, so the caller can safely retry.
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct RestState {
    service: TransferService<TransferStoreBackend>,
    submit_slots: Arc<Semaphore>,
    submit_timeout: Duration,
}

impl RestState {
    fn new(service: TransferService<TransferStoreBackend>) -> Self {
        Self {
            service,
            submit_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_SUBMITS)),
            submit_timeout: SUBMIT_TIMEOUT,
        }
    }

    #[cfg(test)]
    fn with_submit_timeout(mut self, timeout: Duration) -> Self {
        self.submit_timeout = timeout;
        self
    }
}

pub(crate) fn router(service: TransferService<TransferStoreBackend>) -> Router {
    Router::new()
        .route("/api/transfer/jobs", get(list_jobs).post(submit_job))
        .route("/api/transfer/jobs/:job_id", get(get_job))
        .route("/api/transfer/jobs/:job_id/tasks", get(list_tasks))
        .route("/api/transfer/jobs/:job_id/cancel", post(cancel_job))
        .route("/api/transfer/jobs/:job_id/retry", post(retry_job))
        .route("/api/transfer/tenants", get(list_tenants))
        .route("/api/transfer/mounts", get(list_mounts))
        .route(
            "/api/transfer/concurrency",
            get(get_concurrency).put(put_concurrency),
        )
        .route(
            "/api/transfer/concurrency/target",
            put(put_concurrency_target),
        )
        .with_state(RestState::new(service))
}

#[derive(Debug, Default, Deserialize)]
struct ListJobsQuery {
    kind: Option<String>,
    state: Option<String>,
    submitter: Option<String>,
    /// Leave out jobs Curvine starts on its own (`INTERNAL_SUBMITTERS`), so a
    /// caller sees its own work instead of the write-back traffic.
    #[serde(alias = "exclude-internal-submitter")]
    exclude_internal_submitter: Option<bool>,
    tenant: Option<String>,
    path: Option<String>,
    limit: Option<u32>,
    page_token: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct PageQuery {
    limit: Option<u32>,
    page_token: Option<String>,
}

/// Task page query: job detail and the task-list endpoint share the filters.
#[derive(Debug, Default, Deserialize)]
struct TaskQuery {
    limit: Option<u32>,
    page_token: Option<String>,
    /// Case-insensitive substring of the source or target path.
    path: Option<String>,
    /// pending, running, completed, failed, canceled or stale.
    state: Option<String>,
    /// Worker id, session id, hostname or `ip:port`. A numeric value addresses
    /// one worker id exactly.
    worker: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    message: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

type ApiResult<T> = Result<T, ApiError>;

/// Transfer store calls are synchronous and can wait seconds behind dispatch
/// traffic (the PostgreSQL store parks the caller until a worker answers).
/// Run them on the blocking pool so a slow store never parks a web runtime
/// worker, which would starve `/healthz` and every other endpoint.
async fn on_blocking_pool<T, F>(work: F) -> ApiResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> ApiResult<T> + Send + 'static,
{
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(err) => {
            log::error!("transfer REST blocking task failed: {err}");
            Err(ApiError::internal("transfer request failed"))
        }
    }
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
        }
    }

    fn from_fs(err: FsError) -> Self {
        let status = match err {
            FsError::JobNotFound(_) => StatusCode::NOT_FOUND,
            FsError::TransferTargetConflict(_) | FsError::TransferAlreadyRunning(_) => {
                StatusCode::CONFLICT
            }
            FsError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: err.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorBody {
                message: self.message,
            }),
        )
            .into_response()
    }
}

#[derive(Debug, Serialize)]
struct ProgressDto {
    loaded_size: i64,
    total_size: i64,
    update_time: i64,
    message: String,
    total_files: u64,
    loaded_files: u64,
    skipped_files: u64,
    skipped_size: i64,
}

#[derive(Debug, Serialize)]
struct JobDto {
    job_id: String,
    run_id: u64,
    kind: String,
    state: String,
    source_path: String,
    target_path: String,
    progress: ProgressDto,
    submitter: String,
    tenant: String,
    created_at: i64,
    updated_at: i64,
    owner: Option<String>,
    lease_epoch: Option<u64>,
    lease_expire_at: Option<i64>,
    cv_metadata_epoch: Option<u64>,
}

#[derive(Debug, Serialize)]
struct WorkerAddressDto {
    worker_id: u32,
    hostname: String,
    ip_addr: String,
    rpc_port: u32,
}

impl From<&WorkerAddress> for WorkerAddressDto {
    fn from(address: &WorkerAddress) -> Self {
        Self {
            worker_id: address.worker_id,
            hostname: address.hostname.clone(),
            ip_addr: address.ip_addr.clone(),
            rpc_port: address.rpc_port,
        }
    }
}

#[derive(Debug, Serialize)]
struct TaskDto {
    task_id: String,
    attempt_id: u64,
    source_path: String,
    target_path: String,
    worker_id: u32,
    worker_session_id: String,
    /// Resolved from the cluster snapshot; `None` once the worker is no longer
    /// live. A session mismatch falls back to the worker id, which survives
    /// worker restarts.
    worker_address: Option<WorkerAddressDto>,
    state: String,
    progress: ProgressDto,
    retry_count: u32,
    updated_at: i64,
}

#[derive(Debug, Serialize)]
struct TaskSummaryDto {
    pending: u64,
    running: u64,
    completed: u64,
    failed: u64,
    canceled: u64,
    stale: u64,
    completed_size: i64,
}

#[derive(Debug, Serialize)]
struct TenantDto {
    tenant: String,
    pending: u64,
    executing: u64,
    completed: u64,
    failed: u64,
    canceled: u64,
    partial_success: u64,
    total: u64,
}

/// Sanitized mount entry for the target-path preview: paths only, never the
/// mount properties, which may contain credentials.
#[derive(Debug, Serialize)]
struct MountDto {
    mount_id: u32,
    cv_path: String,
    ufs_path: String,
}

#[derive(Debug, Serialize)]
struct JobsResponse {
    jobs: Vec<JobDto>,
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct JobDetailResponse {
    job: JobDto,
    task_summary: TaskSummaryDto,
    tasks: Vec<TaskDto>,
    /// Distinct workers on this job's tasks, for the worker filter options.
    task_workers: Vec<WorkerAddressDto>,
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct TasksResponse {
    tasks: Vec<TaskDto>,
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct TenantsResponse {
    tenants: Vec<TenantDto>,
    next_page_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct JobStateResponse {
    job_id: String,
    run_id: u64,
    state: String,
}

#[derive(Debug, Default, Deserialize)]
struct SubmitJobBody {
    #[serde(default)]
    kind: Option<String>,
    source_path: String,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    overwrite: Option<bool>,
    #[serde(default)]
    submitter: Option<String>,
    #[serde(default)]
    tenant: Option<String>,
    #[serde(default)]
    force: bool,
    /// Resync only: count what would change without touching metadata.
    #[serde(default)]
    dry_run: bool,
    /// Resync only: load the data of every entry the resync creates.
    #[serde(default)]
    load: bool,
}

#[derive(Debug, Serialize)]
struct SubmitJobResponse {
    job_id: String,
    run_id: u64,
    state: String,
    files: usize,
    created: bool,
}

/// Builds a resync command from either end of the mount: a Curvine path is
/// mapped to the UFS directory it mirrors, a UFS path to its Curvine path.
fn resync_command(
    service: &TransferService<TransferStoreBackend>,
    path: &str,
    dry_run: bool,
    load: bool,
    submitter: String,
    tenant: String,
) -> ApiResult<TransferCommand> {
    let parsed = curvine_fs_api::Path::from_str(path)
        .map_err(|_| ApiError::bad_request(format!("invalid source_path: {path}")))?;
    // The lookup reuses the load/export mapping; name the resync path in the
    // "not mounted" answer instead of an export source.
    let unmounted = |err: FsError| match err {
        FsError::InvalidArgument(_) => {
            ApiError::bad_request(format!("no mount covers resync path {path}"))
        }
        err => ApiError::from_fs(err),
    };
    let (ufs_path, cv_path) = if parsed.is_cv() {
        let ufs_path = service
            .default_target_for_source(TransferKind::Export, path)
            .map_err(unmounted)?;
        (ufs_path, path.to_string())
    } else {
        let cv_path = service
            .default_target_for_source(TransferKind::Resync, path)
            .map_err(unmounted)?;
        (path.to_string(), cv_path)
    };
    let mut command = TransferCommand::resync(ufs_path.trim(), cv_path.trim(), dry_run, submitter)
        .with_load(load);
    command.tenant = tenant;
    Ok(command)
}

/// Submits a prepared command. `existing` is the job already bound to the
/// request id, if any; `force` starts a new run of a finished job.
fn submit_command(
    service: &TransferService<TransferStoreBackend>,
    command: TransferCommand,
    existing: Option<TransferJobRecord>,
    force: bool,
) -> ApiResult<(TransferJobRecord, bool)> {
    let command_bytes = serde_json::to_vec(&command)
        .map_err(|err| ApiError::bad_request(format!("invalid command: {err}")))?;
    let req = SubmitTransferRequest {
        kind: command.kind as i32,
        source_path: command.source_path.clone(),
        target_path: command.target_path.clone(),
        client_request_id: command.client_request_id.clone(),
        submitter: command.submitter.clone(),
        tenant: command.tenant.clone(),
        command: command_bytes,
        // Version 1 servers drop the files field and would load the whole root.
        protocol_version: Some(if command.files.is_empty() { 1 } else { 2 }),
    };
    let mut job = service.submit_transfer(req).map_err(ApiError::from_fs)?;
    let mut created = existing.is_none();
    if force && job.state.is_terminal() {
        job = service
            .retry_transfer(&job.job_id)
            .map_err(ApiError::from_fs)?;
        created = true;
    }
    Ok((job, created))
}

fn submit_task_failure(err: tokio::task::JoinError) -> ApiError {
    // JoinError's Display carries the panic payload; log it instead of echoing
    // internals to the client.
    log::error!("transfer submit task failed: {err}");
    if err.is_panic() {
        ApiError::internal("transfer submit failed")
    } else {
        ApiError::internal("transfer submit was cancelled")
    }
}

fn normalized_files(files: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    files
        .into_iter()
        .map(|file| file.trim().to_string())
        .filter(|file| !file.is_empty() && !file.starts_with('#'))
        .filter(|file| seen.insert(file.clone()))
        .collect()
}

async fn submit_job(
    State(state): State<RestState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let mut file_list_body = false;
    let body = if content_type.starts_with("application/json") {
        serde_json::from_slice::<SubmitJobBody>(&body)
            .map_err(|err| ApiError::bad_request(format!("invalid JSON body: {err}")))?
    } else {
        file_list_body = true;
        let source_path = params
            .get("source_path")
            .ok_or_else(|| ApiError::bad_request("source_path query parameter is required"))?
            .clone();
        let text = std::str::from_utf8(&body)
            .map_err(|_| ApiError::bad_request("file list must be UTF-8 text"))?;
        SubmitJobBody {
            kind: params.get("kind").cloned(),
            source_path,
            files: text.lines().map(str::to_string).collect(),
            overwrite: params.get("overwrite").map(|value| value != "false"),
            submitter: params.get("submitter").cloned(),
            tenant: params.get("tenant").cloned(),
            force: params.get("force").is_some_and(|value| value != "false"),
            dry_run: params.get("dry_run").is_some_and(|value| value != "false"),
            load: params.get("load").is_some_and(|value| value != "false"),
        }
    };

    let kind = match body
        .kind
        .as_deref()
        .unwrap_or("load")
        .to_ascii_lowercase()
        .as_str()
    {
        "load" => TransferKind::Load,
        "export" => TransferKind::Export,
        "resync" => TransferKind::Resync,
        other => return Err(ApiError::bad_request(format!("invalid kind '{other}'"))),
    };
    if body.dry_run && kind != TransferKind::Resync {
        return Err(ApiError::bad_request(
            "dry_run is supported for resync jobs only",
        ));
    }
    if body.load && kind != TransferKind::Resync {
        return Err(ApiError::bad_request(
            "load is supported for resync jobs only",
        ));
    }
    if body.source_path.trim().is_empty() {
        return Err(ApiError::bad_request("source_path is required"));
    }
    let files = normalized_files(body.files);
    if file_list_body && files.is_empty() {
        return Err(ApiError::bad_request("file list is empty"));
    }
    if kind != TransferKind::Load && !files.is_empty() {
        return Err(ApiError::bad_request(
            "files is supported for load jobs only",
        ));
    }
    for file in &files {
        let path = curvine_fs_api::Path::from_str(file)
            .map_err(|_| ApiError::bad_request(format!("invalid file list path: {file}")))?;
        reject_relative_segments(&path).map_err(|err| ApiError::bad_request(err.to_string()))?;
    }
    let source_path = body.source_path.trim().to_string();
    let overwrite = body.overwrite.unwrap_or(true);
    let submitter = body
        .submitter
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "http-api".to_string());
    let tenant = body.tenant.unwrap_or_default();
    let force = body.force;
    let dry_run = body.dry_run;
    let load = body.load;
    let file_count = files.len();
    let service = state.service.clone();
    let permit = match state.submit_slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            // The blocking pool is the same one the data path uses, so a full
            // submit queue is rejected instead of queueing indefinitely.
            return Err(ApiError::unavailable(
                "transfer submit queue is full; retry shortly",
            ));
        }
    };

    // SubmitTransfer is synchronous and may refresh the cluster snapshot or
    // fetch a status through a blocking helper, so keep it off the Tokio
    // worker threads. The blocking task cannot be cancelled: a client that
    // gives up still leaves the job (or its retry) to complete, and the job
    // exists once it is accepted.
    let task = tokio::task::spawn_blocking(move || {
        // Hold the slot until the blocking work really finishes, not just
        // until the HTTP caller stops waiting.
        let _permit = permit;
        if kind == TransferKind::Resync {
            let command = resync_command(&service, &source_path, dry_run, load, submitter, tenant)?;
            return submit_command(&service, command, None, false);
        }
        let target_path = service
            .default_target_for_source(kind, &source_path)
            .map_err(ApiError::from_fs)?;
        let base_request_id = TransferCommand::default_client_request_id_with_overwrite(
            kind,
            &source_path,
            target_path.trim(),
            overwrite,
        );
        let mut command = TransferCommand {
            kind,
            source_path: source_path.clone(),
            target_path: target_path.trim().to_string(),
            client_request_id: base_request_id.clone(),
            submitter: submitter.clone(),
            tenant: tenant.clone(),
            options: std::collections::BTreeMap::new(),
            files,
        };
        if let Some(request_id) = command.file_list_request_id_for(&base_request_id) {
            command.client_request_id = request_id;
        }
        command.set_overwrite(overwrite);

        let mut existing = service
            .get_transfer_by_request(&submitter, &command.client_request_id)
            .map_err(ApiError::from_fs)?;
        if existing.is_none() {
            if let Some(legacy_digest) = command.legacy_files_digest() {
                let legacy_request_id = format!("{base_request_id}_files_{legacy_digest}");
                let legacy_job = service
                    .get_transfer_by_request(&submitter, &legacy_request_id)
                    .map_err(ApiError::from_fs)?;
                if let Some(legacy_job) = legacy_job {
                    // The legacy digest joins entries with "\n", which is
                    // not injective: ["a", "b"] and ["a\nb"] share one
                    // digest. Reuse the row only when the stored command
                    // carries the same ordered files; otherwise keep the
                    // versioned id and let the store create the new job.
                    let same_files = decode_transfer_command(legacy_job.command_json.as_bytes())
                        .map(|stored| stored.files == command.files)
                        .unwrap_or(false);
                    if same_files {
                        // This retries a submit accepted before the digest
                        // was versioned, so the row carries the unversioned
                        // request id. Reuse it: submitting under the new id
                        // would create a duplicate file-list transfer.
                        log::info!(
                            "transfer submit matched pre-upgrade request id {legacy_request_id} for submitter {submitter}"
                        );
                        command.client_request_id = legacy_request_id;
                        existing = Some(legacy_job);
                    } else {
                        log::info!(
                            "transfer submit kept the versioned request id: pre-upgrade row {legacy_request_id} holds a different file list"
                        );
                    }
                }
            }
        }
        submit_command(&service, command, existing, force)
    });
    // A forced submission starts a new run under a fresh request id, so a
    // client retry after a timeout could not replay it safely; wait for the
    // rerun to be persisted instead of returning the retryable 503.
    let submitted = if force {
        match task.await {
            Ok(result) => result,
            Err(err) => return Err(submit_task_failure(err)),
        }
    } else {
        match tokio::time::timeout(state.submit_timeout, task).await {
            Ok(Ok(result)) => result,
            Ok(Err(err)) => return Err(submit_task_failure(err)),
            Err(_) => {
                log::warn!("transfer submit timed out after {:?}", state.submit_timeout);
                return Err(ApiError::unavailable(format!(
                    "transfer submit timed out after {}s; retry shortly",
                    state.submit_timeout.as_secs()
                )));
            }
        }
    };
    let (job, created) = submitted?;

    let status = if created {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(SubmitJobResponse {
            job_id: job.job_id,
            run_id: job.run_id,
            state: state_name(job.state as i32),
            files: file_count,
            created,
        }),
    )
        .into_response())
}

async fn list_jobs(
    State(state): State<RestState>,
    Query(query): Query<ListJobsQuery>,
) -> ApiResult<Json<JobsResponse>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_jobs(&service, &query).map(Json)).await
}

async fn get_job(
    State(state): State<RestState>,
    Path(job_id): Path<String>,
    Query(query): Query<TaskQuery>,
) -> ApiResult<Json<JobDetailResponse>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_job(&service, &job_id, &query).map(Json)).await
}

async fn list_tasks(
    State(state): State<RestState>,
    Path(job_id): Path<String>,
    Query(query): Query<TaskQuery>,
) -> ApiResult<Json<TasksResponse>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_tasks(&service, &job_id, &query).map(Json)).await
}

async fn list_tenants(
    State(state): State<RestState>,
    Query(query): Query<PageQuery>,
) -> ApiResult<Json<TenantsResponse>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_tenants(&service, &query).map(Json)).await
}

async fn list_mounts(State(state): State<RestState>) -> ApiResult<Json<Vec<MountDto>>> {
    let mounts = state.service.mount_table().map_err(ApiError::from_fs)?;
    Ok(Json(
        mounts
            .iter()
            .map(|mount| MountDto {
                mount_id: mount.mount_id,
                cv_path: mount.cv_path.clone(),
                ufs_path: mount.ufs_path.clone(),
            })
            .collect(),
    ))
}

async fn cancel_job(
    State(state): State<RestState>,
    Path(job_id): Path<String>,
) -> ApiResult<Json<JobStateResponse>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_cancel(&service, &job_id).map(Json)).await
}

async fn retry_job(
    State(state): State<RestState>,
    Path(job_id): Path<String>,
) -> ApiResult<Json<JobDto>> {
    let service = state.service.clone();
    on_blocking_pool(move || collect_retry(&service, &job_id).map(Json)).await
}

/// State of the cluster-wide in-flight budget (`enabled: false` when
/// `transfer.global_adaptive_concurrency` is off).
async fn get_concurrency(
    State(state): State<RestState>,
) -> ApiResult<Json<TransferConcurrencyResponse>> {
    state
        .service
        .concurrency_status(TransferConcurrencyRequest::default())
        .map(Json)
        .map_err(ApiError::from_fs)
}

/// Body of `PUT /api/transfer/concurrency`. A misspelt field is an error: a
/// limit the operator believes is set must not be silently ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConcurrencyUpdateBody {
    max_connections: Option<i64>,
    /// Bytes per second.
    max_bandwidth: Option<u64>,
    /// Bytes per second.
    min_stream_rate: Option<u64>,
    max_inflight_bytes: Option<i64>,
    paused: Option<bool>,
    min_inflight_bytes: Option<i64>,
}

/// Change limits of the cluster-wide budget until the service restarts.
async fn put_concurrency(
    State(state): State<RestState>,
    body: Bytes,
) -> ApiResult<Json<TransferConcurrencyResponse>> {
    let update = serde_json::from_slice::<ConcurrencyUpdateBody>(&body)
        .map_err(|err| ApiError::bad_request(format!("invalid JSON body: {err}")))?;
    state
        .service
        .concurrency_status(TransferConcurrencyRequest {
            max_connections: update.max_connections,
            max_bandwidth: update.max_bandwidth,
            min_stream_rate: update.min_stream_rate,
            max_inflight_bytes: update.max_inflight_bytes,
            paused: update.paused,
            min_inflight_bytes: update.min_inflight_bytes,
        })
        .map(Json)
        .map_err(ApiError::from_fs)
}

/// Body of `PUT /api/transfer/concurrency/target`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConcurrencyTargetBody {
    target_bytes: i64,
}

/// Debugging aid, not configuration: set the budget the probe is at, once.
/// Answers like `GET /api/transfer/concurrency`, with the budget as it is
/// after the change.
async fn put_concurrency_target(
    State(state): State<RestState>,
    body: Bytes,
) -> ApiResult<Json<TransferConcurrencyResponse>> {
    let target = serde_json::from_slice::<ConcurrencyTargetBody>(&body)
        .map_err(|err| ApiError::bad_request(format!("invalid JSON body: {err}")))?;
    state
        .service
        .override_concurrency_target(target.target_bytes)
        .map(Json)
        .map_err(ApiError::from_fs)
}

fn collect_jobs<S: TransferStore>(
    service: &TransferService<S>,
    query: &ListJobsQuery,
) -> ApiResult<JobsResponse> {
    let kind = query.kind.as_deref().map(parse_kind).transpose()?;
    let state = query.state.as_deref().map(parse_state).transpose()?;
    validate_page_token(query.page_token.as_deref())?;

    let excluded = if query.exclude_internal_submitter.unwrap_or(false) {
        INTERNAL_SUBMITTERS
            .iter()
            .map(|value| value.to_string())
            .collect()
    } else {
        Vec::new()
    };
    let resp = service
        .list_transfers_excluding(
            ListTransfersRequest {
                kind,
                state,
                page_size: Some(query.limit.unwrap_or(DEFAULT_JOB_PAGE_SIZE)),
                page_token: query.page_token.clone(),
                submitter: query.submitter.clone(),
                tenant: query.tenant.clone(),
                path: query.path.clone(),
            },
            excluded,
        )
        .map_err(ApiError::from_fs)?;

    Ok(JobsResponse {
        jobs: resp.jobs.iter().map(job_dto).collect(),
        next_page_token: resp.next_page_token,
    })
}

fn collect_job<S: TransferStore>(
    service: &TransferService<S>,
    job_id: &str,
    query: &TaskQuery,
) -> ApiResult<JobDetailResponse> {
    let (job, counts, tasks, next_page_token, workers) = transfer_status(service, job_id, query)?;
    Ok(JobDetailResponse {
        job: job_dto(&job_to_proto(job)),
        task_summary: summary_dto(&task_summary_to_proto(counts)),
        tasks: tasks.iter().map(|task| task_dto(task, service)).collect(),
        task_workers: workers.iter().map(WorkerAddressDto::from).collect(),
        next_page_token,
    })
}

fn collect_tasks<S: TransferStore>(
    service: &TransferService<S>,
    job_id: &str,
    query: &TaskQuery,
) -> ApiResult<TasksResponse> {
    let (_, _, tasks, next_page_token, _) = transfer_status(service, job_id, query)?;
    Ok(TasksResponse {
        tasks: tasks.iter().map(|task| task_dto(task, service)).collect(),
        next_page_token,
    })
}

fn collect_tenants<S: TransferStore>(
    service: &TransferService<S>,
    query: &PageQuery,
) -> ApiResult<TenantsResponse> {
    validate_page_token(query.page_token.as_deref())?;

    let resp = service
        .list_tenant_summaries(ListTransferTenantsRequest {
            page_size: Some(query.limit.unwrap_or(DEFAULT_JOB_PAGE_SIZE)),
            page_token: query.page_token.clone(),
        })
        .map_err(ApiError::from_fs)?;

    Ok(TenantsResponse {
        tenants: resp.tenants.iter().map(tenant_dto).collect(),
        next_page_token: resp.next_page_token,
    })
}

fn collect_cancel<S: TransferStore>(
    service: &TransferService<S>,
    job_id: &str,
) -> ApiResult<JobStateResponse> {
    let job = service.get_transfer(job_id).map_err(ApiError::from_fs)?;
    let job_id = job.job_id.clone();
    let run_id = job.run_id;

    if job.state.is_terminal() || job.state == TransferState::Canceling {
        return Ok(JobStateResponse {
            job_id,
            run_id,
            state: state_name(job.state as i32),
        });
    }

    let state = service
        .request_cancel(job_id.as_str(), None)
        .map_err(|err| ApiError::conflict(err.to_string()))?;

    Ok(JobStateResponse {
        job_id,
        run_id,
        state: state_name(state as i32),
    })
}

fn collect_retry<S: TransferStore>(
    service: &TransferService<S>,
    job_id: &str,
) -> ApiResult<JobDto> {
    let job = service.get_transfer(job_id).map_err(ApiError::from_fs)?;
    if !job.state.is_terminal() {
        return Err(ApiError::conflict(format!(
            "only terminal transfers can be retried, job {} is {}",
            job.job_id,
            state_name(job.state as i32)
        )));
    }

    let retried = service.retry_transfer(job_id).map_err(ApiError::from_fs)?;
    Ok(job_dto(&job_to_proto(retried)))
}

fn transfer_status<S: TransferStore>(
    service: &TransferService<S>,
    job_id: &str,
    query: &TaskQuery,
) -> ApiResult<TransferStatusWithWorkersPage> {
    validate_page_token(query.page_token.as_deref())?;
    let page_size = query
        .limit
        .unwrap_or(DEFAULT_TASK_PAGE_SIZE)
        .clamp(1, MAX_TASK_PAGE_SIZE);
    let filter = TransferTaskFilter {
        path: non_empty(query.path.as_deref()),
        state: query.state.as_deref().map(parse_task_state).transpose()?,
        worker: non_empty(query.worker.as_deref()),
    };
    service
        .get_transfer_status_with_workers(
            job_id,
            Some(page_size),
            query.page_token.clone(),
            &filter,
        )
        .map_err(ApiError::from_fs)
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn parse_task_state(value: &str) -> ApiResult<TransferTaskState> {
    match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "pending" => Ok(TransferTaskState::Pending),
        "running" => Ok(TransferTaskState::Running),
        "completed" => Ok(TransferTaskState::Completed),
        "failed" => Ok(TransferTaskState::Failed),
        "canceled" => Ok(TransferTaskState::Canceled),
        "stale" => Ok(TransferTaskState::Stale),
        other => Err(ApiError::bad_request(format!(
            "invalid task state '{other}': expected one of pending, running, completed, \
             failed, canceled, stale"
        ))),
    }
}

fn parse_kind(value: &str) -> ApiResult<i32> {
    match value.trim().to_ascii_lowercase().as_str() {
        "load" => Ok(TransferKindProto::TransferLoad as i32),
        "export" => Ok(TransferKindProto::TransferExport as i32),
        "resync" => Ok(TransferKindProto::TransferResync as i32),
        other => Err(ApiError::bad_request(format!(
            "invalid kind '{other}': expected load, export or resync"
        ))),
    }
}

fn parse_state(value: &str) -> ApiResult<i32> {
    let state = match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "pending" => TransferStateProto::TransferPending,
        "planning" => TransferStateProto::TransferPlanning,
        "dispatching" => TransferStateProto::TransferDispatching,
        "running" => TransferStateProto::TransferRunning,
        "canceling" => TransferStateProto::TransferCanceling,
        "completed" => TransferStateProto::TransferCompleted,
        "failed" => TransferStateProto::TransferFailed,
        "canceled" => TransferStateProto::TransferCanceled,
        "partial_success" => TransferStateProto::TransferPartialSuccess,
        other => {
            return Err(ApiError::bad_request(format!(
                "invalid state '{other}': expected one of pending, planning, dispatching, \
                 running, canceling, completed, failed, canceled, partial_success"
            )))
        }
    };
    Ok(state as i32)
}

fn validate_page_token(token: Option<&str>) -> ApiResult<()> {
    if let Some(token) = token {
        if token.trim().parse::<usize>().is_err() {
            return Err(ApiError::bad_request(format!(
                "invalid page_token '{token}': expected a non-negative integer offset"
            )));
        }
    }
    Ok(())
}

fn progress_dto(progress: &TransferProgressProto) -> ProgressDto {
    ProgressDto {
        loaded_size: progress.loaded_size,
        total_size: progress.total_size,
        update_time: progress.update_time,
        message: progress.message.clone(),
        total_files: progress.total_files.unwrap_or_default(),
        loaded_files: progress.loaded_files.unwrap_or_default(),
        skipped_files: progress.skipped_files.unwrap_or_default(),
        skipped_size: progress.skipped_size.unwrap_or_default(),
    }
}

fn job_dto(job: &TransferJobStatusProto) -> JobDto {
    JobDto {
        job_id: job.job_id.clone(),
        run_id: job.run_id,
        kind: kind_name(job.kind),
        state: state_name(job.state),
        source_path: job.source_path.clone(),
        target_path: job.target_path.clone(),
        progress: progress_dto(&job.progress),
        submitter: job.submitter.clone(),
        tenant: job.tenant.clone(),
        created_at: job.created_at,
        updated_at: job.updated_at,
        owner: job.owner.clone(),
        lease_epoch: job.lease_epoch,
        lease_expire_at: job.lease_expire_at,
        cv_metadata_epoch: job.cv_metadata_epoch,
    }
}

fn task_dto<S: TransferStore>(
    task: &TransferTaskStatusProto,
    service: &TransferService<S>,
) -> TaskDto {
    let worker_address = service
        .worker_address(task.worker_id, &task.worker_session_id)
        .map(|address| WorkerAddressDto::from(&address));
    TaskDto {
        task_id: task.task_id.clone(),
        attempt_id: task.attempt_id,
        source_path: task.source_path.clone(),
        target_path: task.target_path.clone(),
        worker_id: task.worker_id,
        worker_session_id: task.worker_session_id.clone(),
        worker_address,
        state: task_state_name(task.state),
        progress: progress_dto(&task.progress),
        retry_count: task.retry_count,
        updated_at: task.updated_at,
    }
}

fn summary_dto(summary: &TransferTaskSummaryProto) -> TaskSummaryDto {
    TaskSummaryDto {
        pending: summary.pending,
        running: summary.running,
        completed: summary.completed,
        failed: summary.failed,
        canceled: summary.canceled,
        stale: summary.stale,
        completed_size: summary.completed_size,
    }
}

fn tenant_dto(summary: &TransferTenantSummaryProto) -> TenantDto {
    TenantDto {
        tenant: summary.tenant.clone(),
        pending: summary.pending,
        executing: summary.executing,
        completed: summary.completed,
        failed: summary.failed,
        canceled: summary.canceled,
        partial_success: summary.partial_success,
        total: summary.total,
    }
}

fn kind_name(kind: i32) -> String {
    match TransferKindProto::from_i32(kind) {
        Some(TransferKindProto::TransferLoad) => "load",
        Some(TransferKindProto::TransferExport) => "export",
        Some(TransferKindProto::TransferResync) => "resync",
        None => "unknown",
    }
    .to_string()
}

fn state_name(state: i32) -> String {
    match TransferStateProto::from_i32(state) {
        Some(TransferStateProto::TransferPending) => "pending",
        Some(TransferStateProto::TransferPlanning) => "planning",
        Some(TransferStateProto::TransferDispatching) => "dispatching",
        Some(TransferStateProto::TransferRunning) => "running",
        Some(TransferStateProto::TransferCanceling) => "canceling",
        Some(TransferStateProto::TransferCompleted) => "completed",
        Some(TransferStateProto::TransferFailed) => "failed",
        Some(TransferStateProto::TransferCanceled) => "canceled",
        Some(TransferStateProto::TransferPartialSuccess) => "partial_success",
        None => "unknown",
    }
    .to_string()
}

fn task_state_name(state: i32) -> String {
    match TransferTaskStateProto::from_i32(state) {
        Some(TransferTaskStateProto::TransferTaskPending) => "pending",
        Some(TransferTaskStateProto::TransferTaskRunning) => "running",
        Some(TransferTaskStateProto::TransferTaskCompleted) => "completed",
        Some(TransferTaskStateProto::TransferTaskFailed) => "failed",
        Some(TransferTaskStateProto::TransferTaskCanceled) => "canceled",
        Some(TransferTaskStateProto::TransferTaskStale) => "stale",
        None => "unknown",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use curvine_model::{TransferKind, TransferState};
    use curvine_proto::SubmitTransferRequest;

    use super::*;
    use crate::transfer::MemoryTransferStore;

    fn test_service() -> (
        Arc<MemoryTransferStore>,
        TransferService<MemoryTransferStore>,
    ) {
        let store = Arc::new(MemoryTransferStore::new());
        let service = TransferService::new(store.clone());
        (store, service)
    }

    fn submit(
        service: &TransferService<MemoryTransferStore>,
        kind: TransferKind,
        submitter: &str,
        tenant: &str,
        request_id: &str,
    ) -> String {
        let (source, target) = match kind {
            TransferKind::Load | TransferKind::Resync => (
                format!("s3://bucket/source-{request_id}"),
                format!("/cv/target-{request_id}"),
            ),
            TransferKind::Export => (
                format!("/cv/source-{request_id}"),
                format!("s3://bucket/target-{request_id}"),
            ),
        };
        service
            .submit_transfer(SubmitTransferRequest {
                kind: kind as i32,
                source_path: source,
                target_path: target,
                client_request_id: request_id.to_string(),
                submitter: submitter.to_string(),
                tenant: tenant.to_string(),
                command: Vec::new(),
                protocol_version: Some(1),
            })
            .unwrap()
            .job_id
    }

    fn submit_load(service: &TransferService<MemoryTransferStore>, request_id: &str) -> String {
        submit(service, TransferKind::Load, "tester", "default", request_id)
    }

    #[test]
    fn normalized_file_list_dedupes_and_filters_comments() {
        assert_eq!(
            normalized_files(vec![
                " a.parquet ".into(),
                "# comment".into(),
                "a.parquet".into(),
                "b.parquet".into(),
                "".into(),
            ]),
            vec!["a.parquet".to_string(), "b.parquet".to_string()]
        );
    }

    #[test]
    fn list_jobs_returns_empty_page() {
        let (_store, service) = test_service();
        let resp = collect_jobs(&service, &ListJobsQuery::default()).unwrap();
        assert!(resp.jobs.is_empty());
        assert!(resp.next_page_token.is_none());
    }

    #[test]
    fn list_jobs_filters_by_kind_state_submitter_and_tenant() {
        let (store, service) = test_service();
        let load = submit(&service, TransferKind::Load, "alice", "team-a", "r1");
        let export = submit(&service, TransferKind::Export, "bob", "team-b", "r2");
        store.set_job_state(&load, TransferState::Running);
        store.set_job_state(&export, TransferState::Completed);

        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                kind: Some("LOAD".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resp.jobs.len(), 1);
        assert_eq!(resp.jobs[0].job_id, load);
        assert_eq!(resp.jobs[0].kind, "load");
        assert_eq!(resp.jobs[0].state, "running");

        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                state: Some("completed".to_string()),
                submitter: Some("bob".to_string()),
                tenant: Some("team-b".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resp.jobs.len(), 1);
        assert_eq!(resp.jobs[0].job_id, export);
        assert_eq!(resp.jobs[0].kind, "export");

        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                tenant: Some("nobody".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(resp.jobs.is_empty());
    }

    #[test]
    fn list_jobs_query_accepts_both_spellings_of_the_exclusion() {
        let snake: ListJobsQuery =
            serde_json::from_str(r#"{"exclude_internal_submitter": true}"#).unwrap();
        assert_eq!(snake.exclude_internal_submitter, Some(true));
        let kebab: ListJobsQuery =
            serde_json::from_str(r#"{"exclude-internal-submitter": true}"#).unwrap();
        assert_eq!(kebab.exclude_internal_submitter, Some(true));
        let absent: ListJobsQuery = serde_json::from_str("{}").unwrap();
        assert_eq!(absent.exclude_internal_submitter, None);
    }

    #[test]
    fn list_jobs_can_exclude_internal_submitters() {
        let (_store, service) = test_service();
        let user = submit(&service, TransferKind::Load, "alice", "team-a", "r1");
        let internal = submit(
            &service,
            TransferKind::Export,
            curvine_model::INTERNAL_SUBMITTERS[0],
            "",
            "r2",
        );

        let all = collect_jobs(&service, &ListJobsQuery::default()).unwrap();
        assert_eq!(all.jobs.len(), 2);

        // The flag hides the write-back job and keeps the caller's own work.
        let only_user = collect_jobs(
            &service,
            &ListJobsQuery {
                exclude_internal_submitter: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(only_user.jobs.len(), 1);
        assert_eq!(only_user.jobs[0].job_id, user);

        // An explicit false is the old behaviour.
        let explicit = collect_jobs(
            &service,
            &ListJobsQuery {
                exclude_internal_submitter: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(explicit.jobs.len(), 2);
        assert!(explicit.jobs.iter().any(|job| job.job_id == internal));
    }

    #[test]
    fn list_jobs_filters_by_path_substring() {
        let (_store, service) = test_service();
        let load = submit(&service, TransferKind::Load, "alice", "team-a", "r1");
        let export = submit(&service, TransferKind::Export, "bob", "team-b", "r2");

        // Case-insensitive substring match on the target path only.
        // "S3://BUCKET" matches the export target s3://bucket/target-r2,
        // but not the load target /cv/target-r1.
        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                path: Some("S3://BUCKET".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resp.jobs.len(), 1);
        assert_eq!(resp.jobs[0].job_id, export);

        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                path: Some("target-r1".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resp.jobs.len(), 1);
        assert_eq!(resp.jobs[0].job_id, load);

        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                path: Some("target-r2".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resp.jobs.len(), 1);
        assert_eq!(resp.jobs[0].job_id, export);

        // Source paths are not searched.
        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                path: Some("source-r1".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(resp.jobs.is_empty());

        // LIKE wildcards in the input are matched literally.
        let resp = collect_jobs(
            &service,
            &ListJobsQuery {
                path: Some("%".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(resp.jobs.is_empty());
    }

    #[test]
    fn list_jobs_paginates_without_overlap() {
        let (_store, service) = test_service();
        for index in 0..3 {
            submit_load(&service, &format!("page-{index}"));
        }

        let first = collect_jobs(
            &service,
            &ListJobsQuery {
                limit: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(first.jobs.len(), 2);
        let token = first.next_page_token.clone().expect("next page token");

        let second = collect_jobs(
            &service,
            &ListJobsQuery {
                limit: Some(2),
                page_token: Some(token),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(second.jobs.len(), 1);
        assert!(second.next_page_token.is_none());
        assert!(second
            .jobs
            .iter()
            .all(|job| first.jobs.iter().all(|seen| seen.job_id != job.job_id)));
    }

    #[test]
    fn job_detail_unknown_job_returns_not_found() {
        let (_store, service) = test_service();
        let err = collect_job(&service, "missing-job", &TaskQuery::default()).unwrap_err();
        assert_eq!(err.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn job_detail_returns_job_with_empty_task_page() {
        let (_store, service) = test_service();
        let job = submit_load(&service, "detail");

        let detail = collect_job(&service, &job, &TaskQuery::default()).unwrap();
        assert_eq!(detail.job.job_id, job);
        assert_eq!(detail.job.state, "pending");
        assert!(detail.tasks.is_empty());
        assert!(detail.task_workers.is_empty());
        assert!(detail.next_page_token.is_none());
        assert_eq!(detail.task_summary.pending, 0);

        let tasks = collect_tasks(&service, &job, &TaskQuery::default()).unwrap();
        assert!(tasks.tasks.is_empty());
    }

    #[test]
    fn invalid_filters_and_page_tokens_are_bad_requests() {
        let (_store, service) = test_service();

        let err = collect_jobs(
            &service,
            &ListJobsQuery {
                kind: Some("bogus".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        let err = collect_jobs(
            &service,
            &ListJobsQuery {
                state: Some("done".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        let err = collect_jobs(
            &service,
            &ListJobsQuery {
                page_token: Some("abc".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn tenant_summary_lists_each_tenant() {
        let (_store, service) = test_service();
        submit(&service, TransferKind::Load, "alice", "team-a", "tenant-1");
        submit(&service, TransferKind::Load, "bob", "team-b", "tenant-2");

        let resp = collect_tenants(&service, &PageQuery::default()).unwrap();
        assert_eq!(resp.tenants.len(), 2);
        let team_a = resp
            .tenants
            .iter()
            .find(|item| item.tenant == "team-a")
            .expect("team-a summary");
        assert_eq!(team_a.total, 1);
        assert_eq!(team_a.pending, 1);
    }

    #[test]
    fn cancel_running_job_moves_to_canceling() {
        let (store, service) = test_service();
        let job = submit_load(&service, "cancel-running");
        store.set_job_state(&job, TransferState::Running);

        let resp = collect_cancel(&service, &job).unwrap();
        assert_eq!(resp.job_id, job);
        assert_eq!(resp.state, "canceling");
    }

    #[test]
    fn cancel_terminal_job_is_idempotent() {
        let (store, service) = test_service();
        let job = submit_load(&service, "cancel-completed");
        store.set_job_state(&job, TransferState::Completed);

        let resp = collect_cancel(&service, &job).unwrap();
        assert_eq!(resp.state, "completed");
    }

    #[test]
    fn cancel_or_retry_missing_job_returns_not_found() {
        let (_store, service) = test_service();

        let err = collect_cancel(&service, "missing-job").unwrap_err();
        assert_eq!(err.status, StatusCode::NOT_FOUND);

        let err = collect_retry(&service, "missing-job").unwrap_err();
        assert_eq!(err.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn retry_active_job_returns_conflict() {
        let (store, service) = test_service();
        let job = submit_load(&service, "retry-running");
        store.set_job_state(&job, TransferState::Running);

        let err = collect_retry(&service, &job).unwrap_err();
        assert_eq!(err.status, StatusCode::CONFLICT);
        assert!(err.message.contains("running"));
    }

    #[tokio::test]
    async fn resync_submissions_are_validated_before_they_reach_the_store() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));
        let state = RestState::new(service);
        let submit = |body: serde_json::Value| {
            let state = state.clone();
            async move {
                let mut headers = HeaderMap::new();
                headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    "application/json".parse().unwrap(),
                );
                let body = Bytes::from(serde_json::to_vec(&body).unwrap());
                submit_job(State(state), Query(StdHashMap::new()), headers, body).await
            }
        };

        // dry_run means "plan a resync without applying it"; on a load it
        // would be silently ignored, so it is refused.
        let err = submit(serde_json::json!({
            "kind": "load",
            "source_path": "s3://bucket/dir",
            "dry_run": true
        }))
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        // An unmounted Curvine path names the resync path, not an "export
        // source" the caller never asked for.
        let err = submit(serde_json::json!({
            "kind": "resync",
            "source_path": "/elsewhere/x"
        }))
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(
            err.message
                .contains("no mount covers resync path /elsewhere/x"),
            "{}",
            err.message
        );
        assert!(store.list_active_transfers().unwrap().is_empty());
    }

    #[tokio::test]
    async fn submit_job_parses_json_derives_target_and_is_idempotent() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));
        let state = RestState::new(service);

        let make_request = || {
            let mut headers = HeaderMap::new();
            headers.insert(
                axum::http::header::CONTENT_TYPE,
                "application/json".parse().unwrap(),
            );
            let body = Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "source_path": "s3://bucket/dir/a.parquet",
                    "submitter": "tester"
                }))
                .unwrap(),
            );
            (Query(StdHashMap::new()), headers, body)
        };

        let (query, headers, body) = make_request();
        let response = submit_job(State(state.clone()), query, headers, body)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);

        let (query, headers, body) = make_request();
        let response = submit_job(State(state.clone()), query, headers, body)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let jobs = store.list_active_transfers().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].target_path, "/data/dir/a.parquet");

        // A submit storm that exhausts the blocking-pool budget is rejected
        // instead of queueing indefinitely.
        let held: Vec<_> = (0..MAX_CONCURRENT_SUBMITS)
            .map(|_| state.submit_slots.clone().try_acquire_owned().unwrap())
            .collect();
        let (query, headers, body) = make_request();
        let err = submit_job(State(state.clone()), query, headers, body)
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            err.message.contains("retry shortly"),
            "unexpected message: {}",
            err.message
        );
        drop(held);

        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "text/plain".parse().unwrap(),
        );
        let mut query = StdHashMap::new();
        query.insert("source_path".to_string(), "s3://bucket/dir".to_string());
        let err = submit_job(
            State(state),
            Query(query),
            headers,
            Bytes::from("# no files\n\n"),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("file list is empty"));
    }

    #[tokio::test]
    async fn submit_job_matches_a_pre_upgrade_file_list_request_id() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::common::Utils;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));

        // Reproduce a submit accepted before the digest was versioned: it
        // persisted the request id built from the "\n"-joined digest.
        let files = vec![
            "s3://bucket/dir/a.parquet".to_string(),
            "s3://bucket/dir/b.parquet".to_string(),
        ];
        let base_request_id = TransferCommand::default_client_request_id_with_overwrite(
            TransferKind::Load,
            "s3://bucket/dir",
            "/data/dir",
            true,
        );
        let legacy_request_id = format!("{base_request_id}_files_{}", Utils::md5(files.join("\n")));
        let mut command = TransferCommand {
            kind: TransferKind::Load,
            source_path: "s3://bucket/dir".to_string(),
            target_path: "/data/dir".to_string(),
            client_request_id: legacy_request_id.clone(),
            submitter: "tester".to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: files.clone(),
        };
        command.set_overwrite(true);
        let old_job = service
            .submit_transfer(SubmitTransferRequest {
                kind: TransferKind::Load as i32,
                source_path: command.source_path.clone(),
                target_path: command.target_path.clone(),
                client_request_id: legacy_request_id,
                submitter: command.submitter.clone(),
                tenant: command.tenant.clone(),
                command: serde_json::to_vec(&command).unwrap(),
                protocol_version: Some(2),
            })
            .unwrap();

        let state = RestState::new(service);
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "source_path": "s3://bucket/dir",
                "submitter": "tester",
                "files": files,
            }))
            .unwrap(),
        );
        let response = submit_job(State(state), Query(StdHashMap::new()), headers, body)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let jobs = store.list_active_transfers().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].job_id, old_job.job_id);
    }

    #[tokio::test]
    async fn submit_job_does_not_adopt_a_pre_upgrade_row_with_a_different_file_list() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::common::Utils;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));

        // A pre-upgrade submit of two files persisted the "\n"-joined digest.
        let legacy_files = vec![
            "s3://bucket/dir/a.parquet".to_string(),
            "s3://bucket/dir/b.parquet".to_string(),
        ];
        let base_request_id = TransferCommand::default_client_request_id_with_overwrite(
            TransferKind::Load,
            "s3://bucket/dir",
            "/data/dir",
            true,
        );
        let legacy_request_id = format!(
            "{base_request_id}_files_{}",
            Utils::md5(legacy_files.join("\n"))
        );
        let mut old_command = TransferCommand {
            kind: TransferKind::Load,
            source_path: "s3://bucket/dir".to_string(),
            target_path: "/data/dir".to_string(),
            client_request_id: legacy_request_id.clone(),
            submitter: "tester".to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: legacy_files.clone(),
        };
        old_command.set_overwrite(true);
        // The old row survives after its job completed; the new submit arrives
        // afterwards, like the retry in the review scenario.
        let old_job = TransferJobRecord {
            job_key: old_command.job_key(),
            job_id: "legacy-job".to_string(),
            run_id: 1,
            kind: TransferKind::Load,
            source_path: old_command.source_path.clone(),
            target_path: old_command.target_path.clone(),
            command_json: String::from_utf8(serde_json::to_vec(&old_command).unwrap()).unwrap(),
            spec_version: 0,
            spec_blob: Vec::new(),
            mount_snapshot_json: "{}".to_string(),
            secret_ref_json: "{}".to_string(),
            cluster_snapshot_version: 0,
            cv_metadata_epoch: None,
            state: TransferState::Completed,
            owner: String::new(),
            lease_epoch: 0,
            lease_expire_at: 0,
            cancel_requested: false,
            summary: Default::default(),
            client_request_id: legacy_request_id.clone(),
            submitter: "tester".to_string(),
            tenant: String::new(),
            created_at: 1,
            updated_at: 1,
        };
        store
            .create_or_get_by_request_id_checked(old_job.clone())
            .unwrap();

        // This single-entry list joins to the same legacy digest as the stored
        // two-entry list, but it names different files: adopting the old row
        // would hand the caller a job for a different submission, or fail the
        // submit as "already bound to a different command".
        let colliding_file = legacy_files.join("\n");
        let colliding_command = TransferCommand {
            files: vec![colliding_file.clone()],
            ..Default::default()
        };
        assert_eq!(
            colliding_command.legacy_files_digest(),
            Some(Utils::md5(legacy_files.join("\n")))
        );

        let state = RestState::new(service);
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "source_path": "s3://bucket/dir",
                "submitter": "tester",
                "files": [colliding_file],
            }))
            .unwrap(),
        );
        let response = submit_job(State(state), Query(StdHashMap::new()), headers, body)
            .await
            .unwrap();

        // A created job is accepted with 202; adopting an existing row answers 200.
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let jobs = store.list_active_transfers().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_ne!(jobs[0].job_id, old_job.job_id);
        let expected_id = format!(
            "{base_request_id}_files_{}_{}",
            TransferCommand::FILES_REQUEST_ID_VERSION,
            colliding_command.files_digest().unwrap()
        );
        assert_eq!(jobs[0].client_request_id, expected_id);
        let stored = store
            .get_transfer_by_request("tester", &legacy_request_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.state, TransferState::Completed);
    }

    #[tokio::test]
    async fn submit_job_unmounted_source_returns_bad_request() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store, cache, Duration::from_secs(60));
        let state = RestState::new(service);

        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "source_path": "s3://other-bucket/a.parquet",
                "submitter": "tester"
            }))
            .unwrap(),
        );

        let err = submit_job(State(state), Query(StdHashMap::new()), headers, body)
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(
            err.message.contains("No mount found"),
            "unexpected message: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn submit_job_with_an_unavailable_mount_snapshot_is_not_a_bad_request() {
        use std::collections::HashMap as StdHashMap;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_net::net::InetAddr;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        // No snapshot yet and no reachable master: the refresh this triggers
        // fails fast on the closed port, which is the transient case.
        let mut conf = ClusterConf::default();
        conf.client.master_addrs = vec![InetAddr::new("127.0.0.1", 1)];
        conf.client.rpc_retry_max_duration_ms = 1;
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(conf, rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        let service = TransferService::with_cache(store, cache, Duration::from_secs(60));
        let state = RestState::new(service);

        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "source_path": "s3://bucket/a.parquet",
                "submitter": "tester"
            }))
            .unwrap(),
        );

        let err = submit_job(State(state), Query(StdHashMap::new()), headers, body)
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            !err.message.contains("No mount found"),
            "an unavailable snapshot must not be reported as an unmounted source: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn forced_submit_waits_out_a_slow_store_instead_of_timing_out() {
        use std::collections::HashMap as StdHashMap;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use axum::http::HeaderMap;
        use bytes::Bytes;
        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let memory = match store.as_ref() {
            TransferStoreBackend::Memory(memory) => memory,
            #[allow(unreachable_patterns)]
            _ => unreachable!(),
        };
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));
        let state = RestState::new(service.clone()).with_submit_timeout(Duration::from_millis(100));

        // Seed the finished job a forced submit will rerun.
        let source = "s3://bucket/dir/a.parquet";
        let target = "/data/dir/a.parquet";
        let request_id = TransferCommand::default_client_request_id_with_overwrite(
            TransferKind::Load,
            source,
            target,
            true,
        );
        let mut command = TransferCommand {
            kind: TransferKind::Load,
            source_path: source.to_string(),
            target_path: target.to_string(),
            client_request_id: request_id.clone(),
            submitter: "tester".to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: Vec::new(),
        };
        command.set_overwrite(true);
        let job = service
            .submit_transfer(SubmitTransferRequest {
                kind: TransferKind::Load as i32,
                source_path: source.to_string(),
                target_path: target.to_string(),
                client_request_id: request_id,
                submitter: "tester".to_string(),
                tenant: String::new(),
                command: serde_json::to_vec(&command).unwrap(),
                protocol_version: Some(1),
            })
            .unwrap();
        // A failed load is terminal (force reruns it) but stays out of the
        // Completed-only auto-repair path, which would probe the CV target.
        memory.set_job_state(&job.job_id, TransferState::Failed);

        let submit = |body: serde_json::Value| {
            let state = state.clone();
            async move {
                let mut headers = HeaderMap::new();
                headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    "application/json".parse().unwrap(),
                );
                let body = Bytes::from(serde_json::to_vec(&body).unwrap());
                submit_job(State(state), Query(StdHashMap::new()), headers, body).await
            }
        };

        // Hold the store write past the submit timeout: a forced rerun must
        // still be answered instead of the retryable 503, because its fresh
        // request id cannot be replayed by a client retry.
        let (release, started) = memory.set_gate();
        let forced = tokio::spawn(submit(serde_json::json!({
            "source_path": source,
            "submitter": "tester",
            "force": true
        })));
        while !started.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        release.send(()).unwrap();
        let response = forced.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let active = store.list_active_transfers().unwrap();
        assert_eq!(active.len(), 1);
        assert_ne!(active[0].job_id, job.job_id);

        // Without force the same slow store still maps to the retryable 503.
        let (release, started) = memory.set_gate();
        let timed_out = tokio::spawn(submit(serde_json::json!({
            "source_path": "s3://bucket/dir/slow.parquet",
            "submitter": "tester"
        })));
        while !started.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
        let err = timed_out.await.unwrap().unwrap_err();
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        release.send(()).unwrap();
    }

    #[tokio::test]
    async fn list_mounts_returns_paths_without_properties() {
        use std::time::Duration;

        use curvine_client_core::file::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_model::MountInfo;
        use curvine_runtime::runtime::AsyncRuntime;

        use crate::transfer::cluster_cache::ClusterSnapshot;
        use crate::transfer::ClusterMetadataCache;

        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        let mut properties = std::collections::HashMap::new();
        properties.insert("custom.property".to_string(), "property-value".to_string());
        cache.set_snapshot_for_test(ClusterSnapshot {
            version: 1,
            mounts: vec![MountInfo {
                ufs_path: "s3://bucket/dir".to_string(),
                cv_path: "/data/dir".to_string(),
                mount_id: 7,
                properties,
                ..Default::default()
            }],
            workers: Vec::new(),
            updated_at: 1,
        });
        let service = TransferService::with_cache(store, cache, Duration::from_secs(60));
        let Json(mounts) = list_mounts(State(RestState::new(service))).await.unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].mount_id, 7);
        assert_eq!(mounts[0].ufs_path, "s3://bucket/dir");
        assert_eq!(mounts[0].cv_path, "/data/dir");
        let json = serde_json::to_value(&mounts).unwrap();
        assert!(json[0].get("properties").is_none());
    }

    #[tokio::test]
    async fn list_mounts_without_cluster_cache_is_unavailable() {
        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let service = TransferService::new(store);
        let err = list_mounts(State(RestState::new(service)))
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn retry_terminal_job_creates_new_job() {
        let (store, service) = test_service();
        let job = submit_load(&service, "retry-completed");
        store.set_job_state(&job, TransferState::Completed);

        let retried = collect_retry(&service, &job).unwrap();
        assert_ne!(retried.job_id, job);
        assert_eq!(retried.kind, "load");
        assert_eq!(retried.state, "pending");
    }

    fn budget_state() -> (Arc<crate::concurrency::ConcurrencyController>, RestState) {
        let controller = Arc::new(crate::concurrency::ConcurrencyController::new(
            crate::concurrency::ControllerConf::default(),
            "controller-1",
            std::time::Instant::now(),
        ));
        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let service = TransferService::new(store).with_concurrency(Some(controller.clone()));
        (controller, RestState::new(service))
    }

    const MIB: i64 = 1024 * 1024;

    #[tokio::test]
    async fn put_concurrency_sets_both_ends_of_the_budget_range() {
        let (controller, state) = budget_state();
        let put = |body: &'static str| {
            put_concurrency(State(state.clone()), Bytes::from_static(body.as_bytes()))
        };

        let Json(status) =
            put(r#"{"min_inflight_bytes": 134217728, "max_inflight_bytes": 1073741824}"#)
                .await
                .unwrap();
        assert_eq!(
            (
                status.min_inflight_bytes,
                status.target_bytes,
                status.max_inflight_bytes
            ),
            (Some(128 * MIB), Some(128 * MIB), Some(1024 * MIB))
        );

        let cases = [
            (r#"{"min_inflight_byte": 268435456}"#, "unknown field"),
            (
                r#"{"min_inflight_bytes": 0}"#,
                "min_inflight_bytes must be greater than 0",
            ),
            (
                r#"{"max_inflight_bytes": 1048576, "max_connections": 9}"#,
                "0 < min <= max",
            ),
            // The budget itself is not a limit; it has a route of its own.
            (r#"{"target_bytes": 268435456}"#, "unknown field"),
        ];
        for (body, message) in cases {
            let err = put(body).await.unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{body}");
            assert!(err.message.contains(message), "{body}: {}", err.message);
        }
        let snapshot = controller.snapshot(std::time::Instant::now());
        assert_eq!(
            (
                snapshot.min_bytes,
                snapshot.target_bytes,
                snapshot.max_bytes
            ),
            (128 * MIB, 128 * MIB, 1024 * MIB)
        );
        assert_eq!(snapshot.max_connections, 0);
    }

    #[tokio::test]
    async fn put_concurrency_target_sets_the_budget_and_answers_with_the_status() {
        let (controller, state) = budget_state();
        let put = |body: &'static str| {
            put_concurrency_target(State(state.clone()), Bytes::from_static(body.as_bytes()))
        };

        let Json(status) = put(r#"{"target_bytes": 268435456}"#).await.unwrap();
        assert_eq!(status.enabled, Some(true));
        assert_eq!(status.target_bytes, Some(256 * MIB));
        let Json(read) = get_concurrency(State(state.clone())).await.unwrap();
        assert_eq!(read, status);

        let cases = [
            ("{}", "missing field `target_bytes`"),
            (
                r#"{"target_bytes": 536870912, "pin": true}"#,
                "unknown field",
            ),
            (r#"{"target_bytes": "512MB"}"#, "invalid JSON body"),
            // ControllerConf::default() probes in 64 MiB..64 GiB.
            (
                r#"{"target_bytes": 1048576}"#,
                "outside the budget range 67108864..68719476736 bytes",
            ),
        ];
        for (body, message) in cases {
            let err = put(body).await.unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{body}");
            assert!(err.message.contains(message), "{body}: {}", err.message);
        }
        assert_eq!(
            controller.snapshot(std::time::Instant::now()).target_bytes,
            256 * MIB
        );

        // A service that runs no budget has none to set.
        let store = Arc::new(TransferStoreBackend::Memory(MemoryTransferStore::new()));
        let without_budget = RestState::new(TransferService::new(store));
        let err = put_concurrency_target(
            State(without_budget),
            Bytes::from_static(br#"{"target_bytes": 268435456}"#),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("is not enabled"), "{}", err.message);
    }

    /// A store read that waits on the database must not park the runtime worker
    /// that serves the other handlers. With a single worker, a synchronous read
    /// freezes every request (including `/healthz`, which probes hit) until the
    /// store answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn slow_store_read_does_not_stall_other_handlers() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let store = MemoryTransferStore::new();
        let (release, store_started) = store.set_gate();
        let service = TransferService::new(Arc::new(TransferStoreBackend::Memory(store)));

        let slow = tokio::spawn(list_jobs(
            State(RestState::new(service.clone())),
            Query(ListJobsQuery::default()),
        ));
        while !store_started.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }

        // Both requests must be runtime tasks: the test future itself runs on
        // the block_on thread, which stays free even when a worker is parked.
        // Wait on a process channel: a tokio timer cannot fire while the only
        // runtime worker is blocked, so a regression would hang instead of
        // failing.
        let (ran_tx, ran_rx) = std::sync::mpsc::sync_channel(1);
        let cheap = tokio::spawn(async move {
            let result = list_mounts(State(RestState::new(service))).await;
            ran_tx.send(()).ok();
            result
        });
        assert!(
            ran_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            "a request did not run while the store call was blocked"
        );
        let _ = cheap.await.unwrap();

        release.send(()).ok();
        assert!(slow.await.unwrap().is_ok());
    }
}
