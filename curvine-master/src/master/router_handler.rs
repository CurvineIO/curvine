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
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use curvine_client_core::file::{FsClient, FsContext};
use curvine_config::ClusterConf;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_fault::FaultHttpControl;
use curvine_model::{
    is_sensitive_config_key, resync_ufs_start, AccessMode, FileBlocks, FileStatus, FilesystemInfo,
    FreeResult, ListOptions, MountInfo, MountOptions, Provider, StorageType, TransferCommand,
    UfsReplayStatus, UfsReplayUnskipResult, WorkerInfo, WriteType,
};
use curvine_raft::conf::JournalConfExt;
use curvine_raft::raft::storage::RocksLogStorage;
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::Runtime;
use curvine_transfer_client::TransferClient;
use curvine_unified_fs::UfsFileSystem;
use curvine_web::router::RouterHandler;
use futures::future::BoxFuture;

use crate::master::fs::{DeleteMode, MasterFilesystem, SessionSummary};
use crate::master::journal::{master_transfer_client, UfsReplayControl};
use crate::master::meta::parse_glob_pattern;
use crate::master::mount::{normalize_cv_path, MountManager};
use crate::master::MasterMetrics;
// Aliased: `axum::extract::Path` (the mount-id extractor) keeps the plain name.
use curvine_fs_api::{FileSystem, Path as FsPath};

/// Small seam around the one RPC the standby overview needs, so the fallback
/// and success paths are testable without a live multi-master cluster.
trait OverviewInfoSource: Send + Sync {
    fn get_filesystem_info(&self) -> BoxFuture<'_, FsResult<FilesystemInfo>>;
}

impl OverviewInfoSource for FsClient {
    fn get_filesystem_info(&self) -> BoxFuture<'_, FsResult<FilesystemInfo>> {
        Box::pin(FsClient::get_filesystem_info(self))
    }
}

/// Small seam around the one transfer submission the mount handler makes, so
/// the first-mount auto-resync decision is testable without a live transfer
/// service.
trait ResyncSubmitter: Send + Sync {
    /// Submits a resync of `ufs_path` into `cv_path` and returns the job id.
    fn submit_resync(
        &self,
        ufs_path: String,
        cv_path: String,
    ) -> BoxFuture<'static, FsResult<String>>;
}

impl ResyncSubmitter for TransferClient {
    fn submit_resync(
        &self,
        ufs_path: String,
        cv_path: String,
    ) -> BoxFuture<'static, FsResult<String>> {
        let client = self.clone();
        Box::pin(async move {
            let command = TransferCommand::resync(ufs_path, cv_path, false, "curvine-web");
            Ok(client.submit(command).await?.job_id)
        })
    }
}

#[derive(Clone)]
pub struct MasterRouterHandler {
    fs: MasterFilesystem,
    mount_manager: Arc<MountManager>,
    conf: ClusterConf,
    start_time: String,
    /// The same moment as `start_time` in milliseconds since the Unix epoch.
    /// `start_time` is local wall-clock time without a zone, so the Web UI
    /// computes uptime from this instead.
    start_time_ms: i64,
    metrics: &'static MasterMetrics,
    fault_http: FaultHttpControl,
    journal_store: RocksLogStorage,
    /// A standby's worker manager and inode gauges are empty, so `/api/overview`
    /// must ask the active master through the normal client RPC path.
    standby_client: Option<Arc<dyn OverviewInfoSource>>,
    /// Serializes the rendering of the metrics text output, so that concurrent
    /// scrapes never interleave partially observed values.
    render_lock: Arc<Mutex<()>>,
    /// Submits the first-mount resync as a transfer job. `None` when the
    /// client cannot be built, in which case resync stays CLI-only.
    transfer: Option<Arc<dyn ResyncSubmitter>>,
}

impl MasterRouterHandler {
    pub(crate) fn new(
        conf: ClusterConf,
        fs: MasterFilesystem,
        mount_manager: Arc<MountManager>,
        metrics: &'static MasterMetrics,
        fault_http: FaultHttpControl,
        journal_store: RocksLogStorage,
        rt: Arc<Runtime>,
    ) -> Self {
        // `/api/overview` is polled by the UI every few seconds. Do not inherit
        // the 60-second metadata retry budget here: a leader outage must reach
        // the local fallback promptly instead of stacking overlapping requests.
        let mut client_conf = conf.clone();
        client_conf.client.rpc_retry_max_duration_ms =
            client_conf.client.rpc_retry_max_duration_ms.min(3_000);
        client_conf.client.conn_retry_max_duration_ms =
            client_conf.client.conn_retry_max_duration_ms.min(1_000);
        client_conf.client.rpc_timeout_ms = client_conf.client.rpc_timeout_ms.min(3_000);
        client_conf.client.conn_timeout_ms = client_conf.client.conn_timeout_ms.min(1_000);
        let transfer: Option<Arc<dyn ResyncSubmitter>> =
            match master_transfer_client(&conf, rt.clone()) {
                Ok(client) => Some(Arc::new(client)),
                Err(err) => {
                    log::warn!("cannot create transfer client: {err}");
                    None
                }
            };
        let standby_client = match FsContext::with_rt(client_conf, rt) {
            Ok(context) => {
                let client: Arc<dyn OverviewInfoSource> =
                    Arc::new(FsClient::new(Arc::new(context)));
                Some(client)
            }
            Err(err) => {
                log::warn!("cannot create standby overview client: {err}");
                None
            }
        };
        Self {
            fs,
            mount_manager,
            conf,
            start_time: LocalTime::now_datetime(),
            start_time_ms: LocalTime::mills() as i64,
            metrics,
            fault_http,
            journal_store,
            standby_client,
            render_lock: Arc::new(Mutex::new(())),
            transfer,
        }
    }

    /// The active master's web address, used by standbys to forward mutations.
    fn leader_web_addr(&self) -> Option<String> {
        if self.fs.master_monitor.is_serving() {
            return None;
        }
        let leader_id = self
            .fs
            .master_monitor
            .follower_readiness_snapshot()
            .leader_id;
        if self.conf.journal.node_id().ok() == Some(leader_id) {
            return None;
        }
        self.conf
            .journal
            .journal_addrs
            .iter()
            .find(|peer| peer.id == leader_id)
            .map(|peer| format!("http://{}:{}", peer.hostname, self.conf.master.web_port))
    }

    fn text_output(&self) -> FsResult<String> {
        let _guard = self.render_lock.lock().unwrap_or_else(|e| e.into_inner());
        Ok(self
            .metrics
            .text_output(self.fs.clone(), Some(&self.journal_store))?)
    }

    /// The active leader's Web address, or `None` when this master is the
    /// leader. A standby cannot serve writes; the Web UI uses this to link to
    /// the active node. All masters share the configured web port.
    fn active_master_web_addr(&self) -> Option<String> {
        self.leader_web_addr()
            .map(|addr| addr.strip_prefix("http://").unwrap_or(&addr).to_string())
    }

    /// Gate for the Web write APIs: requires `master.web_write_enabled` and an
    /// active leader. A standby rejection points at the leader's Web address.
    fn check_write_allowed(&self) -> FsResult<()> {
        let active = self.fs.master_monitor.is_active();
        let addr = self.active_master_web_addr();
        if let Some(msg) =
            write_rejection(self.conf.master.web_write_enabled, active, addr.as_deref())
        {
            return err_box!("{}", msg);
        }
        Ok(())
    }

    /// Submit the first-mount resync of an `fs_mode` mount as a transfer job,
    /// mirroring the CLI's automatic resync. The mount is already stored, so a
    /// transfer service that cannot be reached is logged, not a mount failure.
    fn spawn_auto_resync(&self, mount: &MountInfo) {
        let Some(transfer) = self.transfer.clone() else {
            log::warn!(
                "auto resync for {} skipped: no transfer client",
                mount.cv_path
            );
            return;
        };
        let cv_path = match FsPath::from_str(&mount.cv_path) {
            Ok(path) => path,
            Err(err) => {
                log::warn!("auto resync for {} skipped: {err}", mount.cv_path);
                return;
            }
        };
        // The walk covers the mount root, so the UFS side is the mount's own
        // UFS path. The transfer service does the planning and the rewrite.
        let ufs_path = match resync_ufs_start(mount, &cv_path) {
            Ok(path) => path,
            Err(err) => {
                log::warn!("auto resync for {} skipped: {err}", mount.cv_path);
                return;
            }
        };
        let cv_text = cv_path.path().to_string();
        let ufs_text = ufs_path.full_path().to_string();
        // The mount already committed on this (then-leader) master. Re-check
        // leadership in the spawned task: a submit that lands on a process
        // which no longer runs the transfer scheduler waits there forever, so
        // log it as skipped instead of claiming the job was submitted.
        let monitor = self.fs.master_monitor.clone();
        tokio::spawn(async move {
            if !monitor.is_active() {
                log::warn!("auto resync for {cv_text} skipped: this master is no longer active");
                return;
            }
            match transfer.submit_resync(ufs_text, cv_text.clone()).await {
                Ok(job_id) => log::info!("auto resync submitted for {cv_text}: job {job_id}"),
                Err(err) => log::warn!("auto resync for {cv_text} was not submitted: {err}"),
            }
        });
    }
}

fn get_report(instance: &MasterRouterHandler) -> FsResult<HashMap<String, String>> {
    let output = instance.text_output()?;
    Ok(report_values(&output))
}

/// The `/report` values, read from the Prometheus text output: the capacity
/// gauges in GB, every other sample as printed. The worker counts are one
/// labelled gauge (`worker_num{tag="live"}`, ...), so each is renamed to the
/// `<tag>_workers` key the summary prints (`live_workers`, `lost_workers`).
fn report_values(output: &str) -> HashMap<String, String> {
    output
        .lines()
        .filter(|line| !line.starts_with("#"))
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let name = parts.next()?;
            let value = parts.next()?;
            let value = match name {
                "capacity" | "available" | "fs_used" => {
                    let v = value.parse::<f64>().unwrap_or(0.0);
                    let v = v / 1024.0 / 1024.0 / 1024.0;
                    format!("{:.2}GB", v)
                }
                _ => value.to_string(),
            };
            let tag = name
                .strip_prefix("worker_num{tag=\"")
                .and_then(|rest| rest.strip_suffix("\"}"));
            let name = match tag {
                Some(tag) => format!("{tag}_workers"),
                None => name.to_string(),
            };
            Some((name, value))
        })
        .collect()
}

async fn metrics(Extension(instance): Extension<Arc<MasterRouterHandler>>) -> FsResult<String> {
    instance.text_output()
}

async fn report(Extension(instance): Extension<Arc<MasterRouterHandler>>) -> FsResult<String> {
    let report = get_report(&instance)?;
    let metric = |key: &str| report.get(key).map(String::as_str).unwrap_or("N/A");
    let available = metric("available");
    let capacity = metric("capacity");
    let fs_used = metric("fs_used");
    let dir_total = metric("inode_dir_num");
    let files_total = metric("inode_file_num");
    let live_workers = metric("live_workers");
    let lost_workers = metric("lost_workers");

    let result = format!(
        r#"Curvine cluster summary:
    available: {available}
    capacity: {capacity}
    fs_used: {fs_used}
    dir_total: {dir_total}
    files_total: {files_total}
    live_workers: {live_workers}
    lost_workers: {lost_workers}
    "#
    );
    Ok(result)
}

/// Overview data source: active masters can answer from their local state, but a
/// standby's worker manager and inode gauges are empty. Fetch the leader's
/// `GetFilesystemInfo` instead of returning those empty values. A failed fetch
/// falls back to the local snapshot so a transient RPC error does not turn the
/// overview endpoint into a hard failure.
async fn overview_state(
    instance: &MasterRouterHandler,
) -> FsResult<(FilesystemInfo, usize, usize)> {
    let local = || -> FsResult<(FilesystemInfo, usize, usize)> {
        let info = instance.fs.filesystem_info()?;
        let (files, dirs) = overview_file_dir_counts(instance.fs.get_file_counts());
        Ok((info, files, dirs))
    };
    overview_state_from(
        instance.fs.master_monitor.is_active(),
        local,
        instance.standby_client.as_deref(),
    )
    .await
}

async fn overview_state_from<F>(
    active: bool,
    local: F,
    client: Option<&dyn OverviewInfoSource>,
) -> FsResult<(FilesystemInfo, usize, usize)>
where
    F: FnOnce() -> FsResult<(FilesystemInfo, usize, usize)>,
{
    if active {
        return local();
    }
    let Some(client) = client else {
        return local();
    };
    match client.get_filesystem_info().await {
        Ok(info) => {
            let files = info.inode_file_num as usize;
            let dirs = info.inode_dir_num as usize;
            Ok((info, files, dirs))
        }
        Err(err) => {
            log::warn!("standby overview fetch failed: {err}; using local snapshot");
            local()
        }
    }
}

async fn overview(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<Value>> {
    let fs = &instance.fs;
    let conf = &instance.conf;
    let start_time = &instance.start_time;
    let (filesystem_info, files_total, dir_total) = overview_state(&instance).await?;

    let expected_capacity = filesystem_info.available + filesystem_info.fs_used;
    if filesystem_info.capacity != expected_capacity {
        log::warn!(
            "Capacity inconsistency detected: capacity={}, available={}, fs_used={}, expected_capacity={}",
            filesystem_info.capacity,
            filesystem_info.available,
            filesystem_info.fs_used,
            expected_capacity
        );
    } else {
        log::debug!(
            "Capacity consistency verified: capacity={}, available={}, fs_used={}",
            filesystem_info.capacity,
            filesystem_info.available,
            filesystem_info.fs_used
        );
    }

    let master_state = format!("{:?}", fs.master_monitor.journal_state());
    // A standby master cannot serve writes; expose the leader's web address so the
    // Web UI can link to the active node. All masters share the configured web port.
    let active_master_web_addr = instance.active_master_web_addr();

    let mut res = json!({
        "cluster_id": conf.cluster_id,
        "master_addr": conf.master_addr().to_string(),
        "start_time": start_time,
        "start_time_ms": instance.start_time_ms,
        "live_workers": filesystem_info.live_workers.len(),
        "lost_workers": filesystem_info.lost_workers.len(),
        "available": filesystem_info.available,
        "capacity": filesystem_info.capacity,
        "fs_used": filesystem_info.fs_used,
        "reserved_bytes": filesystem_info.reserved_bytes,
        "files_total": files_total,
        "dir_total": dir_total,
        "master_state": master_state,
        "active_master_web_addr": active_master_web_addr,
        "web_write_enabled": conf.master.web_write_enabled,
    });
    if let Value::Object(fields) = &mut res {
        fields.extend(overview_version_fields());
    }
    Ok(Json(res))
}

/// Map the `(dir_count, file_count)` tuple returned by
/// `MasterFilesystem::get_file_counts()` to the overview response's
/// `(files_total, dir_total)` fields. Centralising the order here lets the
/// regression test below catch an accidental swap of the two counts.
fn overview_file_dir_counts(counts: (i64, i64)) -> (usize, usize) {
    let (dir_count, file_count) = counts;
    (file_count as usize, dir_count as usize)
}

/// Version metadata of the running master, added to the `/api/overview` response so the
/// Web UI can show the real build instead of a hard-coded version.
fn overview_version_fields() -> serde_json::Map<String, Value> {
    let version = curvine_sys::version::component_version("master");
    let mut fields = serde_json::Map::new();
    fields.insert("version".into(), Value::String(version.release_version));
    fields.insert("git_commit".into(), Value::String(version.git_commit));
    fields.insert("git_branch".into(), Value::String(version.git_branch));
    fields
}

async fn browse(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(params): Query<HashMap<String, String>>,
) -> FsResult<Json<Vec<FileStatus>>> {
    let fs = &instance.fs;
    let root_path = fs.fs_dir.read().root_dir().name().to_string();
    let path = params.get("path").unwrap_or(&root_path);
    let files = if parse_glob_pattern(path).0 {
        // Glob paths keep the historical "expand and return the full listing"
        // behavior; `list_options` cannot paginate a pattern.
        fs.glob_status(path)?
    } else {
        // The listing APIs are literal: an escaped metacharacter in the name
        // must be unescaped before the lookup.
        let literal = curvine_fs_api::glob::unescape_glob(path);
        match browse_list_options(path, &params)? {
            Some(opts) => fs.list_options(&literal, opts)?.take(),
            None => fs.list_status(&literal)?,
        }
    };
    Ok(Json(files))
}

/// Optional pagination for the web file browser: `limit` caps the page size
/// and `start_after` resumes after the last name of the previous page.
/// Children are name-ordered, so the last name is a stable cursor. Glob
/// patterns keep the full listing because `list_options` does not support
/// them.
fn browse_list_options(
    path: &str,
    params: &HashMap<String, String>,
) -> FsResult<Option<ListOptions>> {
    let limit = match params.get("limit") {
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) => Some(n),
            Err(_) => return err_box!("invalid limit parameter: {}", raw),
        },
        None => None,
    };
    let start_after = params.get("start_after").cloned();
    if limit.is_none() && start_after.is_none() {
        return Ok(None);
    }
    if parse_glob_pattern(path).0 {
        return Ok(None);
    }
    Ok(Some(ListOptions { limit, start_after }))
}

async fn block_locations(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(params): Query<HashMap<String, String>>,
) -> FsResult<Json<FileBlocks>> {
    let fs = &instance.fs;
    let path = match params.get("path") {
        Some(path) => path,
        None => return err_box!("missing required query parameter: path"),
    };
    let files = fs.get_block_locations(path)?;
    Ok(Json(files))
}

async fn workers(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<HashMap<String, Vec<WorkerInfo>>>> {
    let fs = &instance.fs;
    let wm = fs.worker_manager.read();
    let mut workers = HashMap::new();
    let mut live_workers = vec![];
    for live_worker in wm.worker_map.workers() {
        live_workers.push(live_worker.1.clone());
    }
    let mut lost_workers = vec![];
    for lost_worker in &wm.worker_map.lost_workers {
        lost_workers.push(lost_worker.1.clone());
    }
    workers.insert("live_workers".to_string(), live_workers);
    workers.insert("lost_workers".to_string(), lost_workers);
    Ok(Json(workers))
}

async fn add_dcm(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(params): Query<HashMap<String, String>>,
) -> FsResult<Json<Vec<String>>> {
    let fs = &instance.fs;
    let mut wm = fs.worker_manager.write();
    match params.get("workers") {
        None => err_box!("not params workers"),
        Some(v) => {
            let list = v
                .split(",")
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect();
            let res = wm.add_dcm(list);
            Ok(Json(res))
        }
    }
}

async fn get_dcm(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<Vec<String>>> {
    let fs = &instance.fs;
    let wm = fs.worker_manager.read();
    Ok(Json(wm.get_dcm()))
}

async fn remove_dcm(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(params): Query<HashMap<String, String>>,
) -> FsResult<Json<Vec<String>>> {
    let fs = &instance.fs;
    let mut wm = fs.worker_manager.write();
    match params.get("workers") {
        None => err_box!("not params workers"),
        Some(v) => {
            let list = v
                .split(",")
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect();
            let res = wm.remove_dcm(list);
            Ok(Json(res))
        }
    }
}

/// Client session leases with their ownership footprint (#1885). A zombie mount is
/// identifiable here — host, mount point, whether its lease is still live — without
/// reading the metadata database.
async fn sessions(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<Vec<SessionSummary>>> {
    Ok(Json(instance.fs.session_summary()?))
}

/// The namespace-mutating web routes gated by `master.web_write_enabled`.
/// One shared predicate keeps the write gate and the standby forwarding proxy
/// from disagreeing about which requests are mutations.
fn is_web_mutation(method: &Method, path: &str) -> bool {
    matches!(method, &Method::POST | &Method::DELETE)
        && (path == "/api/mounts"
            || path.starts_with("/api/mounts/")
            || matches!(
                path,
                "/api/fs/free"
                    | "/api/free"
                    | "/api/mount"
                    | "/api/umount"
                    | "/api/journal/ufs-replay/skip"
                    | "/api/journal/ufs-replay/unskip"
            ))
}

/// Reject the mutating web routes while `master.web_write_enabled` is off.
/// The flag used to be echoed by `/api/overview` only, so a default cluster
/// advertised writes as disabled while still accepting them.
async fn web_write_gate(State(conf): State<ClusterConf>, req: Request, next: Next) -> Response {
    if !conf.master.web_write_enabled && is_web_mutation(req.method(), req.uri().path()) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "message": "web write APIs are disabled (master.web_write_enabled = false)"
            })),
        )
            .into_response();
    }
    next.run(req).await
}

/// Bound on connecting to the active master's web port. The address comes from
/// the journal configuration, so a stale leader can sit on a partitioned node
/// where the default OS SYN retry (tens of seconds) runs to completion.
const FORWARD_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Total bound for one forwarded mutation. It exists to fail a stalled leader
/// instead of pinning the caller's request forever; the active master runs a
/// mutation synchronously, so the bound is deliberately loose.
const FORWARD_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

fn build_forward_client(
    connect_timeout: Duration,
    request_timeout: Duration,
) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(connect_timeout)
        .timeout(request_timeout)
        .build()
        .map_err(|err| err.to_string())
}

/// Shared client for standby-to-active forwarding: one connection pool for all
/// forwarded mutations instead of a client per request.
fn forward_client() -> Result<reqwest::Client, String> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| build_forward_client(FORWARD_CONNECT_TIMEOUT, FORWARD_REQUEST_TIMEOUT))
        .clone()
}

/// Standbys cannot apply mount/free mutations, and every master serves the
/// same web API, so proxy those requests to the active master instead of
/// returning a misleading success or a `503` to the caller.
///
/// The client below is shared and bounded: the journal configuration names the
/// leader, so a leader address that was just demoted, partitioned or black
/// holed would otherwise hang on the OS connect retry (tens of seconds) or,
/// once connected, wait for a reply that never comes.
async fn forward_mutation_to_leader(
    State(instance): State<Arc<MasterRouterHandler>>,
    req: Request,
    next: Next,
) -> Response {
    if !is_web_mutation(req.method(), req.uri().path()) || instance.fs.master_monitor.is_serving() {
        return next.run(req).await;
    }

    let Some(leader) = instance.leader_web_addr() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"message": "active master web address is not known"})),
        )
            .into_response();
    };
    let target = match req.uri().path_and_query() {
        Some(pq) => format!("{leader}{pq}"),
        None => leader,
    };
    let method = match reqwest::Method::from_bytes(req.method().as_str().as_bytes()) {
        Ok(method) => method,
        Err(err) => {
            return (StatusCode::BAD_REQUEST, format!("invalid method: {err}")).into_response()
        }
    };
    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0);
    let headers = req.headers().clone();
    let body = match to_bytes(req.into_body(), 2 * 1024 * 1024).await {
        Ok(body) => body,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid request body: {err}"),
            )
                .into_response()
        }
    };
    let client = match forward_client() {
        Ok(client) => client,
        Err(message) => return (StatusCode::INTERNAL_SERVER_ERROR, message).into_response(),
    };
    let mut outbound = client.request(method, &target).body(body);
    for (name, value) in &headers {
        if name == header::HOST || name == header::CONTENT_LENGTH {
            continue;
        }
        if let Ok(value) = value.to_str() {
            outbound = outbound.header(name.as_str(), value);
        }
    }
    // The active master sees this standby as the peer. Hand it the address
    // the request came from, after whatever chain the request already claims.
    if let Some(peer) = peer {
        outbound = outbound.header(FORWARDED_FOR, peer.ip().to_string());
    }
    let upstream = match outbound.send().await {
        Ok(response) => response,
        Err(err) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"message": format!("active master request failed: {err}")})),
            )
                .into_response()
        }
    };
    let status = StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let upstream_headers = upstream.headers().clone();
    let bytes = match upstream.bytes().await {
        Ok(bytes) => bytes,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("reading active master reply: {err}"),
            )
                .into_response()
        }
    };
    let mut headers_out = HeaderMap::new();
    for (name, value) in &upstream_headers {
        if matches!(
            name.as_str().to_ascii_lowercase().as_str(),
            "content-length" | "transfer-encoding" | "connection"
        ) {
            continue;
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_str(value.to_str().unwrap_or_default()),
        ) {
            headers_out.append(name, value);
        }
    }
    let mut response = match Response::builder().status(status).body(Body::from(bytes)) {
        Ok(response) => response,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("proxy response: {err}"),
            )
                .into_response()
        }
    };
    for (name, value) in headers_out {
        if let Some(name) = name {
            response.headers_mut().append(name, value);
        }
    }
    response
}

/// Mask secret property values so read APIs never return credentials to the
/// browser. Takes ownership of the already-cloned table entry, so each mount is
/// copied once (by `get_mount_table`) rather than twice per request.
fn masked_mount_info(mut info: MountInfo) -> MountInfo {
    for (key, value) in info.properties.iter_mut() {
        if is_sensitive_config_key(key) {
            *value = "******".to_string();
        }
    }
    info
}

/// One mount for the JSON API. `MountInfo` skips `bind_of` in serde (its
/// bincode layout is positional and must not grow), so add it here for the
/// human-readable responses.
fn mount_api_json(info: MountInfo) -> Value {
    let mut info = masked_mount_info(info);
    let bind_of = info.bind_of.take();
    let bind_sub_path = info.bind_sub_path.take();
    let mut value = serde_json::to_value(&info).unwrap_or(Value::Null);
    if let Value::Object(map) = &mut value {
        if let Some(bind_of) = bind_of {
            map.insert("bind_of".to_string(), json!(bind_of));
        }
        if let Some(bind_sub_path) = bind_sub_path {
            map.insert("bind_sub_path".to_string(), json!(bind_sub_path));
        }
    }
    value
}

async fn mounts(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<Vec<Value>>> {
    let mut table = instance.mount_manager.get_mount_table()?;
    // cv_path order keeps the listing contract of the mount-space API (#2666).
    table.sort_by(|a, b| a.cv_path.cmp(&b.cv_path));
    Ok(Json(table.into_iter().map(mount_api_json).collect()))
}

async fn mount_info(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(params): Query<HashMap<String, String>>,
) -> FsResult<Json<Option<Value>>> {
    let path = match params.get("path") {
        Some(p) => p,
        None => return err_box!("missing path parameter"),
    };
    let path = FsPath::from_str(path)?;
    let info = instance.mount_manager.get_mount_info(&path)?;
    Ok(Json(info.map(mount_api_json)))
}

/// Pure gate for the Web write APIs: both the configuration flag and active
/// leadership are required.
fn write_allowed(enabled: bool, active: bool) -> bool {
    enabled && active
}

/// The rejection message for a refused Web write, or `None` when the write may
/// proceed. `active_web_addr` is the leader's Web address (as exposed by
/// `/api/overview`) so a standby caller can be redirected to the active node.
fn write_rejection(enabled: bool, active: bool, active_web_addr: Option<&str>) -> Option<String> {
    if write_allowed(enabled, active) {
        return None;
    }
    if !enabled {
        return Some("Web write APIs are disabled (master.web_write_enabled = false)".to_string());
    }
    Some(match active_web_addr {
        Some(addr) => {
            format!("this master is standby; send Web writes to the active master at {addr}")
        }
        None => {
            "this master is not the active leader; Web writes are only served by the active master"
                .to_string()
        }
    })
}

/// Body of `POST /api/free`: free `path` the way `cv free [-r]` does. On a
/// cache-mode mount this drops the Curvine metadata and cached blocks (the UFS
/// data is kept and re-listed on the next access); on a mounted non-cache path
/// it only releases the cached blocks, leaving metadata and UFS untouched. An
/// unmounted path is refused, exactly as `cv free` refuses it. `path` is
/// normalized like the mount APIs, and the root is rejected: a free always
/// names an existing entry below it.
#[derive(Deserialize)]
struct FreeRequest {
    path: String,
    #[serde(default)]
    recursive: bool,
}

async fn free(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Json(req): Json<FreeRequest>,
) -> FsResult<Json<Value>> {
    instance.check_write_allowed()?;
    let path = normalize_cv_path(&req.path).map_err(FsError::invalid_argument)?;
    if path == "/" {
        return Err(FsError::invalid_argument("refusing to free the root path"));
    }
    let res = free_path(&instance, &path, req.recursive)?;
    Ok(Json(json!({ "inodes": res.inodes, "bytes": res.bytes })))
}

/// Mirror `UnifiedFileSystem::free`: a cache-mode mount drops Curvine metadata
/// and blocks, a mounted non-cache path only releases cached blocks, and an
/// unmounted path is refused just as `cv free` refuses it. The master never
/// touches the UFS here, so the backing data survives a cache-mode free.
fn free_path(instance: &MasterRouterHandler, path: &str, recursive: bool) -> FsResult<FreeResult> {
    let mount = instance
        .mount_manager
        .get_mount_info(&FsPath::from_str(path)?)?;
    match mount {
        Some(mount) if mount.is_cache_mode() => free_cache_mode(instance, path, &mount, recursive),
        Some(_) => {
            // Outside a cache-mode mount this only releases cached blocks, so a
            // non-recursive directory free is a no-op that would report
            // success. Reject it like `/api/fs/free` instead.
            let status = instance.fs.file_status(path)?;
            if status.is_dir && !recursive {
                return Err(FsError::invalid_argument(
                    "directory requires recursive=true",
                ));
            }
            instance.fs.free(path, recursive)
        }
        None => err_box!(
            "the current path is not mounted to ufs, so the `free` command cannot be executed."
        ),
    }
}

/// Cache-mode free, mirroring `UnifiedFileSystem::free_cache_mode`: delete the
/// Curvine entries permanently (`DeleteMode::Mounted`, no trash, no UFS write).
/// The mount root itself is never removed — a recursive free clears its
/// children, and a non-recursive root free is rejected just as the master
/// rejects deleting a mount point root.
fn free_cache_mode(
    instance: &MasterRouterHandler,
    path: &str,
    mount: &MountInfo,
    recursive: bool,
) -> FsResult<FreeResult> {
    let mut total = FreeResult::default();
    if path == mount.cv_path {
        if !recursive {
            return err_box!("cannot delete mount point root: {}", mount.cv_path);
        }
        for status in instance.fs.list_status(path)? {
            match instance
                .fs
                .delete_with_mode(&status.path, true, DeleteMode::Mounted)
            {
                Ok(res) => {
                    let res: FreeResult = res.into();
                    total.inodes += res.inodes;
                    total.bytes += res.bytes;
                }
                Err(FsError::FileNotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
    } else {
        total = instance
            .fs
            .delete_with_mode(path, recursive, DeleteMode::Mounted)?
            .into();
    }
    Ok(total)
}

/// Body of `POST /api/mount`: create a mount point, mirroring `cv mount`, or
/// update the existing mount at `cv_path` when `update` is set
/// (`cv mount --update`).
///
/// For a new mount, optional fields left absent keep the `cv mount` defaults
/// (7d TTL, fs mode, read-only, auto-cache on). For an update, absent
/// optional fields keep the stored mount's values, and the stored UFS path and
/// write type are never changed.
#[derive(Deserialize)]
struct MountRequest {
    cv_path: String,
    /// Required for a new mount; ignored when `update` is set, where the stored
    /// UFS path is kept.
    ufs_path: Option<String>,
    /// Update the existing mount at `cv_path` instead of creating a new one.
    /// The request `ufs_path` is ignored on update; the stored one is kept.
    #[serde(default)]
    update: bool,
    #[serde(default)]
    properties: HashMap<String, String>,
    /// Require the UFS authority path and the Curvine path to match, as
    /// `cv mount --check-path-consist` does by default.
    check_path_consist: Option<bool>,
    /// Skip the UFS reachability probe before mounting, as
    /// `cv mount --skip-ufs-probe` does. The credential gate still runs; UFS
    /// access failures surface on the first data access instead of mount time.
    skip_ufs_probe: Option<bool>,
    ttl_ms: Option<i64>,
    read_verify_ufs: Option<bool>,
    storage_type: Option<StorageType>,
    block_size: Option<i64>,
    replicas: Option<i32>,
    write_type: Option<WriteType>,
    provider: Option<Provider>,
    auto_cache: Option<bool>,
    access_mode: Option<AccessMode>,
    write_cache: Option<bool>,
}

/// Translate a mount request into [`MountOptions`].
///
/// For a new mount, absent fields fall back to the `cv mount` command defaults:
/// `write_type` is fs_mode (the CLI flag default), the rest come from the CLI
/// builder. For an update (`req.update`), absent optional fields stay `None` so
/// [`MountInfo::merge_with`] keeps the stored values instead of resetting them
/// to defaults. `ttl_action` is never sent on update: the stored write type is
/// immutable, so its stored action is the only consistent one.
fn mount_options(req: &MountRequest) -> MountOptions {
    let defaults = MountOptions::builder().build();
    if req.update {
        return MountOptions {
            update: true,
            add_properties: req.properties.clone(),
            ttl_ms: req.ttl_ms,
            ttl_action: None,
            read_verify_ufs: req.read_verify_ufs,
            storage_type: req.storage_type,
            block_size: req.block_size,
            replicas: req.replicas,
            remove_properties: Vec::new(),
            // An update never changes the write type: absent means "keep the
            // stored one" (`MountManager::update_mount` rejects any change).
            write_type: req.write_type.unwrap_or(WriteType::FsMode),
            write_type_explicit: req.write_type.is_some(),
            provider: req.provider,
            auto_cache: req.auto_cache,
            access_mode: req.access_mode,
            write_cache: req.write_cache,
        };
    }
    MountOptions {
        update: false,
        add_properties: req.properties.clone(),
        ttl_ms: req.ttl_ms.or(defaults.ttl_ms),
        ttl_action: defaults.ttl_action,
        read_verify_ufs: req.read_verify_ufs,
        storage_type: req.storage_type,
        block_size: req.block_size,
        replicas: req.replicas,
        remove_properties: Vec::new(),
        write_type: req.write_type.unwrap_or(WriteType::FsMode),
        write_type_explicit: req.write_type.is_some(),
        provider: req.provider,
        auto_cache: req.auto_cache.or(defaults.auto_cache),
        access_mode: req.access_mode.or(defaults.access_mode),
        write_cache: req.write_cache.or(defaults.write_cache),
    }
}

async fn mount(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Json(req): Json<MountRequest>,
) -> FsResult<Json<Value>> {
    instance.check_write_allowed()?;
    if req.cv_path.trim().is_empty() {
        return err_box!("Curvine path cannot be empty");
    }
    // The mount table is keyed by the exact string while every reader
    // normalizes first, so store the canonical spelling: a non-canonical path
    // would create a mount that no lookup can ever resolve.
    let cv_path_text = normalize_cv_path(&req.cv_path).map_err(FsError::invalid_argument)?;
    if cv_path_text == "/" {
        return err_box!("refusing to mount at /");
    }
    let cv_path = FsPath::from_str(&cv_path_text)?;
    // Only a create needs a UFS path; an update keeps the stored one.
    let ufs_path_text = req.ufs_path.as_deref().unwrap_or("").trim();

    if req.update {
        // An update keeps the stored UFS path and write type; the request
        // ufs_path is ignored by MountManager::update_mount. No UFS probe runs
        // here: update_mount canonicalizes and gates the merged configuration
        // (including the s3_allow_env_credentials policy) before storing it,
        // and UFS reachability surfaces on the next data access.
        let opts = mount_options(&req);
        instance
            .mount_manager
            .mount(None, &cv_path_text, ufs_path_text, &opts)?;
        let info = instance.mount_manager.get_mount_info(&cv_path)?;
        return Ok(Json(json!({ "mount": info.map(masked_mount_info) })));
    }

    if ufs_path_text.is_empty() {
        return err_box!("UFS path cannot be empty");
    }
    let ufs_path = FsPath::from_str(ufs_path_text)?;
    // Same normalized spelling the sibling `/api/mounts` stores.
    let ufs_uri = ufs_path.encode_uri();
    if req.check_path_consist.unwrap_or(true) && ufs_path.authority_path() != cv_path.path() {
        return err_box!(
            "UFS and Curvine paths must match (check_path_consist). UFS: {}, Curvine: {}",
            ufs_path.authority_path(),
            cv_path.path()
        );
    }

    let mut opts = mount_options(&req);
    // Canonicalize properties and apply the credential gate before probing, so
    // the probe uses the same configuration the stored mount will use and an
    // environment-resolved S3 credential or COSN `auto` mount is refused before
    // any UFS access.
    let mut probe_info = opts.clone().to_info(0, &cv_path_text, &ufs_uri);
    instance
        .mount_manager
        .validate_mount_config(&mut probe_info)?;
    opts.add_properties = probe_info.properties;

    // `cv mount --skip-ufs-probe`: the credential gate above still runs, but
    // the reachability probe is skipped so a mount whose identity only exists
    // on the cluster side can be stored; UFS errors surface on first access.
    if !req.skip_ufs_probe.unwrap_or(false) {
        let ufs = UfsFileSystem::new(&ufs_path, opts.add_properties.clone(), opts.provider)
            .map_err(|err| {
                FsError::common(format!(
                    "Unable to initialize UFS {}: {}. Verify the URI, mount configuration, and credentials.",
                    ufs_path.full_path(),
                    err
                ))
            })?;
        ufs.list_status(&ufs_path).await.map_err(|err| {
            FsError::common(format!(
                "Unable to access UFS {}: {}. Verify the endpoint, credentials, and network connectivity.",
                ufs_path.full_path(),
                err
            ))
        })?;
    }

    instance
        .mount_manager
        .mount(None, &cv_path_text, &ufs_uri, &opts)?;
    let info = instance.mount_manager.get_mount_info(&cv_path)?;
    // A first fs_mode mount submits a resync transfer job in the background,
    // like the CLI's first-mount auto resync (`first_fs_mode_mount`). The job
    // runs on the cluster under the cluster's UFS identity, so the local
    // `skip_ufs_probe` flag only skips the reachability probe and must not
    // suppress the resync. Updates never trigger a resync.
    if let Some(info) = &info {
        if info.is_fs_mode() {
            instance.spawn_auto_resync(info);
        }
    }
    Ok(Json(json!({ "mount": info.map(masked_mount_info) })))
}

/// Body of `POST /api/umount`: remove a mount point by Curvine path or by mount
/// id, mirroring `cv umount`. A non-empty `cv_path` takes precedence over
/// `mount_id`; at least one selector is required.
#[derive(Deserialize)]
struct UmountRequest {
    cv_path: Option<String>,
    mount_id: Option<u32>,
}

async fn umount(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Json(req): Json<UmountRequest>,
) -> FsResult<Json<Value>> {
    instance.check_write_allowed()?;
    let cv = req.cv_path.as_deref().unwrap_or("").trim();
    if !cv.is_empty() {
        instance.mount_manager.umount(cv)?;
    } else if let Some(id) = req.mount_id {
        instance.mount_manager.unmount_by_id(id)?;
    } else {
        return err_box!("umount requires a non-empty cv_path or a mount_id");
    }
    Ok(Json(json!({ "unmounted": true })))
}

/// `GET /api/journal/ufs-replay`: what the UFS replayer of this master owes
/// and, when an entry keeps failing, which entry and what it would do on UFS.
/// Answered locally, so a standby reports `is_leader = false`.
async fn ufs_replay_status(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<UfsReplayStatus>> {
    Ok(Json(instance.fs.ufs_replay_status()?))
}

const FORWARDED_FOR: &str = "x-forwarded-for";

/// Who sent a web request, for the master log: the peer address and, when a
/// standby forwarded the request, the chain it reported. This port has no
/// authentication, so the chain is a claim; it is recorded bounded and next
/// to the peer address, never instead of it.
fn web_origin(peer: Option<SocketAddr>, headers: &HeaderMap) -> String {
    let peer = peer.map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
    let chain: Vec<&str> = headers
        .get_all(FORWARDED_FOR)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    if chain.is_empty() {
        return format!("http {}", peer);
    }
    let chain: String = chain.join(", ").chars().take(128).collect();
    format!("http {} (forwarded for {})", peer, chain)
}

impl MasterRouterHandler {
    /// `MasterHandler` audits every RPC. The web routes that register or
    /// withdraw a skip leave the same record under the same switch, so the
    /// audit trail names who gave up an entry whichever way the request came.
    fn audit_ufs_replay(&self, cmd: &str, ok: bool, peer: Option<SocketAddr>, src: String) {
        if !self.conf.master.audit_logging_enabled {
            return;
        }
        let ip = peer.map(|addr| addr.ip().to_string()).unwrap_or_default();
        log::info!(
            target: "audit",
            "cmd={} ok={} ip={} src={} via=http dst=",
            cmd, ok, ip, src
        );
    }
}

/// Body of `POST /api/journal/ufs-replay/skip`: the journal indexes the
/// replayer must step over, whose UFS effects are then not performed. Without
/// `force` only the entry the replayer is failing on is accepted.
#[derive(Deserialize)]
struct UfsReplaySkipRequest {
    indexes: Vec<u64>,
    #[serde(default)]
    force: bool,
}

async fn ufs_replay_skip(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    peer: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    Json(req): Json<UfsReplaySkipRequest>,
) -> FsResult<Json<Value>> {
    instance.check_write_allowed()?;
    let peer = peer.map(|info| info.0);
    let result = instance
        .fs
        .ufs_replay_skip(&req.indexes, req.force, &web_origin(peer, &headers));
    instance.audit_ufs_replay(
        "UfsReplaySkip",
        result.is_ok(),
        peer,
        format!(
            "ufs-replay-skip force={} {}",
            req.force,
            UfsReplayControl::audit_indexes(&req.indexes)
        ),
    );
    let result = result?;
    // "registered", not "skipped": the replayer steps over them later. Taken
    // from `entries` so the two lists agree: the registry is a set, and a
    // request that names an index twice registers and gets described once.
    let registered: Vec<u64> = result.entries.iter().map(|entry| entry.index).collect();
    Ok(Json(json!({
        "registered": registered,
        "entries": result.entries,
        "status": result.status,
    })))
}

/// Body of `POST /api/journal/ufs-replay/unskip`: the journal indexes whose
/// skip registration is withdrawn.
#[derive(Deserialize)]
struct UfsReplayUnskipRequest {
    indexes: Vec<u64>,
}

async fn ufs_replay_unskip(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    peer: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    Json(req): Json<UfsReplayUnskipRequest>,
) -> FsResult<Json<UfsReplayUnskipResult>> {
    instance.check_write_allowed()?;
    let peer = peer.map(|info| info.0);
    let result = instance
        .fs
        .ufs_replay_unskip(&req.indexes, &web_origin(peer, &headers));
    instance.audit_ufs_replay(
        "UfsReplayUnskip",
        result.is_ok(),
        peer,
        format!(
            "ufs-replay-unskip {}",
            UfsReplayControl::audit_indexes(&req.indexes)
        ),
    );
    Ok(Json(result?))
}

impl RouterHandler for MasterRouterHandler {
    fn router(&self) -> Router {
        // Trust boundary: this router has no authentication layer, matching the
        // existing master web API. The mount/free mutations below are therefore
        // an admin surface on the master's private network, not a public API.
        // They are additionally gated by `master.web_write_enabled` and answer
        // 403 while it is off. Keep the master web port behind ClusterBoard/the
        // internal network; do not expose it directly.
        let instance = Arc::new(self.clone());
        let conf = self.conf.clone();
        let router = Router::new()
            .route("/metrics", get(metrics))
            .route("/report", get(report))
            .route("/api/overview", get(overview))
            .route(
                "/api/mounts",
                // The Web UI reads the full mount table with secret properties
                // masked (a superset of `mount_http::mounts`'s sanitized fields).
                get(mounts).post(
                    |Extension(instance): Extension<Arc<MasterRouterHandler>>,
                     Json(body): Json<crate::master::mount_http::MountBody>| async move {
                        crate::master::mount_http::mount_add(&instance.mount_manager, body).await
                    },
                ),
            )
            .route(
                "/api/mounts/:mount_id",
                delete(
                    |Extension(instance): Extension<Arc<MasterRouterHandler>>,
                     Path(mount_id): Path<u32>| async move {
                        crate::master::mount_http::mount_remove(&instance.mount_manager, mount_id)
                            .await
                    },
                ),
            )
            .route(
                "/api/fs/list",
                get(
                    |Extension(instance): Extension<Arc<MasterRouterHandler>>,
                     Query(params): Query<HashMap<String, String>>| async move {
                        crate::master::mount_http::fs_list(
                            &instance.fs,
                            &instance.mount_manager,
                            &params,
                        )
                        .await
                    },
                ),
            )
            .route(
                "/api/fs/free",
                post(
                    |Extension(instance): Extension<Arc<MasterRouterHandler>>,
                     Json(body): Json<crate::master::mount_http::FreeBody>| async move {
                        crate::master::mount_http::fs_free(&instance.fs, body).await
                    },
                ),
            )
            .route("/api/config", get(|| async { Json(conf) }))
            .route("/api/browse", get(browse))
            .route("/api/block_locations", get(block_locations))
            .route("/api/workers", get(workers))
            .route("/add-dcm", get(add_dcm))
            .route("/get-dcm", get(get_dcm))
            .route("/remove-dcm", get(remove_dcm))
            .route("/api/sessions", get(sessions))
            .route("/api/mount_info", get(mount_info))
            .route("/api/free", post(free))
            .route("/api/mount", post(mount))
            .route("/api/umount", post(umount))
            .route("/api/journal/ufs-replay", get(ufs_replay_status))
            .route("/api/journal/ufs-replay/skip", post(ufs_replay_skip))
            .route("/api/journal/ufs-replay/unskip", post(ufs_replay_unskip))
            .layer(middleware::from_fn_with_state(
                instance.clone(),
                forward_mutation_to_leader,
            ))
            // Runs before the forwarding proxy: a standby with writes disabled
            // answers 403 itself instead of proxying the mutation to the leader.
            .layer(middleware::from_fn_with_state(
                self.conf.clone(),
                web_write_gate,
            ))
            .layer(Extension(instance));

        self.fault_http.mount(router)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::journal::JournalSystem;
    use crate::master::Master;
    use curvine_raft::raft::storage::AppStorage;
    use curvine_runtime::common::Utils;
    use curvine_runtime::runtime::RpcRuntime;
    use raft::eraftpb::Entry;
    use raft::StateRole;
    use tower::ServiceExt;

    #[test]
    fn report_values_name_the_worker_counts() {
        let output = "# HELP capacity Total storage capacity
# TYPE capacity gauge
capacity 2147483648
inode_dir_num 3
# HELP worker_num The number of lived workers
# TYPE worker_num gauge
worker_num{tag=\"blacklist\"} 0
worker_num{tag=\"live\"} 2
worker_num{tag=\"lost\"} 1
";
        let report = report_values(output);

        assert_eq!(report["capacity"], "2.00GB");
        assert_eq!(report["inode_dir_num"], "3");
        assert_eq!(report["live_workers"], "2");
        assert_eq!(report["lost_workers"], "1");
        assert_eq!(report["blacklist_workers"], "0");
        assert!(!report.keys().any(|k| k.starts_with("worker_num")));
    }

    struct FakeOverviewSource(Result<FilesystemInfo, &'static str>);

    impl OverviewInfoSource for FakeOverviewSource {
        fn get_filesystem_info(&self) -> BoxFuture<'_, FsResult<FilesystemInfo>> {
            Box::pin(async move {
                match &self.0 {
                    Ok(info) => Ok(info.clone()),
                    Err(message) => Err(curvine_error::FsError::common(*message)),
                }
            })
        }
    }

    #[test]
    fn standby_overview_uses_the_leader_values() {
        let info = FilesystemInfo {
            available: 100,
            capacity: 200,
            fs_used: 100,
            inode_file_num: 42,
            inode_dir_num: 7,
            ..Default::default()
        };
        let source = FakeOverviewSource(Ok(info));
        let (result, files, dirs) = futures::executor::block_on(overview_state_from(
            false,
            || Ok((FilesystemInfo::default(), 0, 0)),
            Some(&source),
        ))
        .unwrap();
        assert_eq!(result.capacity, 200);
        assert_eq!(result.available, 100);
        assert_eq!(files, 42);
        assert_eq!(dirs, 7);
    }

    #[test]
    fn standby_overview_falls_back_when_the_leader_fetch_fails() {
        let source = FakeOverviewSource(Err("leader unavailable"));
        let (result, files, dirs) = futures::executor::block_on(overview_state_from(
            false,
            || {
                Ok((
                    FilesystemInfo {
                        capacity: 1,
                        ..Default::default()
                    },
                    2,
                    3,
                ))
            },
            Some(&source),
        ))
        .unwrap();
        assert_eq!(result.capacity, 1);
        assert_eq!(files, 2);
        assert_eq!(dirs, 3);
    }

    #[test]
    fn overview_version_fields_report_the_build_version() {
        let version = curvine_sys::version::component_version("master");
        let fields = overview_version_fields();

        assert!(!version.release_version.is_empty());
        assert_eq!(fields["version"], version.release_version.as_str());
        assert_eq!(fields["git_commit"], version.git_commit.as_str());
        assert_eq!(fields["git_branch"], version.git_branch.as_str());
    }

    #[test]
    fn browse_list_options_defaults_to_full_listing() {
        let params = HashMap::new();
        assert!(browse_list_options("/bigdir", &params).unwrap().is_none());
    }

    #[test]
    fn browse_list_options_builds_page_options() {
        let mut params = HashMap::new();
        params.insert("limit".to_string(), "100".to_string());
        params.insert("start_after".to_string(), "file_0099".to_string());
        let opts = browse_list_options("/bigdir", &params).unwrap().unwrap();
        assert_eq!(opts.limit, Some(100));
        assert_eq!(opts.start_after.as_deref(), Some("file_0099"));
    }

    #[test]
    fn browse_list_options_rejects_invalid_limit() {
        let mut params = HashMap::new();
        params.insert("limit".to_string(), "abc".to_string());
        assert!(browse_list_options("/bigdir", &params).is_err());
    }

    #[test]
    fn browse_list_options_keeps_glob_full_listing() {
        let mut params = HashMap::new();
        params.insert("limit".to_string(), "100".to_string());
        assert!(browse_list_options("/bigdir/*.log", &params)
            .unwrap()
            .is_none());
    }

    #[test]
    fn overview_counts_keep_files_and_dirs_unswapped() {
        // get_file_counts() returns (dir_count, file_count). Use unequal values
        // so a swapped mapping cannot satisfy both assertions.
        let (files_total, dir_total) = overview_file_dir_counts((3, 7));
        assert_eq!(files_total, 7);
        assert_eq!(dir_total, 3);
    }

    #[test]
    fn masked_mount_info_redacts_secret_properties() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://bucket/prefix".to_string(),
            properties: HashMap::from([
                (
                    "s3.credentials.access".to_string(),
                    "access-value".to_string(),
                ),
                (
                    "s3.credentials.secret".to_string(),
                    "secret-value".to_string(),
                ),
                ("s3.credentials.type".to_string(), "static".to_string()),
                (
                    "s3.endpoint_url".to_string(),
                    "https://example.com".to_string(),
                ),
            ]),
            ..Default::default()
        };

        let masked = masked_mount_info(info);
        assert_eq!(masked.properties["s3.credentials.access"], "******");
        assert_eq!(masked.properties["s3.credentials.secret"], "******");
        assert_eq!(masked.properties["s3.credentials.type"], "static");
        assert_eq!(masked.properties["s3.endpoint_url"], "https://example.com");
    }

    fn web_gate_handler(web_write_enabled: bool) -> MasterRouterHandler {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.web_write_enabled = web_write_enabled;
        conf.master.meta_dir =
            Utils::test_sub_dir(format!("web-write-gate/meta-{}", Utils::rand_str(6)));
        conf.journal.journal_dir =
            Utils::test_sub_dir(format!("web-write-gate/journal-{}", Utils::rand_str(6)));
        let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        MasterRouterHandler {
            fs,
            mount_manager,
            conf: conf.clone(),
            start_time: LocalTime::now_datetime(),
            start_time_ms: LocalTime::mills() as i64,
            metrics: Master::get_metrics().unwrap(),
            fault_http: FaultHttpControl::default(),
            journal_store: RocksLogStorage::from_conf(&conf.journal, true),
            standby_client: None,
            render_lock: Arc::new(Mutex::new(())),
            transfer: None,
        }
    }

    #[tokio::test]
    async fn web_write_gate_rejects_mutations_when_disabled() {
        let router = web_gate_handler(false).router();

        for (method, uri, body) in [
            (
                Method::POST,
                "/api/mounts",
                r#"{"cv_path":"/staging/x","ufs_path":"s3://bucket/x"}"#,
            ),
            (Method::DELETE, "/api/mounts/1", ""),
            (Method::POST, "/api/fs/free", r#"{"path":"/data"}"#),
            (
                Method::POST,
                "/api/mount",
                r#"{"cv_path":"/staging/x","ufs_path":"s3://bucket/x"}"#,
            ),
            (Method::POST, "/api/free", r#"{"path":"/data"}"#),
            (Method::POST, "/api/umount", r#"{"cv_path":"/staging/x"}"#),
            (
                Method::POST,
                "/api/journal/ufs-replay/skip",
                r#"{"indexes":[1]}"#,
            ),
            (
                Method::POST,
                "/api/journal/ufs-replay/unskip",
                r#"{"indexes":[1]}"#,
            ),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
        }

        // Reads are not gated: the mount listing stays available.
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/mounts")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    /// A handler on a real journal system: unlike `web_gate_handler`, its
    /// filesystem carries the UFS replay control.
    fn ufs_replay_handler() -> (MasterRouterHandler, JournalSystem) {
        Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.web_write_enabled = true;
        conf.master.meta_dir =
            Utils::test_sub_dir(format!("web-ufs-replay/meta-{}", Utils::rand_str(6)));
        conf.journal.journal_dir =
            Utils::test_sub_dir(format!("web-ufs-replay/journal-{}", Utils::rand_str(6)));
        let js = JournalSystem::from_conf(&conf).unwrap();
        let fs = MasterFilesystem::with_js(&conf, &js);
        fs.master_monitor
            .set_role_for_test(curvine_raft::raft::RoleState::Leader);
        let handler = MasterRouterHandler {
            fs,
            mount_manager: js.mount_manager(),
            conf,
            start_time: LocalTime::now_datetime(),
            start_time_ms: LocalTime::mills() as i64,
            metrics: Master::get_metrics().unwrap(),
            fault_http: FaultHttpControl::default(),
            journal_store: js.log_store(),
            standby_client: None,
            render_lock: Arc::new(Mutex::new(())),
            transfer: None,
        };
        (handler, js)
    }

    async fn json_call(
        router: &Router,
        method: Method,
        uri: &str,
        body: &str,
    ) -> (StatusCode, Value) {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[test]
    fn ufs_replay_api_reports_status_and_registers_skips() {
        let (handler, js) = ufs_replay_handler();
        let router = handler.router();
        let rt = Runtime::single();
        const STATUS: &str = "/api/journal/ufs-replay";
        const SKIP: &str = "/api/journal/ufs-replay/skip";
        const UNSKIP: &str = "/api/journal/ufs-replay/unskip";
        const FORCED: &str = r#"{"indexes":[1],"force":true}"#;

        // One committed entry stays owed, (ufs_applied, applied] = (0, 1]: the
        // replayer is retired first, or it would consume the entry mid-test.
        js.journal_loader().ufs_loader().stop();
        js.append_committed_entry_for_test(Entry {
            index: 1,
            term: 1,
            ..Default::default()
        })
        .unwrap();
        rt.block_on(js.journal_loader().role_change(StateRole::Leader))
            .unwrap();
        // The applied entry is of term 1; a leader only serves writes once
        // its raft term matches, otherwise the POST is forwarded away.
        handler.fs.master_monitor.set_term_for_test(1);

        let (code, status) = rt.block_on(json_call(&router, Method::GET, STATUS, ""));
        assert_eq!(code, StatusCode::OK, "{status}");
        assert_eq!(status["applied"], 1);
        assert_eq!(status["ufs_applied"], 0);
        assert_eq!(status["pending"], 1);
        assert_eq!(status["stalled"], false);
        assert_eq!(status["is_leader"], true);
        assert_eq!(status["skip_indexes"], json!([]));
        assert!(status.get("failing").is_none(), "{status}");

        // A replayer that is not leading would drop the skip, so it refuses it.
        js.journal_loader().ufs_loader().set_leader(false);
        let (code, rep) = rt.block_on(json_call(&router, Method::POST, SKIP, FORCED));
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{rep}");
        assert!(
            rep["message"].as_str().unwrap().contains("not running"),
            "{rep}"
        );

        js.journal_loader().ufs_loader().set_leader(true);
        let out_of_range = r#"{"indexes":[2],"force":true}"#;
        let (code, rep) = rt.block_on(json_call(&router, Method::POST, SKIP, out_of_range));
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{rep}");
        assert!(
            rep["message"]
                .as_str()
                .unwrap()
                .contains("index 2 is outside the owed range (0, 1]"),
            "{rep}"
        );

        // A body without `force` is the guarded skip: entry 1 is owed but the
        // replayer is not failing on it, so naming it is refused.
        let (code, rep) = rt.block_on(json_call(&router, Method::POST, SKIP, r#"{"indexes":[1]}"#));
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{rep}");
        assert!(
            rep["message"]
                .as_str()
                .unwrap()
                .contains("not failing on any entry"),
            "{rep}"
        );

        let (code, rep) = rt.block_on(json_call(&router, Method::POST, SKIP, FORCED));
        assert_eq!(code, StatusCode::OK, "{rep}");
        assert_eq!(rep["registered"], json!([1]));
        // The entry carries no UFS operation, and the answer says so.
        assert_eq!(rep["entries"], json!([{ "index": 1, "ops": [] }]));
        assert_eq!(rep["status"]["skip_indexes"], json!([1]));

        // Naming an index twice registers it once, and the answer says so: the
        // registry is a set, and `entries` describes the index once.
        let dup = r#"{"indexes":[1,1],"force":true}"#;
        let (code, rep) = rt.block_on(json_call(&router, Method::POST, SKIP, dup));
        assert_eq!(code, StatusCode::OK, "{rep}");
        assert_eq!(rep["registered"], json!([1]), "{rep}");
        assert_eq!(rep["entries"], json!([{ "index": 1, "ops": [] }]), "{rep}");

        let (code, status) = rt.block_on(json_call(&router, Method::GET, STATUS, ""));
        assert_eq!(code, StatusCode::OK, "{status}");
        assert_eq!(status["is_leader"], true);
        assert_eq!(status["skip_indexes"], json!([1]));

        let both = r#"{"indexes":[1,5]}"#;
        let (code, rep) = rt.block_on(json_call(&router, Method::POST, UNSKIP, both));
        assert_eq!(code, StatusCode::OK, "{rep}");
        assert_eq!(rep["withdrawn"], json!([1]));
        assert_eq!(rep["not_registered"], json!([5]));
        assert_eq!(rep["status"]["skip_indexes"], json!([]));
        assert_eq!(rep["status"]["ufs_applied"], 0);

        drop(router);
        drop(handler);
        js.shutdown();
    }

    #[test]
    fn ufs_replay_skip_and_unskip_are_web_mutations() {
        // The predicate drives both the 403 gate and the standby forwarding.
        for path in [
            "/api/journal/ufs-replay/skip",
            "/api/journal/ufs-replay/unskip",
        ] {
            assert!(is_web_mutation(&Method::POST, path), "{path}");
        }
        assert!(!is_web_mutation(&Method::GET, "/api/journal/ufs-replay"));
    }

    #[test]
    fn web_origin_names_the_peer_and_bounds_the_forwarded_chain() {
        let peer: SocketAddr = "192.0.2.9:4242".parse().unwrap();
        assert_eq!(web_origin(None, &HeaderMap::new()), "http unknown");
        assert_eq!(
            web_origin(Some(peer), &HeaderMap::new()),
            "http 192.0.2.9:4242"
        );

        // A standby appends its own header to whatever the request claimed.
        let mut headers = HeaderMap::new();
        headers.append(FORWARDED_FOR, HeaderValue::from_static("192.0.2.7"));
        headers.append(FORWARDED_FOR, HeaderValue::from_static("192.0.2.8"));
        assert_eq!(
            web_origin(Some(peer), &headers),
            "http 192.0.2.9:4242 (forwarded for 192.0.2.7, 192.0.2.8)"
        );

        // The chain is caller-controlled; it must not grow the log line.
        let mut headers = HeaderMap::new();
        headers.append(
            FORWARDED_FOR,
            HeaderValue::from_str(&"x".repeat(4096)).unwrap(),
        );
        let origin = web_origin(Some(peer), &headers);
        assert!(origin.starts_with("http 192.0.2.9:4242 (forwarded for x"));
        assert!(origin.len() < 200, "{}", origin.len());
    }

    #[tokio::test]
    async fn web_write_gate_passes_mutations_when_enabled() {
        // fs_only_for_test leaves the monitor a serving leader (term 0 ==
        // applied term 0), so the request reaches the real handler: fs_free
        // rejects "/" with 400, proving the gate let the mutation through.
        let response = web_gate_handler(true)
            .router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/fs/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["message"], "refusing to free /");
    }

    #[tokio::test]
    async fn free_requires_an_absolute_non_root_path() {
        let handler = web_gate_handler(true);
        // `/api/free` refuses an unmounted path (like `cv free`), so this test
        // mounts an fs-mode UFS: it only exercises path normalization.
        let _ = mount_local_ufs(&handler, "/data", false).await;
        handler.fs.create("/data/file.log", true).unwrap();
        let router = handler.router();

        for (body, message) in [
            (r#"{"path":"/"}"#, "refusing to free the root path"),
            (r#"{"path":""}"#, "refusing to free the root path"),
            (r#"{"path":"data"}"#, "Curvine path must be absolute: data"),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/free")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            let text = value["message"].as_str().unwrap_or_default();
            assert!(text.starts_with(message), "{status} {body}: {text}");
        }

        // The normalized path still reaches the handler.
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/data//file.log/"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn free_rejects_a_non_recursive_directory() {
        let handler = web_gate_handler(true);
        // Freeing an unmounted path is refused (like `cv free`), so mount an
        // fs-mode UFS to reach the non-cache branch this test covers.
        let _ = mount_local_ufs(&handler, "/data", false).await;
        handler.fs.create("/data/file.log", true).unwrap();
        let router = handler.router();

        // Outside a cache-mode mount this would only release the directory's
        // own blocks, so it is rejected instead of reporting a no-op success.
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/data"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        let text = value["message"].as_str().unwrap_or_default();
        assert!(
            text.starts_with("directory requires recursive=true"),
            "{text}"
        );
        assert!(handler.fs.exists("/data").unwrap());

        // Recursive is accepted and the metadata stays in this mode.
        let response = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/data","recursive":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(handler.fs.exists("/data").unwrap());
    }

    #[test]
    fn write_allowed_requires_flag_and_leadership() {
        assert!(!write_allowed(false, false));
        assert!(!write_allowed(false, true));
        assert!(!write_allowed(true, false));
        assert!(write_allowed(true, true));
    }

    #[test]
    fn write_rejection_is_empty_when_allowed() {
        assert!(write_rejection(true, true, None).is_none());
    }

    #[test]
    fn write_rejection_names_the_disabled_flag() {
        let msg = write_rejection(false, true, None).unwrap();
        assert!(msg.contains("web_write_enabled"), "{msg}");
    }

    #[test]
    fn write_rejection_redirects_standby_to_the_leader() {
        let msg = write_rejection(true, false, Some("leader-host:9001")).unwrap();
        assert!(msg.contains("standby"), "{msg}");
        assert!(msg.contains("leader-host:9001"), "{msg}");
    }

    #[test]
    fn write_rejection_without_a_known_leader_still_refuses() {
        let msg = write_rejection(true, false, None).unwrap();
        assert!(msg.contains("active"), "{msg}");
    }

    /// A handler backed by an in-memory filesystem, with the write gate and
    /// role set explicitly. Shared by the Web write API tests.
    fn test_handler(web_write_enabled: bool, active: bool) -> MasterRouterHandler {
        use crate::master::journal::JournalSystem;
        use crate::master::Master;
        use curvine_runtime::common::Utils;

        Master::init_test_metrics();
        let test_name = Utils::rand_str(6);
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.web_write_enabled = web_write_enabled;
        conf.master.meta_dir = Utils::test_sub_dir(format!("router-handler-test/meta-{test_name}"));
        conf.journal.journal_dir =
            Utils::test_sub_dir(format!("router-handler-test/journal-{test_name}"));

        let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
        if active {
            fs.master_monitor.set_term_for_test(1);
            fs.master_monitor.set_applied_term_for_test(1);
        } else {
            fs.master_monitor
                .set_role_for_test(curvine_raft::raft::RoleState::Follower);
        }
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        let journal_store = RocksLogStorage::from_conf(&conf.journal, true);
        let rt = Arc::new(Runtime::single());
        MasterRouterHandler::new(
            conf,
            fs,
            mount_manager,
            Master::get_metrics().unwrap(),
            FaultHttpControl::default(),
            journal_store,
            rt,
        )
    }

    async fn call_free(handler: &MasterRouterHandler, path: &str) -> FsResult<Json<Value>> {
        free(
            Extension(Arc::new(handler.clone())),
            Json(FreeRequest {
                path: path.to_string(),
                recursive: false,
            }),
        )
        .await
    }

    #[tokio::test]
    async fn free_rejects_when_the_write_gate_is_disabled() {
        let handler = test_handler(false, true);
        handler.fs.create("/free-gate-off", true).unwrap();

        let err = call_free(&handler, "/free-gate-off").await.unwrap_err();
        assert!(err.to_string().contains("web_write_enabled"), "{err}");
        // The refused write left the file in place.
        assert!(handler.fs.file_status("/free-gate-off").is_ok());
    }

    #[tokio::test]
    async fn free_rejects_on_standby() {
        let handler = test_handler(true, false);
        let err = call_free(&handler, "/anything").await.unwrap_err();
        assert!(err.to_string().contains("active"), "{err}");
    }

    #[tokio::test]
    async fn free_serves_an_active_leader_with_the_gate_open() {
        let handler = test_handler(true, true);
        handler.fs.create("/free-plain", true).unwrap();

        // The gate lets the mutation reach the handler: an unmounted path is
        // refused by the free logic itself (as `cv free` does), not by the gate.
        let err = call_free(&handler, "/free-plain").await.unwrap_err();
        assert!(err.to_string().contains("not mounted"), "{err}");
        // The refused free left the file in place.
        assert!(handler.fs.file_status("/free-plain").is_ok());
    }

    async fn call_free_recursive(
        handler: &MasterRouterHandler,
        path: &str,
    ) -> FsResult<Json<Value>> {
        free(
            Extension(Arc::new(handler.clone())),
            Json(FreeRequest {
                path: path.to_string(),
                recursive: true,
            }),
        )
        .await
    }

    /// Mount a local `file://` UFS dir at `cv` (cache-mode when `cache` is
    /// true, fs-mode otherwise) and return the UFS dir path.
    async fn mount_local_ufs(handler: &MasterRouterHandler, cv: &str, cache: bool) -> String {
        use curvine_runtime::common::Utils;
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/free-ufs-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut req = mount_request(cv, &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        req.write_type = Some(if cache {
            WriteType::CacheMode
        } else {
            WriteType::FsMode
        });
        let _ = call_mount(handler, req).await.unwrap();
        dir
    }

    #[tokio::test]
    async fn free_cache_mode_subpath_drops_metadata_but_keeps_ufs() {
        let handler = test_handler(true, true);
        let dir = mount_local_ufs(&handler, "/free-cache", true).await;
        let ufs_file = std::path::Path::new(&dir).join("file");
        std::fs::write(&ufs_file, b"ufs-payload").unwrap();

        handler.fs.create("/free-cache/file", true).unwrap();
        assert!(handler.fs.file_status("/free-cache/file").is_ok());

        let Json(res) = call_free(&handler, "/free-cache/file").await.unwrap();
        assert_eq!(res["inodes"], 1);

        // Curvine metadata is removed; the UFS object is untouched.
        assert!(handler.fs.file_status("/free-cache/file").is_err());
        assert_eq!(std::fs::read(&ufs_file).unwrap(), b"ufs-payload");
    }

    #[tokio::test]
    async fn free_cache_mode_over_http_drops_metadata_but_keeps_ufs() {
        let handler = test_handler(true, true);
        let dir = mount_local_ufs(&handler, "/free-http-cache", true).await;
        let ufs_file = std::path::Path::new(&dir).join("file");
        std::fs::write(&ufs_file, b"ufs-payload").unwrap();
        handler.fs.create("/free-http-cache/file", true).unwrap();
        assert!(handler.fs.file_status("/free-http-cache/file").is_ok());

        // Drive the real Web router (write gate + leader forwarding + handler)
        // over HTTP, so the endpoint itself is what is verified.
        let response = handler
            .router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/free-http-cache/file"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["inodes"], 1);

        // Curvine metadata is removed; the UFS object is untouched.
        assert!(handler.fs.file_status("/free-http-cache/file").is_err());
        assert_eq!(std::fs::read(&ufs_file).unwrap(), b"ufs-payload");
    }

    #[tokio::test]
    async fn free_fs_mode_over_http_keeps_metadata_and_ufs() {
        let handler = test_handler(true, true);
        let dir = mount_local_ufs(&handler, "/free-http-fsmode", false).await;
        let ufs_file = std::path::Path::new(&dir).join("file");
        std::fs::write(&ufs_file, b"ufs-payload").unwrap();
        handler.fs.create("/free-http-fsmode/file", true).unwrap();

        // A non-cache (fs_mode) free only releases cached blocks; it must not
        // drop the Curvine metadata or touch the UFS, matching `cv free`.
        let response = handler
            .router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/free-http-fsmode/file"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        // No cached blocks exist in this test, so nothing is released.
        assert_eq!(value["inodes"], 0);
        assert_eq!(value["bytes"], 0);

        // Metadata and the UFS object both survive the non-cache free.
        assert!(handler.fs.file_status("/free-http-fsmode/file").is_ok());
        assert_eq!(std::fs::read(&ufs_file).unwrap(), b"ufs-payload");
    }

    #[tokio::test]
    async fn free_unmounted_over_http_is_refused_like_cli() {
        let handler = test_handler(true, true);
        handler.fs.create("/free-http-plain", true).unwrap();

        // `cv free` refuses a path that is not mounted to a UFS; the Web
        // endpoint must refuse it too instead of releasing blocks.
        let response = handler
            .router()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/free")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"path":"/free-http-plain"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        // The free handler surfaces FsError as a 500 with a message body.
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert!(
            value["message"].as_str().unwrap().contains("not mounted"),
            "{value}"
        );
        // The refused free left the file in place.
        assert!(handler.fs.file_status("/free-http-plain").is_ok());
    }

    #[tokio::test]
    async fn free_cache_mode_root_recursive_clears_children_keeps_root() {
        let handler = test_handler(true, true);
        let dir = mount_local_ufs(&handler, "/free-cache-root", true).await;
        std::fs::write(std::path::Path::new(&dir).join("a"), b"a").unwrap();
        std::fs::write(std::path::Path::new(&dir).join("b"), b"b").unwrap();

        handler.fs.create("/free-cache-root/a", true).unwrap();
        handler.fs.create("/free-cache-root/b", true).unwrap();

        let Json(res) = call_free_recursive(&handler, "/free-cache-root")
            .await
            .unwrap();
        assert_eq!(res["inodes"], 2);

        // Children are gone, the mount root and its UFS data survive.
        assert!(handler.fs.file_status("/free-cache-root/a").is_err());
        assert!(handler.fs.file_status("/free-cache-root/b").is_err());
        assert!(handler.fs.file_status("/free-cache-root").unwrap().is_dir);
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/free-cache-root").unwrap())
            .unwrap()
            .is_some());
        assert!(std::path::Path::new(&dir).join("a").exists());
        assert!(std::path::Path::new(&dir).join("b").exists());

        // A non-recursive free of the mount root is refused, like the master
        // rejects deleting a mount point root.
        assert!(call_free(&handler, "/free-cache-root").await.is_err());
    }

    #[tokio::test]
    async fn free_fs_mode_mount_keeps_metadata() {
        let handler = test_handler(true, true);
        let dir = mount_local_ufs(&handler, "/free-fsmode", false).await;
        let ufs_file = std::path::Path::new(&dir).join("file");
        std::fs::write(&ufs_file, b"ufs-payload").unwrap();

        handler.fs.create("/free-fsmode/file", true).unwrap();

        // A non-cache mount only releases blocks: metadata stays.
        let _ = call_free(&handler, "/free-fsmode/file").await.unwrap();
        assert!(handler.fs.file_status("/free-fsmode/file").is_ok());
        assert_eq!(std::fs::read(&ufs_file).unwrap(), b"ufs-payload");
    }

    fn mount_request(cv: &str, ufs: &str) -> MountRequest {
        MountRequest {
            cv_path: cv.to_string(),
            ufs_path: Some(ufs.to_string()),
            update: false,
            properties: HashMap::new(),
            check_path_consist: None,
            skip_ufs_probe: None,
            ttl_ms: None,
            read_verify_ufs: None,
            storage_type: None,
            block_size: None,
            replicas: None,
            write_type: None,
            provider: None,
            auto_cache: None,
            access_mode: None,
            write_cache: None,
        }
    }

    async fn call_mount(handler: &MasterRouterHandler, req: MountRequest) -> FsResult<Json<Value>> {
        mount(Extension(Arc::new(handler.clone())), Json(req)).await
    }

    async fn call_umount(
        handler: &MasterRouterHandler,
        req: UmountRequest,
    ) -> FsResult<Json<Value>> {
        umount(Extension(Arc::new(handler.clone())), Json(req)).await
    }

    fn umount_by_path(cv: &str) -> UmountRequest {
        UmountRequest {
            cv_path: Some(cv.to_string()),
            mount_id: None,
        }
    }

    #[test]
    fn mount_options_defaults_match_cli_command() {
        let opts = mount_options(&mount_request("/mnt", "file:///tmp/mnt"));
        assert!(!opts.update);
        assert_eq!(opts.ttl_ms, Some(7 * 24 * 3600 * 1000));
        // `cv mount --write-type` defaults to fs_mode, not the model builder's
        // CacheMode fallback.
        assert_eq!(opts.write_type, WriteType::FsMode);
        assert_eq!(opts.auto_cache, Some(true));
        assert_eq!(opts.access_mode, Some(AccessMode::ReadOnly));
        assert_eq!(opts.write_cache, Some(false));
    }

    #[test]
    fn mount_options_applies_explicit_overrides() {
        let mut req = mount_request("/mnt", "s3://bucket/mnt");
        req.write_type = Some(WriteType::FsMode);
        req.access_mode = Some(AccessMode::ReadWrite);
        req.auto_cache = Some(false);
        req.write_cache = Some(true);
        req.ttl_ms = Some(1000);
        req.replicas = Some(2);
        req.properties = HashMap::from([("k".to_string(), "v".to_string())]);

        let opts = mount_options(&req);
        assert_eq!(opts.write_type, WriteType::FsMode);
        assert_eq!(opts.access_mode, Some(AccessMode::ReadWrite));
        assert_eq!(opts.auto_cache, Some(false));
        assert_eq!(opts.write_cache, Some(true));
        assert_eq!(opts.ttl_ms, Some(1000));
        assert_eq!(opts.replicas, Some(2));
        assert_eq!(opts.add_properties["k"], "v");
    }

    #[tokio::test]
    async fn mount_rejects_when_the_write_gate_is_disabled() {
        let handler = test_handler(false, true);
        let err = call_mount(
            &handler,
            mount_request("/mnt-gate-off", "file:///tmp/mnt-gate-off"),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("web_write_enabled"), "{err}");
        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/mnt-gate-off").unwrap())
            .unwrap();
        assert!(stored.is_none());
    }

    #[tokio::test]
    async fn mount_rejects_on_standby() {
        let handler = test_handler(true, false);
        let err = call_mount(
            &handler,
            mount_request("/mnt-standby", "file:///tmp/mnt-standby"),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("active"), "{err}");
    }

    #[tokio::test]
    async fn mount_rejects_empty_paths() {
        let handler = test_handler(true, true);
        assert!(call_mount(&handler, mount_request("", "file:///tmp/x"))
            .await
            .is_err());
        assert!(call_mount(&handler, mount_request("/x", "")).await.is_err());
        // The UFS path is only required for a create, but it must then be present.
        let mut no_ufs = mount_request("/y", "");
        no_ufs.ufs_path = None;
        let err = call_mount(&handler, no_ufs).await.unwrap_err();
        assert!(err.to_string().contains("UFS path"), "{err}");
    }

    #[tokio::test]
    async fn mount_rejects_path_mismatch_by_default() {
        let handler = test_handler(true, true);
        // Fails the consistency check before any UFS probe is attempted.
        let err = call_mount(&handler, mount_request("/different", "s3://bucket/data"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("check_path_consist"), "{err}");
    }

    #[tokio::test]
    async fn mount_rejects_env_resolved_s3_before_probing() {
        let handler = test_handler(true, true);
        let mut req = mount_request("/s3env", "s3://bucket/s3env");
        req.check_path_consist = Some(false);
        req.properties = HashMap::from([
            (
                "s3.endpoint_url".to_string(),
                "http://s3.example.com".to_string(),
            ),
            ("s3.region_name".to_string(), "cn-test-1".to_string()),
            ("s3.credentials.type".to_string(), "auto".to_string()),
        ]);

        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(
            err.to_string().contains("s3_allow_env_credentials"),
            "{err}"
        );
        // Refused before any UFS probe: no mount point was created.
        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/s3env").unwrap())
            .unwrap();
        assert!(stored.is_none());
    }

    #[tokio::test]
    async fn mount_succeeds_for_local_ufs() {
        use curvine_runtime::common::Utils;

        let handler = test_handler(true, true);
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/mnt-ufs-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let mut req = mount_request("/web-mnt-local", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        req.properties = HashMap::from([(
            "s3.credentials.secret".to_string(),
            "secret-value".to_string(),
        )]);

        let Json(res) = call_mount(&handler, req).await.unwrap();
        let mount = &res["mount"];
        assert_eq!(mount["cv_path"], "/web-mnt-local");
        assert_eq!(mount["ufs_path"], format!("file://{dir}"));
        // The default write type is fs_mode, whose TTL action is Free (the CLI
        // derives the same pair), not the cache-mode Delete.
        assert_eq!(mount["write_type"], "FsMode");
        assert_eq!(mount["ttl_action"], "Free");
        // Secret properties are masked in the response.
        assert_eq!(mount["properties"]["s3.credentials.secret"], "******");

        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-mnt-local").unwrap())
            .unwrap();
        assert!(stored.is_some());
    }

    #[tokio::test]
    async fn mount_stores_the_canonical_curvine_path() {
        use curvine_runtime::common::Utils;

        let handler = test_handler(true, true);
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/mnt-canon-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // A non-canonical spelling is accepted but stored under the same key
        // every reader derives, so the mount stays resolvable.
        let mut req = mount_request("/web-mnt-canon//", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        let Json(res) = call_mount(&handler, req).await.unwrap();
        assert_eq!(res["mount"]["cv_path"], "/web-mnt-canon");

        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-mnt-canon").unwrap())
            .unwrap();
        assert!(stored.is_some(), "the canonical key must resolve the mount");
    }

    #[tokio::test]
    async fn mount_skip_ufs_probe_stores_an_unreachable_ufs() {
        use curvine_runtime::common::Utils;

        let recorder = Arc::new(RecordingSubmitter::default());
        let mut handler = test_handler(true, true);
        handler.transfer = Some(recorder.clone());
        // A local path that does not exist: the reachability probe would fail.
        // test_sub_dir creates its directory, so append an absent child.
        let parent = Utils::test_sub_dir(format!(
            "router-handler-test/mnt-missing-{}",
            Utils::rand_str(6)
        ));
        let missing = std::path::Path::new(&parent).join("absent");
        let ufs = format!("file://{}", missing.display());

        // Without the flag the probe refuses the mount.
        let mut req = mount_request("/web-mnt-skip-probe", &ufs);
        req.check_path_consist = Some(false);
        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(err.to_string().contains("Unable to access UFS"), "{err}");

        // With --skip-ufs-probe the mount is stored without touching the UFS.
        let mut req = mount_request("/web-mnt-skip-probe", &ufs);
        req.check_path_consist = Some(false);
        req.skip_ufs_probe = Some(true);
        let Json(res) = call_mount(&handler, req).await.unwrap();
        assert_eq!(res["mount"]["cv_path"], "/web-mnt-skip-probe");
        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-mnt-skip-probe").unwrap())
            .unwrap();
        assert!(stored.is_some());
        // The resync is a cluster-side transfer job, so skipping this host's
        // probe still submits it, matching `cv mount --skip-ufs-probe`.
        let got = wait_submissions(&recorder).await;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1, "/web-mnt-skip-probe");
        assert!(got[0].0.contains("absent"), "ufs path: {}", got[0].0);
    }

    #[tokio::test]
    async fn mount_skip_ufs_probe_still_enforces_the_credential_gate() {
        let handler = test_handler(true, true);
        let mut req = mount_request("/s3env-skip", "s3://bucket/s3env-skip");
        req.check_path_consist = Some(false);
        req.skip_ufs_probe = Some(true);
        req.properties = HashMap::from([
            (
                "s3.endpoint_url".to_string(),
                "http://s3.example.com".to_string(),
            ),
            ("s3.region_name".to_string(), "cn-test-1".to_string()),
            ("s3.credentials.type".to_string(), "auto".to_string()),
        ]);

        // Skipping the probe does not bypass the credential gate: an
        // environment-resolved S3 credential is still refused before storage.
        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(
            err.to_string().contains("s3_allow_env_credentials"),
            "{err}"
        );
        let stored = handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/s3env-skip").unwrap())
            .unwrap();
        assert!(stored.is_none());
    }

    #[test]
    fn mount_options_update_keeps_omitted_fields_none() {
        let mut req = mount_request("/mnt", "file:///tmp/mnt");
        req.update = true;
        let opts = mount_options(&req);
        assert!(opts.update);
        // Omitted optional fields stay None so merge_with keeps the stored values.
        assert_eq!(opts.ttl_ms, None);
        assert_eq!(opts.ttl_action, None);
        assert_eq!(opts.read_verify_ufs, None);
        assert_eq!(opts.auto_cache, None);
        assert_eq!(opts.access_mode, None);
        assert_eq!(opts.write_cache, None);
    }

    #[test]
    fn mount_options_update_applies_explicit_fields() {
        let mut req = mount_request("/mnt", "file:///tmp/mnt");
        req.update = true;
        req.auto_cache = Some(false);
        req.ttl_ms = Some(1000);
        req.read_verify_ufs = Some(true);
        let opts = mount_options(&req);
        assert!(opts.update);
        assert_eq!(opts.auto_cache, Some(false));
        assert_eq!(opts.ttl_ms, Some(1000));
        assert_eq!(opts.read_verify_ufs, Some(true));
        // ttl_action is never sent on update: the stored write type is immutable.
        assert_eq!(opts.ttl_action, None);
    }

    #[tokio::test]
    async fn umount_rejects_when_the_write_gate_is_disabled() {
        let handler = test_handler(false, true);
        let err = call_umount(&handler, umount_by_path("/x"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("web_write_enabled"), "{err}");
    }

    #[tokio::test]
    async fn umount_rejects_on_standby() {
        let handler = test_handler(true, false);
        let err = call_umount(&handler, umount_by_path("/x"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("active"), "{err}");
    }

    #[tokio::test]
    async fn umount_requires_a_selector() {
        let handler = test_handler(true, true);
        let err = call_umount(
            &handler,
            UmountRequest {
                cv_path: None,
                mount_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("cv_path"), "{err}");
        // A blank cv_path with no id is refused as well.
        let err = call_umount(&handler, umount_by_path("   "))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cv_path"), "{err}");
    }

    #[tokio::test]
    async fn umount_removes_a_mount_by_path_and_by_id() {
        use curvine_runtime::common::Utils;
        let handler = test_handler(true, true);

        // By Curvine path.
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/umount-a-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut req = mount_request("/web-umount-path", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        let _ = call_mount(&handler, req).await.unwrap();
        let _ = call_umount(&handler, umount_by_path("/web-umount-path"))
            .await
            .unwrap();
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-umount-path").unwrap())
            .unwrap()
            .is_none());

        // By mount id.
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/umount-b-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut req = mount_request("/web-umount-id", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        let Json(res) = call_mount(&handler, req).await.unwrap();
        let id = res["mount"]["mount_id"].as_u64().unwrap() as u32;
        let _ = call_umount(
            &handler,
            UmountRequest {
                cv_path: None,
                mount_id: Some(id),
            },
        )
        .await
        .unwrap();
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-umount-id").unwrap())
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn umount_accepts_a_non_canonical_path_spelling() {
        use curvine_runtime::common::Utils;
        let handler = test_handler(true, true);

        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/umount-slash-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut req = mount_request("/web-umount-slash", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        let _ = call_mount(&handler, req).await.unwrap();

        // The mount table keys on the canonical path; a trailing/doubled slash
        // spelling must still resolve to the same entry as `mount`/`free` do.
        let _ = call_umount(&handler, umount_by_path("/web-umount-slash///"))
            .await
            .unwrap();
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-umount-slash").unwrap())
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn umount_resolves_a_raw_spelling_stored_through_the_rpc_path() {
        use curvine_runtime::common::Utils;
        let handler = test_handler(true, true);

        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/umount-raw-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // The RPC Mount handler hands the caller's cv_path to the manager
        // untouched; storage must still key on the canonical spelling.
        let opts = MountOptions::builder().build();
        handler
            .mount_manager
            .mount(None, "/web-umount-raw/", &format!("file://{dir}"), &opts)
            .unwrap();
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-umount-raw").unwrap())
            .unwrap()
            .is_some());

        // The raw spelling resolves through umount too.
        let _ = call_umount(&handler, umount_by_path("/web-umount-raw/"))
            .await
            .unwrap();
        assert!(handler
            .mount_manager
            .get_mount_info(&FsPath::from_str("/web-umount-raw").unwrap())
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn umount_by_id_removes_a_legacy_raw_spelling_entry() {
        use curvine_runtime::common::Utils;
        let handler = test_handler(true, true);
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/umount-raw-by-id-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // An entry stored before the mount side canonicalized (or restored
        // from the journal) keeps its raw key. By-id removal must still reach
        // it: `unmount_by_id` operates on the exact stored key, and
        // `UnMountRequest` carries only cv_path so no other path reaches it.
        let info =
            MountOptions::builder()
                .build()
                .to_info(7, "/web-raw-by-id/", &format!("file://{dir}"));
        handler.mount_manager.unprotected_add_mount(info).unwrap();

        let _ = call_umount(
            &handler,
            UmountRequest {
                cv_path: None,
                mount_id: Some(7),
            },
        )
        .await
        .unwrap();
        assert!(!handler.mount_manager.has_mounted(7).unwrap());
    }

    #[tokio::test]
    async fn umount_rejects_missing_mount() {
        let handler = test_handler(true, true);
        let err = call_umount(&handler, umount_by_path("/no-such-mount"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("failed found"), "{err}");
        let err = call_umount(
            &handler,
            UmountRequest {
                cv_path: None,
                mount_id: Some(999_999),
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("failed found"), "{err}");
    }

    #[tokio::test]
    async fn mount_update_preserves_stored_values() {
        use curvine_runtime::common::Utils;
        let handler = test_handler(true, true);
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/upd-ufs-{}",
            Utils::rand_str(6)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let mut req = mount_request("/web-update", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        req.ttl_ms = Some(123_456);
        req.auto_cache = Some(false);
        req.read_verify_ufs = Some(true);
        let _ = call_mount(&handler, req).await.unwrap();

        // Update only auto_cache; the omitted TTL and read_verify_ufs survive,
        // and the stored UFS path is kept even though the request carries none.
        let mut upd = mount_request("/web-update", "");
        upd.update = true;
        upd.ufs_path = None;
        upd.auto_cache = Some(true);
        let Json(res) = call_mount(&handler, upd).await.unwrap();
        let mount = &res["mount"];
        assert_eq!(mount["ttl_ms"], 123_456);
        assert_eq!(mount["auto_cache"], true);
        assert_eq!(mount["read_verify_ufs"], true);
        assert_eq!(mount["ufs_path"], format!("file://{dir}"));
    }

    #[tokio::test]
    async fn mount_update_rejects_missing_mount() {
        let handler = test_handler(true, true);
        let mut req = mount_request("/no-such-mount", "");
        req.update = true;
        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(err.to_string().contains("not found"), "{err}");
    }

    #[tokio::test]
    async fn mount_update_rejects_when_the_write_gate_is_disabled() {
        let handler = test_handler(false, true);
        let mut req = mount_request("/x", "");
        req.update = true;
        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(err.to_string().contains("web_write_enabled"), "{err}");
    }

    #[tokio::test]
    async fn mount_update_rejects_env_resolved_s3_credential() {
        let handler = test_handler(true, true);
        // Seed an environment-resolved S3 mount directly, bypassing the UFS probe.
        let mut info = MountOptions::builder()
            .build()
            .to_info(1, "/s3upd", "s3://bucket/s3upd");
        info.properties = HashMap::from([
            (
                "s3.endpoint_url".to_string(),
                "http://s3.example.com".to_string(),
            ),
            ("s3.region_name".to_string(), "cn-test-1".to_string()),
            ("s3.credentials.type".to_string(), "auto".to_string()),
        ]);
        handler.mount_manager.unprotected_add_mount(info).unwrap();

        // The update path must enforce the same credential gate as a new mount.
        let mut req = mount_request("/s3upd", "");
        req.update = true;
        let err = call_mount(&handler, req).await.unwrap_err();
        assert!(
            err.to_string().contains("s3_allow_env_credentials"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn forwarding_fails_a_leader_that_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept the connection but never reply: a leader that is reachable at
        // the TCP level and stalled behind it.
        let stalled = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
            drop(socket);
        });

        let client =
            build_forward_client(Duration::from_millis(500), Duration::from_millis(750)).unwrap();
        let started = std::time::Instant::now();
        let err = client
            .post(format!("http://{addr}/api/mounts"))
            .body("{}")
            .send()
            .await
            .expect_err("a stalled leader must time out");
        assert!(err.is_timeout(), "expected a timeout, got {err}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the request must fail at the client timeout, took {:?}",
            started.elapsed()
        );
        stalled.abort();
    }

    /// Records the resync submissions a handler makes, so the mount tests can
    /// assert what the transfer service would have received.
    #[derive(Default)]
    struct RecordingSubmitter {
        submissions: Mutex<Vec<(String, String)>>,
    }

    impl RecordingSubmitter {
        fn submissions(&self) -> Vec<(String, String)> {
            self.submissions.lock().unwrap().clone()
        }
    }

    impl ResyncSubmitter for RecordingSubmitter {
        fn submit_resync(
            &self,
            ufs_path: String,
            cv_path: String,
        ) -> BoxFuture<'static, FsResult<String>> {
            self.submissions.lock().unwrap().push((ufs_path, cv_path));
            Box::pin(async { Ok("rec-job".to_string()) })
        }
    }

    /// Wait for the background submission to land; the mount handler spawns it.
    async fn wait_submissions(recorder: &RecordingSubmitter) -> Vec<(String, String)> {
        for _ in 0..200 {
            let got = recorder.submissions();
            if !got.is_empty() {
                return got;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("no resync submission within 2s");
    }

    #[tokio::test]
    async fn first_fs_mode_mount_submits_a_resync_job() {
        use curvine_runtime::common::Utils;
        let recorder = Arc::new(RecordingSubmitter::default());
        let mut handler = test_handler(true, true);
        handler.transfer = Some(recorder.clone());
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/auto-resync-{}",
            Utils::rand_str(6)
        ));

        let mut req = mount_request("/web-auto-resync", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        req.write_type = Some(WriteType::FsMode);
        let _ = call_mount(&handler, req).await.unwrap();

        // One resync job covering this mount root, submitted in the background.
        let got = wait_submissions(&recorder).await;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1, "/web-auto-resync");
        assert!(got[0].0.contains(&dir), "ufs path: {}", got[0].0);

        // An update of the same mount does not submit another resync.
        let mut upd = mount_request("/web-auto-resync", "");
        upd.update = true;
        upd.ttl_ms = Some(999);
        let _ = call_mount(&handler, upd).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(recorder.submissions().len(), 1);
    }

    #[tokio::test]
    async fn cache_mode_mount_submits_no_resync_job() {
        use curvine_runtime::common::Utils;
        let recorder = Arc::new(RecordingSubmitter::default());
        let mut handler = test_handler(true, true);
        handler.transfer = Some(recorder.clone());
        let dir = Utils::test_sub_dir(format!(
            "router-handler-test/cache-no-resync-{}",
            Utils::rand_str(6)
        ));

        let mut req = mount_request("/web-cache-no-resync", &format!("file://{dir}"));
        req.check_path_consist = Some(false);
        req.write_type = Some(WriteType::CacheMode);
        let _ = call_mount(&handler, req).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(recorder.submissions().is_empty());
    }
}
