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
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use serde_json::{json, Value};

use curvine_client_core::file::{FsClient, FsContext};
use curvine_config::ClusterConf;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_fault::FaultHttpControl;
use curvine_model::{FileBlocks, FileStatus, FilesystemInfo, ListOptions, WorkerInfo};
use curvine_raft::conf::JournalConfExt;
use curvine_raft::raft::storage::RocksLogStorage;
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::Runtime;
use curvine_web::router::RouterHandler;
use futures::future::BoxFuture;

use crate::master::fs::{HostDrainStatus, MasterFilesystem, SessionSummary};
use crate::master::journal::DecommissionOp;
use crate::master::meta::parse_glob_pattern;
use crate::master::mount::MountManager;
use crate::master::MasterMetrics;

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
    let active_master_web_addr = instance
        .leader_web_addr()
        .map(|addr| addr.strip_prefix("http://").unwrap_or(&addr).to_string());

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
    let files = match browse_list_options(path, &params)? {
        Some(opts) => fs.list_options(path, opts)?.take(),
        None => fs.list_status(path)?,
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
    change_dcm(&instance.fs, params, DecommissionOp::Add).await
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
    change_dcm(&instance.fs, params, DecommissionOp::Remove).await
}

async fn change_dcm(
    fs: &MasterFilesystem,
    params: HashMap<String, String>,
    op: DecommissionOp,
) -> FsResult<Json<Vec<String>>> {
    let Some(workers) = params.get("workers") else {
        return err_box!("not params workers");
    };
    let hosts = workers
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map(str::to_owned)
        .collect();
    Ok(Json(fs.set_decommission(hosts, op).await?))
}

/// Only the new admin routes use these status codes; the legacy routes keep
/// their existing response format and error mapping.
type DrainHttpError = (StatusCode, Json<Value>);

fn drain_error(error: FsError) -> DrainHttpError {
    let code = match error {
        FsError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
        FsError::FileNotFound(_) => StatusCode::NOT_FOUND,
        FsError::NotLeaderMaster(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(json!({"message": error.to_string()})))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainHostQuery {
    host: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainChangeQuery {
    workers: String,
}

fn validate_drain_host(host: &str) -> FsResult<&str> {
    let host = host.trim();
    if host.is_empty()
        || host.len() > 253
        || !(host.parse::<std::net::IpAddr>().is_ok()
            || host
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')))
    {
        return Err(FsError::invalid_argument(
            "Expected a hostname or IP address without a port",
        ));
    }
    Ok(host)
}

async fn decommission_status(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(query): Query<DrainHostQuery>,
) -> Result<Json<Vec<HostDrainStatus>>, DrainHttpError> {
    let host = query
        .host
        .as_deref()
        .map(validate_drain_host)
        .transpose()
        .map_err(drain_error)?;
    let mut rows = instance.fs.decommission_status().map_err(drain_error)?;
    if let Some(host) = host {
        rows.retain(|row| row.hostname == host);
        if rows.is_empty() {
            return Err(drain_error(MasterFilesystem::unknown_decommission_host(
                host,
            )));
        }
    }
    Ok(Json(rows))
}

async fn pause_dcm(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(query): Query<DrainChangeQuery>,
) -> Result<Json<Value>, DrainHttpError> {
    change_drain(&instance.fs, &query.workers, DecommissionOp::Pause)
        .await
        .map_err(drain_error)
}

async fn resume_dcm(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
    Query(query): Query<DrainChangeQuery>,
) -> Result<Json<Value>, DrainHttpError> {
    change_drain(&instance.fs, &query.workers, DecommissionOp::Resume)
        .await
        .map_err(drain_error)
}

async fn change_drain(
    fs: &MasterFilesystem,
    workers: &str,
    op: DecommissionOp,
) -> FsResult<Json<Value>> {
    let mut hosts = workers
        .split(',')
        .map(validate_drain_host)
        .map(|host| host.map(str::to_owned))
        .collect::<FsResult<Vec<_>>>()?;
    hosts.sort_unstable();
    hosts.dedup();
    fs.set_decommission(hosts.clone(), op).await?;
    Ok(Json(
        json!({"hosts": hosts, "paused": op == DecommissionOp::Pause}),
    ))
}

/// Client session leases with their ownership footprint (#1885). A zombie mount is
/// identifiable here — host, mount point, whether its lease is still live — without
/// reading the metadata database.
async fn sessions(
    Extension(instance): Extension<Arc<MasterRouterHandler>>,
) -> FsResult<Json<Vec<SessionSummary>>> {
    Ok(Json(instance.fs.session_summary()?))
}

/// Standbys cannot apply mount/free mutations, and every master serves the
/// same web API, so proxy those requests to the active master instead of
/// returning a misleading success or a `503` to the caller.
async fn forward_mutation_to_leader(
    State(instance): State<Arc<MasterRouterHandler>>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path().to_string();
    let is_mutation = matches!(req.method(), &Method::POST | &Method::DELETE)
        && (path == "/api/mounts" || path.starts_with("/api/mounts/") || path == "/api/fs/free");
    if !is_mutation || instance.fs.master_monitor.is_serving() {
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
    let client = match reqwest::Client::builder().no_proxy().build() {
        Ok(client) => client,
        Err(err) => return (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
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

impl RouterHandler for MasterRouterHandler {
    fn router(&self) -> Router {
        // Trust boundary: this router has no authentication layer, matching the
        // existing master web API. The mount/free mutations below are therefore
        // an admin surface on the master's private network, not a public API.
        // Keep the master web port behind ClusterBoard/the internal network;
        // do not expose it directly.
        let instance = Arc::new(self.clone());
        let conf = self.conf.clone();
        let router = Router::new()
            .route("/metrics", get(metrics))
            .route("/report", get(report))
            .route("/api/overview", get(overview))
            .route(
                "/api/mounts",
                get(
                    |Extension(instance): Extension<Arc<MasterRouterHandler>>| async move {
                        crate::master::mount_http::mounts(&instance.mount_manager).await
                    },
                )
                .post(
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
            .route("/api/decommission", get(decommission_status))
            .route("/pause-dcm", get(pause_dcm))
            .route("/resume-dcm", get(resume_dcm))
            .route("/api/sessions", get(sessions))
            .layer(middleware::from_fn_with_state(
                instance.clone(),
                forward_mutation_to_leader,
            ))
            .layer(Extension(instance));

        self.fault_http.mount(router)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
