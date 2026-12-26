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

use crate::block::{BlockClient, BlockClientPool, RdmaClientEnv, WriteLimiter};
use crate::file::WriteBudget;
use crate::file::{FsClient, MasterHandshake, SessionPathTracker, WorkerPrecheck};
use crate::ClientMetrics;
use curvine_config::ClusterConf;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::RpcCode;
use curvine_io::CacheManager;
use curvine_io::IOResult;
use curvine_model::ProtoUtils;
use curvine_model::{ClientAddress, WorkerAddress, WorkerInfo};
use curvine_net::net::NetUtils;
use curvine_proto::{ClientAddressProto, ClientHeartbeatRequest, ClientHeartbeatResponse};
use curvine_rpc::client::{ClientConf, ClusterConnector};
use curvine_runtime::common::{TimeSpent, Utils};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::FastRwLock;
use fxhash::FxHasher;
use log::{debug, info, warn};
use moka::policy::EvictionPolicy;
use moka::sync::{Cache, CacheBuilder};
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::future::Future;
use std::hash::BuildHasherDefault;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

static CLIENT_METRICS: OnceCell<ClientMetrics> = OnceCell::new();

// Bound sticky-path state per client session. SessionPathTracker caps retained
// keys at 4 KiB each and conservatively pins all reads to the leader on overflow.
const SESSION_PATH_TRACKER_CAPACITY: usize = 1_024;

// The core feature of the file system is thread-safe, which can be shared between multiple threads through Arc.
// 1. The cluster configuration file is saved.
// 2. Create client.
// 3. Perceive master switching.
pub struct FsContext {
    pub(crate) conf: ClusterConf,
    pub(crate) connector: Arc<ClusterConnector>,
    pub(crate) client_addr: ClientAddress,
    pub(crate) os_cache: CacheManager,
    pub(crate) failed_workers: Cache<u32, WorkerAddress, BuildHasherDefault<FxHasher>>,
    pub(crate) block_pool: Arc<BlockClientPool>,
    session_path_tracker: SessionPathTracker,
    /// Queued-byte budget shared by every buffered writer of this client.
    pub(crate) write_budget: Arc<WriteBudget>,
    /// Write bandwidth budget shared by every block writer of this client.
    pub(crate) write_limiter: Arc<WriteLimiter>,
    // Client-master handshake result: the master's advertised version /
    // protocol / capabilities (or a legacy marker when the master does not
    // advertise a compatibility contract). Populated by the first
    // GetFilesystemInfo call and shared by every FsClient clone. Stored
    // inline: FsContext itself is only ever shared behind an `Arc`, so the
    // interior-mutable FastRwLock needs no extra heap allocation.
    master_handshake: FastRwLock<MasterHandshake>,
    // Last-known live workers reported by the master on GetFilesystemInfo,
    // keyed by worker_id. Used by the T10 client-side worker pre-check to
    // evaluate a worker's structured version before opening a data connection.
    live_workers: FastRwLock<HashMap<u32, WorkerInfo>>,
    // Client-side worker pre-check (diagnose-only): evaluates a worker's
    // version/protocol/capabilities against the client's own supported range
    // plus the master-advertised bounds, and warns (never rejects) when a
    // worker looks incompatible.
    worker_precheck: FastRwLock<WorkerPrecheck>,
    // Whether this session has already reported its component_info to the
    // master. Handshake metadata is sent once per mount/session; the flag
    // keeps GetFilesystemInfo (which backs FUSE statfs and may be called
    // frequently) from carrying the payload on every request.
    handshake_reported: AtomicBool,
    // Guards the one-time lazy handshake: the first ordinary master RPC of a
    // session runs the client-master handshake first (best-effort), so every
    // client path (CLI, SDK, data-transfer, FUSE, direct
    // CurvineFileSystem/UnifiedFileSystem users) reports component_info and
    // caches the master's compatibility contract — not only FUSE mount.
    handshake_lock: tokio::sync::Mutex<()>,
    handshake_started: AtomicBool,
    // Whether the master acknowledged the most recent `ClientHeartbeat`. Starts
    // false and is cleared on any failure, so a lock is only stamped
    // session-owned while a lease is actually confirmed (#1878).
    session_active: AtomicBool,
    /// Local mount path this session serves, carried on every `ClientHeartbeat`
    // so the master can attribute a session to a mount and `/api/sessions` can
    // name the mount behind a zombie row (#2930). Only the FUSE mount knows it;
    // SDK/CLI/data-transfer sessions never set it and keep reporting `None`.
    // Interior mutability because the context is shared behind an `Arc` and the
    // mount path is recorded after construction.
    session_mount_point: FastRwLock<Option<String>>,
    /// Client-side RDMA environment (None when `[client.rdma].enabled = false` or degraded to TCP).
    pub(crate) rdma_env: Option<Arc<RdmaClientEnv>>,
}

impl FsContext {
    pub fn new(conf: impl Into<ClusterConf>) -> FsResult<Self> {
        let conf = conf.into();
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        Self::with_rt(conf, rt)
    }

    pub fn with_rt(conf: impl Into<ClusterConf>, rt: Arc<Runtime>) -> FsResult<Self> {
        Self::with_rt_and_client_name(conf, rt, None)
    }

    /// Build a context that adopts `client_name` instead of generating a fresh
    /// UUID.
    ///
    /// The FUSE hot-reload successor passes the previous process's client name
    /// so it keeps owning what that name owns: the master keys file locks and
    /// writer sessions by client id, and the client heartbeat leases both by
    /// name, so adopting the name keeps lock unlock/re-lock working and stops
    /// the session reaper from releasing locks and writers the restored mount
    /// still holds (#2693). `None` or an empty name falls back to a fresh UUID.
    pub fn with_rt_and_client_name(
        conf: impl Into<ClusterConf>,
        rt: Arc<Runtime>,
        client_name: Option<String>,
    ) -> FsResult<Self> {
        let conf = conf.into();
        if conf.client.follower_reads_enabled && conf.client.follower_write_sticky_ms == 0 {
            return err_box!(
                "client.follower_write_sticky_ms must be greater than zero when follower reads are enabled"
            );
        }
        conf.client
            .rdma
            .validate()
            .map_err(|e| FsError::common(e.to_string()))?;

        let client_name = client_name
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(Utils::uuid);
        let hostname = conf.client.hostname.to_owned();
        let ip = NetUtils::local_ip(&hostname);
        let client_addr = ClientAddress {
            client_name,
            hostname,
            ip_addr: ip,
            port: 0,
        };
        let rdma_env = RdmaClientEnv::from_client_conf(
            &conf.client.rdma,
            &client_addr.hostname,
            &client_addr.client_name,
        )?;

        CLIENT_METRICS
            .get_or_init(|| ClientMetrics::new(&conf.client.metadata_operation_buckets).unwrap());

        let connector = ClusterConnector::with_rt(conf.client_rpc_conf(), rt.clone());
        for node in conf.master_nodes() {
            connector.add_node(node)?;
        }

        let os_cache = CacheManager::new(
            conf.client.enable_read_ahead,
            conf.client.read_ahead_len,
            conf.client.drop_cache_len,
            conf.client.read_chunk_size as i64,
        );

        let exclude_workers = CacheBuilder::default()
            .time_to_live(Duration::from_millis(conf.client.failed_worker_ttl_ms))
            .eviction_policy(EvictionPolicy::lru())
            .build_with_hasher(BuildHasherDefault::<FxHasher>::default());

        let write_budget = WriteBudget::new(conf.client.write_buffer_bytes()).unwrap();
        let write_limiter = Arc::new(WriteLimiter::new(conf.client.write_limit_bytes_per_sec()));

        let block_pool = Arc::new(BlockClientPool::new(
            conf.client.enable_block_conn_pool,
            conf.client.block_conn_idle_size,
            conf.client.block_conn_idle_time_ms,
        ));
        let session_path_tracker = SessionPathTracker::new(
            SESSION_PATH_TRACKER_CAPACITY,
            Duration::from_millis(conf.client.follower_write_sticky_ms),
        );

        let context = Self {
            conf,
            connector: Arc::new(connector),
            client_addr,
            os_cache,
            failed_workers: exclude_workers,
            block_pool,
            session_path_tracker,
            write_budget,
            write_limiter,
            master_handshake: FastRwLock::new(MasterHandshake::default()),
            live_workers: FastRwLock::new(HashMap::new()),
            worker_precheck: FastRwLock::new(WorkerPrecheck::default()),
            handshake_reported: AtomicBool::new(false),
            handshake_lock: tokio::sync::Mutex::new(()),
            handshake_started: AtomicBool::new(false),
            session_active: AtomicBool::new(false),
            session_mount_point: FastRwLock::new(None),
            rdma_env,
        };
        Ok(context)
    }

    pub fn clone_client_name(&self) -> String {
        self.client_addr.client_name.clone()
    }

    /// Record the local mount path this session serves.
    ///
    /// Only the FUSE entry point knows it, so it is the only caller: SDK, CLI and
    /// data-transfer sessions keep reporting `None`. The path is stored exactly as
    /// given, because a mount directory name may legitimately contain leading or
    /// trailing whitespace (`FuseConf::check_mnt` preserves it) and the master
    /// must see the path that is really mounted. `trim` only decides whether the
    /// value is blank, so an unset mount path never overwrites a recorded one.
    pub fn set_session_mount_point(&self, mount_point: impl Into<String>) {
        let mount_point = mount_point.into();
        if mount_point.trim().is_empty() {
            return;
        }
        *self.session_mount_point.write() = Some(mount_point);
    }

    /// Local mount path reported on `ClientHeartbeat`, or `None` when this
    /// session does not serve a mount.
    pub fn session_mount_point(&self) -> Option<String> {
        self.session_mount_point.read().clone()
    }

    /// Cache the master's advertised version / protocol / capabilities from
    /// the client-master handshake. A master without a compatibility contract
    /// is recorded as legacy and never rejected. The worker pre-check bounds
    /// are refreshed from the same contract.
    pub fn set_master_handshake(&self, handshake: MasterHandshake) {
        self.worker_precheck.write().refresh(&handshake);
        *self.master_handshake.write() = handshake;
    }

    /// Cached master handshake. Defaults to a legacy peer before the first
    /// successful handshake so no component is rejected by default.
    pub fn master_handshake(&self) -> MasterHandshake {
        self.master_handshake.read().clone()
    }

    pub(crate) fn session_path_tracker(&self) -> &SessionPathTracker {
        &self.session_path_tracker
    }

    /// Atomically claim the one-time right to attach this client's
    /// `component_info` to a `GetFilesystemInfo` request. Returns `true` only
    /// for the first caller per session, so handshake metadata is reported
    /// once and frequent statfs queries stay lean. On a failed RPC the caller
    /// should call [`Self::reset_handshake_report`] so a later retry can
    /// still report.
    pub(crate) fn claim_handshake_report(&self) -> bool {
        !self.handshake_reported.swap(true, Ordering::Relaxed)
    }

    /// Allow a later `GetFilesystemInfo` call to report the handshake again
    /// (used when the first reporting request failed before reaching the
    /// master).
    pub(crate) fn reset_handshake_report(&self) {
        self.handshake_reported.store(false, Ordering::Relaxed);
    }

    /// Whether a `GetFilesystemInfo` request has already gone out this session
    /// (component_info reported once). Lets the lazy handshake skip re-running
    /// when the typed/bytes GetFilesystemInfo path already populated the
    /// cache.
    pub(crate) fn handshake_reported(&self) -> bool {
        self.handshake_reported.load(Ordering::Relaxed)
    }

    /// Lock guarding the one-time lazy handshake execution.
    pub(crate) fn handshake_lock(&self) -> &tokio::sync::Mutex<()> {
        &self.handshake_lock
    }

    /// Whether the one-time lazy handshake has already been attempted.
    pub(crate) fn handshake_started(&self) -> bool {
        self.handshake_started.load(Ordering::Relaxed)
    }

    /// Mark the one-time lazy handshake as attempted (used by the explicit
    /// `handshake()` so the first ordinary RPC does not re-run it).
    pub(crate) fn mark_handshake_started(&self) {
        self.handshake_started.store(true, Ordering::Relaxed);
    }

    pub fn conf(&self) -> &ClusterConf {
        &self.conf
    }

    pub fn clone_runtime(&self) -> Arc<Runtime> {
        self.connector.clone_runtime()
    }

    pub fn rt(&self) -> &Runtime {
        self.connector.rt()
    }

    pub fn is_local_worker(&self, addr: &WorkerAddress) -> bool {
        addr.is_local(&self.client_addr.hostname)
    }

    /// Replace the cached live-worker view reported by the master. Called on
    /// every successful GetFilesystemInfo so the T10 worker pre-check has the
    /// freshest worker versions before opening data connections.
    pub fn set_live_workers(&self, workers: &[WorkerInfo]) {
        let mut map = self.live_workers.write();
        map.clear();
        for worker in workers {
            map.insert(worker.worker_id(), worker.clone());
        }
    }

    /// Run the diagnose-only worker pre-check for a worker the client is about
    /// to open a data connection to. Uses the last-known version the master
    /// reported; workers the master has not reported (or legacy workers
    /// without `component_info`) are allowed silently and enforcement is left
    /// to the worker side. Never rejects — T10 acceptance: default is log /
    /// pre-check only. The worker is evaluated under the read guard so no
    /// `WorkerInfo` clone is needed on the connection hot path.
    fn precheck_worker(&self, addr: &WorkerAddress) {
        let workers = self.live_workers.read();
        let Some(worker) = workers.get(&addr.worker_id) else {
            return;
        };
        self.worker_precheck.read().warn_if_incompatible(worker);
    }

    pub async fn block_client(&self, addr: &WorkerAddress) -> IOResult<BlockClient> {
        // T10: pre-check the worker's version/protocol before opening a data
        // connection (diagnose-only; logs mismatches, never refuses).
        self.precheck_worker(addr);
        let metrics = &Self::get_metrics().block_connections;
        let client = self
            .connector
            .create_client(&addr.inet_addr(), false)
            .await
            .inspect_err(|_| metrics.connect_error.inc())?;
        metrics.created.inc();
        Ok(BlockClient::new(client, addr.clone(), self))
    }

    pub async fn acquire_write(&self, addr: &WorkerAddress) -> IOResult<BlockClient> {
        self.block_pool.acquire_write(self, addr).await
    }

    pub async fn acquire_read(&self, addr: &WorkerAddress) -> IOResult<BlockClient> {
        self.block_pool.acquire_read(self, addr).await
    }

    pub fn read_chunk_size(&self) -> usize {
        self.conf.client.read_chunk_size
    }

    pub fn read_chunk_num(&self) -> usize {
        self.conf.client.read_chunk_num
    }

    pub fn read_parallel(&self) -> i64 {
        self.conf.client.read_parallel
    }

    pub fn read_since_size(&self) -> i64 {
        self.conf.client.read_slice_size
    }

    pub fn write_chunk_size(&self) -> usize {
        self.conf.client.write_chunk_size
    }

    pub fn write_chunk_num(&self) -> usize {
        self.conf.client.write_chunk_num
    }

    pub fn block_size(&self) -> i64 {
        self.conf.client.block_size
    }

    pub fn cluster_conf(&self) -> ClusterConf {
        self.conf.clone()
    }

    pub fn rpc_conf(&self) -> &ClientConf {
        self.connector.factory().conf()
    }

    pub fn clone_os_cache(&self) -> CacheManager {
        self.os_cache.clone()
    }

    pub fn write_budget(&self) -> &Arc<WriteBudget> {
        &self.write_budget
    }

    pub fn write_limiter(&self) -> &Arc<WriteLimiter> {
        &self.write_limiter
    }

    pub fn rdma_env(&self) -> Option<&Arc<RdmaClientEnv>> {
        self.rdma_env.as_ref()
    }

    #[doc(hidden)]
    pub fn with_rdma_env(mut self, env: Option<Arc<RdmaClientEnv>>) -> Self {
        self.rdma_env = env;
        self
    }

    pub fn get_metrics<'a>() -> &'a ClientMetrics {
        CLIENT_METRICS.get().expect("client get metrics error!")
    }

    pub async fn metrics_track<F, T>(operation: &'static str, future: F) -> FsResult<T>
    where
        F: Future<Output = FsResult<T>>,
    {
        let spent = TimeSpent::new();
        let result = future.await;
        Self::get_metrics()
            .metadata_operation_duration
            .with_label_values(&[operation])
            .observe(spent.used_us() as f64);
        result
    }

    // Exclude a worker
    pub fn add_failed_worker(&self, addr: &WorkerAddress) {
        self.failed_workers.insert(addr.worker_id, addr.clone())
    }

    pub fn is_failed_worker(&self, addr: &WorkerAddress) -> bool {
        self.failed_workers.contains_key(&addr.worker_id)
    }

    pub fn get_failed_workers(&self) -> Vec<u32> {
        let mut res = vec![];
        for item in self.failed_workers.iter() {
            res.push(item.1.worker_id);
        }

        res
    }

    pub fn client_addr_pb(&self) -> ClientAddressProto {
        ProtoUtils::client_address_to_pb(self.client_addr.clone())
    }

    pub fn exclude_workers(&self) -> Vec<u32> {
        self.failed_workers.iter().map(|x| x.1.worker_id).collect()
    }

    /// Heartbeat cadence this client agreed to, in milliseconds. `0` disables the
    /// client session lease entirely.
    pub fn heartbeat_interval_ms(&self) -> u64 {
        self.conf.client.heartbeat_interval_ms
    }

    /// Whether this client is configured to keep a master session alive.
    ///
    /// This is a config predicate only; use [`Self::session_active`] to learn
    /// whether a lease is actually confirmed.
    pub fn heartbeat_enabled(&self) -> bool {
        self.heartbeat_interval_ms() > 0
    }

    /// Whether the master acknowledged this client's most recent heartbeat.
    ///
    /// False before the first heartbeat completes, after any failed renewal, and
    /// against a master that does not support `ClientHeartbeat`.
    pub fn session_active(&self) -> bool {
        self.heartbeat_enabled() && self.session_active.load(Ordering::Acquire)
    }

    pub(crate) fn set_session_active(&self, active: bool) {
        self.session_active.store(active, Ordering::Release);
    }

    /// Whether a lock owned by `lock_client_id` can be reclaimed by session expiry.
    ///
    /// Only locks owned by this context's registered client id qualify, and only
    /// while the lease is confirmed. Every other lock (a synthetic owner such as
    /// `curvine-lancedb:<pid>`, or one taken before registration or after a
    /// failed renewal) keeps the legacy `lock_expire_time` path.
    pub fn is_session_owner(&self, lock_client_id: &str) -> bool {
        self.session_active() && lock_client_id == self.client_addr.client_name
    }

    /// Start the client session heartbeat task (T2 of #1867).
    ///
    /// The task holds only a `Weak` context and returns as soon as the last strong
    /// `Arc<FsContext>` is dropped, so a client that goes away stops renewing its
    /// lease and the master reclaims what it owned after
    /// `master.client_session_timeout`.
    ///
    /// Every client type inherits this by constructing `FsContext` through
    /// `CurvineFileSystem`, so FUSE, SDK, CLI and libsdk all report liveness
    /// without per-caller work. `client.heartbeat_interval_ms = 0` opts out.
    pub fn start_heartbeat_task(context: &Arc<FsContext>) {
        let interval_ms = context.heartbeat_interval_ms();
        if interval_ms == 0 {
            info!("client session heartbeat disabled (client.heartbeat_interval_ms = 0)");
            return;
        }

        let context = Arc::downgrade(context);
        let interval = Duration::from_millis(interval_ms);
        if let Some(strong_context) = context.upgrade() {
            strong_context.clone_runtime().spawn(async move {
                Self::run_heartbeat_task(context, interval).await;
            });
        }
    }

    async fn run_heartbeat_task(context: Weak<FsContext>, interval: Duration) {
        // The first tick fires immediately, but nothing orders it before the
        // caller's first lock: until the master acknowledges a heartbeat,
        // `session_active` stays false and locks keep the legacy TTL path.
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;

            let Some(context) = context.upgrade() else {
                return;
            };
            let result = Self::client_heartbeat(&context).await;
            context.set_session_active(result.is_ok());
            if let Err(e) = result {
                // A demoted master answers NotLeader while the client is already
                // discovering the new leader: expected during failover, so it must
                // not look like an error in the log.
                if matches!(e, FsError::NotLeaderMaster(_)) {
                    debug!("client session heartbeat: master is not active yet: {}", e);
                } else {
                    warn!("client session heartbeat: {}", e);
                }
            }
        }
    }

    /// Payload of one `ClientHeartbeat`, split out from the RPC so the reported
    /// mount path can be checked without a master (#2930).
    fn heartbeat_request(&self) -> ClientHeartbeatRequest {
        ClientHeartbeatRequest {
            client: self.client_addr_pb(),
            heartbeat_interval_ms: self.heartbeat_interval_ms(),
            pid: std::process::id().into(),
            mount_point: self.session_mount_point(),
            client_version: Some(curvine_sys::version::PKG_VERSION.to_string()),
        }
    }

    async fn client_heartbeat(context: &Arc<FsContext>) -> FsResult<()> {
        let req = context.heartbeat_request();
        let rep: ClientHeartbeatResponse = FsClient::new(context.clone())
            .rpc(RpcCode::ClientHeartbeat, req)
            .await?;

        if rep.new_session {
            info!(
                "registered client session {} with the master (lease {}ms, heartbeat {}ms)",
                context.client_addr.client_name,
                rep.session_timeout_ms,
                context.heartbeat_interval_ms()
            );
        }
        Ok(())
    }

    pub fn start_clean_task(context: &Arc<FsContext>, pool: Arc<BlockClientPool>) {
        let interval = Duration::from_millis(context.conf.client.clean_task_interval_ms);
        let context = Arc::downgrade(context);

        if let Some(strong_context) = context.upgrade() {
            strong_context.clone_runtime().spawn(async move {
                Self::run_clean_task(context, pool, interval).await;
            });
        }
    }

    async fn run_clean_task(
        context: Weak<FsContext>,
        pool: Arc<BlockClientPool>,
        interval: std::time::Duration,
    ) {
        let mut interval = tokio::time::interval(interval);
        loop {
            interval.tick().await;

            pool.clear_idle_conn();

            if context.strong_count() == 0 {
                return;
            }
        }
    }

    // Client metric reporting is disabled because the master kept per-client
    // gauge series, so its metric set grew with the client count (#2750). Kept
    // for a future bounded re-enablement.
    #[allow(dead_code)]
    async fn metrics_report(context: &Arc<FsContext>) -> FsResult<()> {
        let (metrics, watermarks) = ClientMetrics::encode()?;
        FsClient::new(context.clone())
            .metrics_report(metrics)
            .await?;
        // A failed report must not consume the counter deltas: commit the
        // watermarks only now that the master holds them.
        ClientMetrics::commit(watermarks);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(heartbeat_interval_ms: u64) -> FsContext {
        let mut conf = ClusterConf::default();
        conf.client.heartbeat_interval_ms = heartbeat_interval_ms;
        FsContext::new(conf).unwrap()
    }

    fn context_with_client_name(name: Option<&str>) -> FsContext {
        let conf = ClusterConf::default();
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        FsContext::with_rt_and_client_name(conf, rt, name.map(str::to_string)).unwrap()
    }

    #[test]
    fn adopted_client_name_replaces_the_generated_uuid() {
        // A FUSE hot-reload successor adopts its predecessor's client name:
        // the master keys locks and writer sessions by it, and the heartbeat
        // renews the session lease under it (#2693).
        let ctx = context_with_client_name(Some("reload-inherited-name"));
        assert_eq!(ctx.clone_client_name(), "reload-inherited-name");
    }

    #[test]
    fn blank_client_name_falls_back_to_a_generated_uuid() {
        for blank in [None, Some(""), Some("  \t ")] {
            let ctx = context_with_client_name(blank);
            assert!(
                !ctx.clone_client_name().trim().is_empty(),
                "blank client name {:?} must fall back to a generated uuid",
                blank
            );
        }
    }

    #[test]
    fn heartbeat_reports_no_mount_point_until_a_mount_sets_one() {
        // SDK/CLI/data-transfer sessions never call the setter, so their
        // heartbeat keeps the pre-#2930 payload of no mount point.
        let ctx = context(12_000);
        assert_eq!(ctx.session_mount_point(), None);
        assert_eq!(ctx.heartbeat_request().mount_point, None);
    }

    #[test]
    fn heartbeat_carries_the_mount_point_a_mount_recorded() {
        // The FUSE mount records the local path it serves; every following
        // heartbeat must carry it so /api/sessions can name the mount (#2930).
        let ctx = context(12_000);
        ctx.set_session_mount_point("/mnt/curvine");

        assert_eq!(ctx.session_mount_point().as_deref(), Some("/mnt/curvine"));
        assert_eq!(
            ctx.heartbeat_request().mount_point.as_deref(),
            Some("/mnt/curvine")
        );
    }

    #[test]
    fn mount_point_whitespace_is_reported_unchanged() {
        // A mount directory may legitimately contain leading or trailing
        // whitespace: the heartbeat must report the path that is really mounted,
        // not a trimmed lookalike that may be missing or a different mount.
        let ctx = context(12_000);
        ctx.set_session_mount_point("  /mnt/curvine  ");

        assert_eq!(
            ctx.session_mount_point().as_deref(),
            Some("  /mnt/curvine  ")
        );
        assert_eq!(
            ctx.heartbeat_request().mount_point.as_deref(),
            Some("  /mnt/curvine  ")
        );
    }

    #[test]
    fn blank_mount_point_never_clears_a_recorded_one() {
        let ctx = context(12_000);
        ctx.set_session_mount_point("/mnt/curvine ");
        ctx.set_session_mount_point("   ");

        assert_eq!(ctx.session_mount_point().as_deref(), Some("/mnt/curvine "));
    }

    #[test]
    fn lock_taken_before_the_first_heartbeat_is_not_session_owned() {
        // No polling for registration: right after construction no lease is
        // confirmed, so even this context's own locks stay on the legacy path.
        let ctx = context(12_000);
        let own = ctx.clone_client_name();
        assert!(!ctx.session_active());
        assert!(!ctx.is_session_owner(&own));
    }

    #[test]
    fn confirmed_lease_stamps_only_the_registered_client_id() {
        let ctx = context(12_000);
        let own = ctx.clone_client_name();
        ctx.set_session_active(true);

        assert!(ctx.is_session_owner(&own));
        // A synthetic owner (e.g. `curvine-lancedb:<pid>`) never registered a
        // session, so it must keep `lock_expire_time` reclamation.
        assert!(!ctx.is_session_owner("curvine-lancedb:42"));
    }

    #[test]
    fn failed_or_unsupported_renewal_reverts_to_the_legacy_path() {
        // The heartbeat task clears the flag on any error, including an old
        // master that does not know `ClientHeartbeat`.
        let ctx = context(12_000);
        let own = ctx.clone_client_name();
        ctx.set_session_active(true);
        ctx.set_session_active(false);
        assert!(!ctx.is_session_owner(&own));
    }

    #[test]
    fn disabled_heartbeat_never_claims_session_ownership() {
        let ctx = context(0);
        let own = ctx.clone_client_name();
        ctx.set_session_active(true);
        assert!(!ctx.is_session_owner(&own));
    }

    #[test]
    fn client_context_wires_rdma_env_and_rejects_unavailable_fail_fallback() {
        let mut conf = ClusterConf::default();
        conf.client.rdma.enabled = true;
        conf.client.rdma.backend = "libfabric".to_string();
        conf.client.rdma.fallback = "tcp".to_string();
        let tcp_ctx = FsContext::new(conf.clone()).unwrap();
        assert!(tcp_ctx.rdma_env().is_none());

        conf.client.rdma.fallback = "fail".to_string();
        let err = match FsContext::new(conf.clone()) {
            Ok(_) => {
                panic!("expected FsContext::new to reject unavailable backend with fallback=fail")
            }
            Err(err) => err,
        };
        assert!(matches!(err.kind(), curvine_error::ErrorKind::Unsupported));
        assert!(err.to_string().contains("client.rdma"));

        conf.client.rdma.backend = "tcp-rma".to_string();
        conf.client.rdma.chunk_size = "64KB".to_string();
        conf.client.rdma.mr_pool = "2MB".to_string();
        conf.client.rdma.hugepage = false;
        let rdma_ctx = FsContext::new(conf).unwrap();
        assert!(rdma_ctx.rdma_env().is_some());

        // Structural validation errors (invalid backend, unaligned chunk_size,
        // max_inflight = 0) are rejected on direct FsContext construction even
        // when fallback = "tcp", with a non-Unsupported config error.
        let mut invalid_conf = ClusterConf::default();
        invalid_conf.client.rdma.enabled = true;
        invalid_conf.client.rdma.fallback = "tcp".to_string();
        invalid_conf.client.rdma.max_inflight = 0;
        let err = match FsContext::new(invalid_conf) {
            Ok(_) => panic!("expected FsContext::new to reject invalid rdma conf"),
            Err(err) => err,
        };
        assert!(!matches!(err.kind(), curvine_error::ErrorKind::Unsupported));
        assert!(err.to_string().contains("max_inflight"));
    }
}
