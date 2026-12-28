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

use crate::block::{BlockClient, BlockClientPool, WriteLimiter};
use crate::file::WriteBudget;
use crate::file::{
    classify_worker_error, BreakerConf, FailureClass, FailureTransition, SuccessTransition,
    WorkerBreaker,
};
use crate::file::{FsClient, MasterContract, MasterHandshake, SessionPathTracker, WorkerPrecheck};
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
use log::{debug, info, warn};
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

static CLIENT_METRICS: OnceCell<ClientMetrics> = OnceCell::new();

// Bound sticky-path state per client session. SessionPathTracker caps retained
// keys at 4 KiB each and conservatively pins all reads to the leader on overflow.
const SESSION_PATH_TRACKER_CAPACITY: usize = 1_024;

// Upper bound on release ids kept for writers that died before they could
// settle them. One entry per file, cleared as soon as a request that carried
// the id was answered, so the overflow only guards against a pathological
// sequence of cancelled resizes.
pub(crate) const ORPHAN_RELEASE_CAPACITY: usize = 4_096;

// The core feature of the file system is thread-safe, which can be shared between multiple threads through Arc.
// 1. The cluster configuration file is saved.
// 2. Create client.
// 3. Perceive master switching.
pub struct FsContext {
    pub(crate) conf: ClusterConf,
    pub(crate) connector: Arc<ClusterConnector>,
    pub(crate) client_addr: ClientAddress,
    pub(crate) os_cache: CacheManager,
    // Per-worker circuit breaker deciding which workers are excluded from
    // block allocation (#2967). Replaces the single-strike TTL blacklist.
    pub(crate) worker_breaker: WorkerBreaker,
    pub(crate) block_pool: Arc<BlockClientPool>,
    session_path_tracker: SessionPathTracker,
    /// Queued-byte budget shared by every buffered writer of this client.
    pub(crate) write_budget: Arc<WriteBudget>,
    /// Write bandwidth budget shared by every block writer of this client.
    pub(crate) write_limiter: Arc<WriteLimiter>,
    // Client-master handshake result: the master's advertised version /
    // protocol / capabilities together with the peer that reported them (or a
    // legacy marker when the master does not advertise a compatibility
    // contract). Populated by `GetFilesystemInfo` and shared by every FsClient
    // clone. The pair is one value so a contract is never read together with
    // another peer's identity. Stored inline: FsContext itself is only ever
    // shared behind an `Arc`, so the interior-mutable FastRwLock needs no extra
    // heap allocation.
    master_contract: FastRwLock<MasterContract>,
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
    // Local mount path this session serves, carried on every `ClientHeartbeat`
    // so the master can attribute a session to a mount and `/api/sessions` can
    // name the mount behind a zombie row (#2930). Only the FUSE mount knows it;
    // SDK/CLI/data-transfer sessions never set it and keep reporting `None`.
    // Interior mutability because the context is shared behind an `Arc` and the
    // mount path is recorded after construction.
    session_mount_point: FastRwLock<Option<String>>,
    // Release ids taken out of a writer that a cancelled or abandoned buffer
    // task never settled, keyed by file inode and kept in recording order. The
    // id must outlive its writer: dropping it would leave the untouched block
    // for the next sparse resize to extend into a hole. A later writer of the
    // same file re-arms the oldest id, so any master request it carries
    // releases the block.
    orphan_releases: FastRwLock<HashMap<i64, Vec<i64>>>,
    // Files whose untouched block a master may have extended in place because
    // it ignored a release: inode -> the block. Kept until the block is
    // observed gone or empty again, so a later open cannot silently accept the
    // hole this one would have left.
    release_repairs: FastRwLock<HashMap<i64, i64>>,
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

        let worker_breaker = WorkerBreaker::new(BreakerConf::new(
            conf.client.failed_worker_transient_threshold,
            conf.client.failed_worker_failure_window_ms,
            conf.client.failed_worker_ttl_ms,
        ));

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
            worker_breaker,
            block_pool,
            session_path_tracker,
            write_budget,
            write_limiter,
            master_contract: FastRwLock::new(MasterContract::default()),
            live_workers: FastRwLock::new(HashMap::new()),
            worker_precheck: FastRwLock::new(WorkerPrecheck::default()),
            handshake_reported: AtomicBool::new(false),
            handshake_lock: tokio::sync::Mutex::new(()),
            handshake_started: AtomicBool::new(false),
            session_active: AtomicBool::new(false),
            session_mount_point: FastRwLock::new(None),
            orphan_releases: FastRwLock::new(HashMap::new()),
            release_repairs: FastRwLock::new(HashMap::new()),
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
    /// the client-master handshake, together with the peer that reported them.
    /// A master without a compatibility contract is recorded as legacy and
    /// never rejected. The worker pre-check bounds are refreshed from the same
    /// contract.
    pub fn set_master_contract(&self, contract: MasterContract) {
        self.worker_precheck.write().refresh(contract.handshake());
        *self.master_contract.write() = contract;
    }

    /// Cached handshake and the peer that reported it, read as one snapshot.
    ///
    /// A capability is only trustworthy for the peer that advertised it: a
    /// different peer may run an older master that ignores the request fields
    /// the capability covers, so callers compare [`MasterContract::responder`]
    /// with the peer they are about to talk to.
    pub fn master_contract(&self) -> MasterContract {
        self.master_contract.read().clone()
    }

    /// Peer the session currently treats as the leader, when known.
    ///
    /// Only meaningful together with [`Self::master_contract`]: the contract
    /// describes the peer [`MasterContract::responder`] names, which is this one
    /// only when leadership has not moved since the handshake.
    pub fn leader_id(&self) -> Option<u64> {
        self.connector.leader_id()
    }

    /// Cached master handshake. Defaults to a legacy peer before the first
    /// successful handshake so no component is rejected by default.
    pub fn master_handshake(&self) -> MasterHandshake {
        self.master_contract.read().handshake().clone()
    }

    /// Remember the release id a request is about to carry.
    ///
    /// Recorded before the request leaves, so a writer that is dropped (a data
    /// timeout aborts the buffer task) leaves the id behind instead of taking
    /// it. Keyed by the file's inode: the obligation belongs to the file, so it
    /// survives a rename of the file or of any parent directory, an `EXCHANGE`,
    /// a hard link or bind-view alias opened instead, and a move to the trash —
    /// all of which change the path a record would have been keyed by.
    ///
    /// A file keeps every id it still owes, in recording order. One file can
    /// hold more than one untouched pre-allocation, e.g. an overwrite that
    /// truncated it while an older handle still had a block to give back, and
    /// each of those has to be released: keeping only the newest would lose the
    /// other one, and letting either settle the slot would drop an id that
    /// still protects a block.
    ///
    /// Returns `false` when the session already tracks
    /// [`ORPHAN_RELEASE_CAPACITY`] releases and this one is new. The caller
    /// still carries the id — dropping the request would lose it with the
    /// writer — but the release can no longer survive a cancelled request.
    pub fn record_orphan_release(&self, inode: i64, block_id: i64) -> bool {
        let mut releases = self.orphan_releases.write();
        if let Some(pending) = releases.get_mut(&inode) {
            if !pending.contains(&block_id) {
                pending.push(block_id);
            }
            return true;
        }

        let tracked: usize = releases.values().map(Vec::len).sum();
        if tracked >= ORPHAN_RELEASE_CAPACITY {
            // Nothing is dropped to make room: an id may still be the only copy
            // of a release for a file that is alive, and a file nobody reopens
            // is indistinguishable from one whose record is still needed.
            return false;
        }

        releases.insert(inode, vec![block_id]);
        true
    }

    /// Whether this session still owes a release to some file.
    ///
    /// The lookup at open time needs the file's inode, which costs a metadata
    /// read; this cheap check keeps that read off the path of every open in a
    /// session that owes nothing, i.e. the normal case.
    pub(crate) fn has_orphan_releases(&self) -> bool {
        !self.orphan_releases.read().is_empty()
    }

    /// One release `inode` still owes, without claiming it.
    ///
    /// An open that spends the release clears the record only after the master
    /// answered, so a settlement that was cancelled is retried by the next one
    /// and a concurrent settlement that already applied it is a no-op.
    pub fn orphan_release_for(&self, inode: i64) -> Option<i64> {
        self.orphan_releases
            .read()
            .get(&inode)
            .and_then(|pending| pending.first().copied())
    }

    /// The release `inode` owes for the block a resize is most likely to
    /// extend, without claiming it.
    ///
    /// A file can owe several releases at once, and only one of them can ride on
    /// a request. The one that matters is the block the extension would reuse in
    /// place: `hint` is the tail the caller sees, and the newest allocation is
    /// the next best guess, because an overwrite keeps the inode and allocates a
    /// replacement block. Releasing an id for a block that is already gone is
    /// harmless — the master answers that there is nothing to release — whereas
    /// extending a block whose release was not carried leaves a hole.
    pub(crate) fn orphan_release_preferring(&self, inode: i64, hint: Option<i64>) -> Option<i64> {
        let releases = self.orphan_releases.read();
        let pending = releases.get(&inode)?;
        if let Some(hint) = hint.filter(|id| pending.contains(id)) {
            return Some(hint);
        }
        pending.iter().copied().max()
    }

    /// Whether the session could still track the release of one more block.
    ///
    /// Checked before the master pre-allocates a block: an id that cannot be
    /// tracked is lost with a cancelled writer, and the untouched block would be
    /// extended into a hole by the next sparse resize. Without a pre-allocated
    /// block there is nothing to lose, so the write simply skips that
    /// optimisation while the registry is full.
    pub(crate) fn has_release_capacity(&self) -> bool {
        let releases = self.orphan_releases.read();
        releases.values().map(Vec::len).sum::<usize>() < ORPHAN_RELEASE_CAPACITY
    }

    /// Every release `inode` still owes, in recording order.
    pub(crate) fn orphan_releases_for(&self, inode: i64) -> Vec<i64> {
        self.orphan_releases
            .read()
            .get(&inode)
            .cloned()
            .unwrap_or_default()
    }

    /// Forget the record once a request carrying the id was answered.
    ///
    /// Only that id is dropped: an answer may be stale, and a file can owe
    /// another release it recorded afterwards.
    pub(crate) fn clear_orphan_release(&self, inode: i64, block_id: i64) {
        let mut releases = self.orphan_releases.write();
        if let Some(pending) = releases.get_mut(&inode) {
            pending.retain(|id| *id != block_id);
            if pending.is_empty() {
                releases.remove(&inode);
            }
        }
    }

    /// Forget the record of a file that no longer exists.
    pub(crate) fn forget_orphan_release(&self, inode: i64) {
        self.orphan_releases.write().remove(&inode);
    }

    /// Remember that `inode` may hold a block a master extended in place.
    ///
    /// A release answered without the echo came from a master that ignores the
    /// field: it extended the untouched block instead of dropping it, so the
    /// file now reads zeros where no worker wrote. The release itself stays
    /// pending, and the file keeps this marker until a later open observes that
    /// the block is gone or empty again — settling the release and moving on
    /// would hide the hole from everyone else.
    pub(crate) fn mark_release_repair(&self, inode: i64, block_id: i64) {
        self.release_repairs
            .write()
            .entry(inode)
            .or_insert(block_id);
    }

    /// Whether this session must verify a file before writing to it again.
    pub(crate) fn has_release_repairs(&self) -> bool {
        !self.release_repairs.read().is_empty()
    }

    /// The block `inode` may have extended in place, if any.
    pub(crate) fn release_repair_for(&self, inode: i64) -> Option<i64> {
        self.release_repairs.read().get(&inode).copied()
    }

    /// Forget the marker once the block was observed gone or empty.
    pub(crate) fn clear_release_repair(&self, inode: i64, block_id: i64) {
        let mut repairs = self.release_repairs.write();
        if repairs.get(&inode).is_some_and(|id| *id == block_id) {
            repairs.remove(&inode);
        }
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

    /// Number of completed metadata operations recorded for `operation`
    /// (`"Flush"`, `"Complete"`, `"AddBlock"`, ...).
    ///
    /// The counter is cumulative for the process, so callers compare the delta
    /// across one operation to assert how many master requests it took.
    pub fn metadata_operation_count(operation: &str) -> u64 {
        Self::get_metrics()
            .metadata_operation_duration
            .with_label_values(&[operation])
            .get_sample_count()
    }

    /// Exclude a worker now: trips its circuit breaker as a hard failure,
    /// whatever its current count. Use [`Self::record_worker_failure`] when the
    /// error is at hand so it can be classified.
    pub fn add_failed_worker(&self, addr: &WorkerAddress) {
        let transition =
            self.worker_breaker
                .record_failure(addr, FailureClass::Hard, Instant::now());
        self.on_breaker_failure(addr, FailureClass::Hard, transition, None);
    }

    /// Record a replica error against `addr`. Hard errors exclude the worker
    /// at once, transient errors only after `failed_worker_transient_threshold`
    /// in a row, and request-level errors never do.
    pub fn record_worker_failure(&self, addr: &WorkerAddress, err: &FsError) -> FailureTransition {
        let class = classify_worker_error(err);
        let transition = self
            .worker_breaker
            .record_failure(addr, class, Instant::now());
        self.on_breaker_failure(addr, class, transition, Some(err));
        transition
    }

    /// Record that a block operation against `addr` completed. Clears a
    /// transient count and closes a half-open breaker.
    pub fn record_worker_success(&self, addr: &WorkerAddress) -> SuccessTransition {
        let transition = self
            .worker_breaker
            .record_success(addr.worker_id, Instant::now());
        if transition == SuccessTransition::Closed {
            Self::get_metrics().worker_breaker.close.inc();
            info!("worker {} recovered, circuit breaker closed", addr);
        }
        transition
    }

    fn on_breaker_failure(
        &self,
        addr: &WorkerAddress,
        class: FailureClass,
        transition: FailureTransition,
        err: Option<&FsError>,
    ) {
        let metrics = &Self::get_metrics().worker_breaker;
        let err = err.map_or_else(String::new, |e| format!(": {}", e));
        let ttl_ms = self.worker_breaker.conf().open_ttl.as_millis();
        match transition {
            FailureTransition::Ignored => {
                metrics.ignored.inc();
                debug!(
                    "worker {} request error does not count against it{}",
                    addr, err
                );
            }
            FailureTransition::Counted { consecutive } => {
                debug!(
                    "worker {} {:?} error {}/{}{}",
                    addr,
                    class,
                    consecutive,
                    self.worker_breaker.conf().threshold,
                    err
                );
            }
            FailureTransition::TrippedHard => {
                metrics.trip_hard.inc();
                warn!(
                    "excluding worker {} for {}ms after a hard error{}",
                    addr, ttl_ms, err
                );
            }
            FailureTransition::TrippedThreshold => {
                metrics.trip_threshold.inc();
                warn!(
                    "excluding worker {} for {}ms after {} consecutive errors{}",
                    addr,
                    ttl_ms,
                    self.worker_breaker.conf().threshold,
                    err
                );
            }
            FailureTransition::Reopened => {
                metrics.reopen.inc();
                warn!(
                    "worker {} failed its half-open probe, excluding it again for {}ms{}",
                    addr, ttl_ms, err
                );
            }
            FailureTransition::AlreadyOpen => {}
        }
    }

    pub fn is_failed_worker(&self, addr: &WorkerAddress) -> bool {
        self.worker_breaker.is_open(addr.worker_id, Instant::now())
    }

    pub fn get_failed_workers(&self) -> Vec<u32> {
        self.exclude_workers()
    }

    pub fn client_addr_pb(&self) -> ClientAddressProto {
        ProtoUtils::client_address_to_pb(self.client_addr.clone())
    }

    /// Workers whose circuit breaker is open, excluded from block allocation.
    pub fn exclude_workers(&self) -> Vec<u32> {
        self.worker_breaker.open_workers(Instant::now())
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
    fn an_unsettled_release_is_never_evicted_for_another_file() {
        let ctx = context(1_000);
        for inode in 0..ORPHAN_RELEASE_CAPACITY as i64 {
            assert!(ctx.record_orphan_release(inode, 100 + inode));
        }

        // A file the session already tracks can add what it owes, and that does
        // not touch another file's obligation.
        assert!(ctx.record_orphan_release(0, 9_999));
        assert_eq!(ctx.orphan_releases_for(0), vec![100, 9_999]);
        assert_eq!(ctx.orphan_releases_for(1), vec![101]);

        // A new file is refused, and nothing is swept to make room for it: an
        // id may still be the only copy of a release for a live file, and a file
        // nobody reopened cannot be told apart from one whose record is still
        // needed.
        assert!(!ctx.record_orphan_release(-5, 1));
        assert_eq!(ctx.orphan_release_for(-5), None);
        for inode in 0..ORPHAN_RELEASE_CAPACITY as i64 {
            assert!(
                ctx.orphan_release_for(inode).is_some(),
                "inode {inode} kept its unsettled release"
            );
        }
    }

    #[test]
    fn an_answer_clears_only_the_release_it_settled() {
        let ctx = context(1_000);
        assert!(ctx.record_orphan_release(7, 42));

        // A stale answer for another block leaves the record alone: a newer
        // request for the same file must not lose it.
        ctx.clear_orphan_release(7, 43);
        assert_eq!(ctx.orphan_release_for(7), Some(42));
        ctx.clear_orphan_release(7, 42);
        assert_eq!(ctx.orphan_release_for(7), None);

        // A vanished file drops its obligation outright.
        assert!(ctx.record_orphan_release(7, 42));
        ctx.forget_orphan_release(7);
        assert_eq!(ctx.orphan_release_for(7), None);
    }

    #[test]
    fn a_file_keeps_every_release_it_still_owes() {
        let ctx = context(1_000);

        // An overwrite keeps the inode, so an older handle's untouched block and
        // the replacement allocation are both owed by the same file. Keeping
        // only the newest would lose the first one, and its block would be left
        // for the next sparse resize to extend into a hole.
        assert!(ctx.record_orphan_release(7, 42));
        assert!(ctx.record_orphan_release(7, 43));
        assert_eq!(ctx.orphan_releases_for(7), vec![42, 43]);
        assert_eq!(
            ctx.orphan_release_for(7),
            Some(42),
            "a writer adopting one id takes the oldest"
        );

        // Answering the older request clears only its own id.
        ctx.clear_orphan_release(7, 42);
        assert_eq!(ctx.orphan_releases_for(7), vec![43]);

        // The same id recorded twice is one obligation.
        assert!(ctx.record_orphan_release(7, 43));
        assert_eq!(ctx.orphan_releases_for(7), vec![43]);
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

    fn breaker_context(ttl_ms: u64) -> FsContext {
        let mut conf = ClusterConf::default();
        conf.client.failed_worker_ttl_ms = ttl_ms;
        FsContext::new(conf).unwrap()
    }

    fn worker(id: u32) -> WorkerAddress {
        WorkerAddress {
            worker_id: id,
            hostname: format!("worker-{id}"),
            ip_addr: "127.0.0.1".into(),
            rpc_port: 1,
            web_port: 1,
        }
    }

    #[test]
    fn add_failed_worker_still_excludes_immediately() {
        // Callers without an error at hand rely on this staying single-strike.
        let ctx = breaker_context(60_000);
        let (w1, w2) = (worker(1), worker(2));
        ctx.add_failed_worker(&w1);
        assert!(ctx.is_failed_worker(&w1));
        assert!(!ctx.is_failed_worker(&w2));
        assert_eq!(ctx.exclude_workers(), vec![1]);
        assert_eq!(ctx.get_failed_workers(), vec![1]);
    }

    #[test]
    fn classified_failures_follow_the_default_threshold() {
        let ctx = breaker_context(60_000);
        let w = worker(3);
        let transient = FsError::common("timeout-ish");
        for _ in 0..2 {
            ctx.record_worker_failure(&w, &transient);
            assert!(ctx.exclude_workers().is_empty());
        }
        assert_eq!(
            ctx.record_worker_failure(&w, &transient),
            FailureTransition::TrippedThreshold
        );
        assert_eq!(ctx.exclude_workers(), vec![3]);
    }

    #[test]
    fn excluded_worker_becomes_allocatable_after_the_ttl_and_closes_on_success() {
        let ctx = breaker_context(20);
        let w = worker(4);
        ctx.add_failed_worker(&w);
        assert!(ctx.is_failed_worker(&w));
        std::thread::sleep(Duration::from_millis(40));
        // Half-open: allocatable again so a block can probe it.
        assert!(!ctx.is_failed_worker(&w));
        assert!(ctx.exclude_workers().is_empty());
        assert_eq!(ctx.record_worker_success(&w), SuccessTransition::Closed);
    }

    #[test]
    fn disabled_heartbeat_never_claims_session_ownership() {
        let ctx = context(0);
        let own = ctx.clone_client_name();
        ctx.set_session_active(true);
        assert!(!ctx.is_session_owner(&own));
    }
}
