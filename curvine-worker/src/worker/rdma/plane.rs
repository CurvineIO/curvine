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

//! Worker RDMA control/data plane: `RdmaWorkerPlane`, connection endpoint state,
//! and strict sequence ordering gate for pipelined writes.

use super::ProgressRing;
use curvine_config::{RdmaBackendKind, RdmaFallbackPolicy, RdmaPollMode, RdmaWorkerConf};
use curvine_core_error::{err_box, CommonResult};
use curvine_error::{FsError, FsResult};
use curvine_metrics::RdmaMetrics;
use curvine_proto::{
    QueryWriteProgressRequest, QueryWriteProgressResponse, RdmaBootstrapRequest,
    RdmaBootstrapResponse, RdmaRailEndpointProto, RdmaRemoteTokenProto,
};
use curvine_rdma::{
    BackendKind, EndpointSide, MrPool, MrPoolConfig, PollMode, RailInfo, RailSelectionQuery,
    RdmaBackend, RdmaEndpoint, RdmaError, TcpRmaBackend, TcpRmaFaultHook, TopologyConfig,
    TopologyMatrix, REMOTE_TOKEN_ADDR_ALIGN,
};
use curvine_rdma_verbs::{VerbsBackend, VerbsConfig};
use log::{info, warn};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

static NEXT_BOOT_EPOCH_SALT: AtomicU64 = AtomicU64::new(1);

fn allocate_boot_epoch() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let salt = NEXT_BOOT_EPOCH_SALT.fetch_add(1, Ordering::Relaxed);
    (nanos ^ salt.rotate_left(17)).max(1)
}

fn map_poll_mode(mode: RdmaPollMode) -> PollMode {
    match mode {
        RdmaPollMode::Adaptive => PollMode::Adaptive,
        RdmaPollMode::Event => PollMode::Event,
        RdmaPollMode::Busy => PollMode::Busy,
    }
}

fn pick_preferred_ip(addrs: impl Iterator<Item = IpAddr>) -> Option<IpAddr> {
    let mut first_non_unspec: Option<IpAddr> = None;
    let mut first_non_loopback_v6: Option<IpAddr> = None;
    for ip in addrs {
        if ip.is_unspecified() {
            continue;
        }
        if first_non_unspec.is_none() {
            first_non_unspec = Some(ip);
        }
        if !ip.is_loopback() {
            if ip.is_ipv4() {
                return Some(ip);
            }
            if first_non_loopback_v6.is_none() {
                first_non_loopback_v6 = Some(ip);
            }
        }
    }
    first_non_loopback_v6.or(first_non_unspec)
}

fn parse_preferred_ip(hostname: &str) -> Option<IpAddr> {
    let trimmed = hostname.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return (!ip.is_unspecified()).then_some(ip);
    }
    if let Ok(iter) = (trimmed, 0u16).to_socket_addrs() {
        return pick_preferred_ip(iter.map(|s| s.ip()));
    }
    None
}

fn resolve_tcp_rma_bind_and_advertise(hostname: &str) -> (IpAddr, IpAddr) {
    let advertise = parse_preferred_ip(hostname)
        .or_else(|| curvine_net::net::NetUtils::get_hostname().and_then(|h| parse_preferred_ip(&h)))
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let bind = match advertise {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    (bind, advertise)
}

fn rail_link_layer_code(rail: &RailInfo) -> u32 {
    if rail.roce_v2 {
        2
    } else if rail.device_name.starts_with("efa") {
        3
    } else {
        1
    }
}

fn decode_subnet_ip(raw: Option<&[u8]>) -> Option<IpAddr> {
    let bytes = raw?;
    if bytes.len() != 16 {
        return None;
    }
    let arr: [u8; 16] = bytes.try_into().ok()?;
    let v6 = Ipv6Addr::from(arr);
    if v6.is_unspecified() {
        return None;
    }
    match v6.to_ipv4_mapped() {
        Some(v4) => Some(IpAddr::V4(v4)),
        None => Some(IpAddr::V6(v6)),
    }
}

/// Active RDMA endpoints established on one worker TCP connection by `RdmaBootstrap`.
pub struct RdmaConnState {
    pub client_boot_epoch: u64,
    pub max_chunk_size: usize,
    by_peer_rail: HashMap<u32, Arc<dyn RdmaEndpoint>>,
    all_endpoints: Vec<Arc<dyn RdmaEndpoint>>,
}

impl RdmaConnState {
    fn new(
        client_boot_epoch: u64,
        max_chunk_size: usize,
        pairs: Vec<(u32, u32, Arc<dyn RdmaEndpoint>)>,
    ) -> Self {
        let mut by_peer_rail = HashMap::with_capacity(pairs.len());
        let mut all_endpoints = Vec::with_capacity(pairs.len());
        for (peer_rail, _worker_rail, ep) in pairs {
            by_peer_rail.insert(peer_rail, Arc::clone(&ep));
            all_endpoints.push(ep);
        }
        Self {
            client_boot_epoch,
            max_chunk_size,
            by_peer_rail,
            all_endpoints,
        }
    }

    pub fn endpoints(&self) -> impl Iterator<Item = &Arc<dyn RdmaEndpoint>> {
        self.all_endpoints.iter()
    }

    /// Resolves `(endpoint, remote_rkey)` for a validated `RdmaRemoteTokenProto`.
    pub fn resolve_token(
        &self,
        token: &RdmaRemoteTokenProto,
    ) -> FsResult<(Arc<dyn RdmaEndpoint>, u64)> {
        if token.len == 0 || (token.len as usize) > self.max_chunk_size {
            return Err(FsError::invalid_argument(format!(
                "rdma token len {} outside 1..={}",
                token.len, self.max_chunk_size
            )));
        }
        if (token.addr & (REMOTE_TOKEN_ADDR_ALIGN - 1)) != 0 {
            return Err(FsError::invalid_argument(format!(
                "rdma token addr 0x{:x} is not 4096B aligned",
                token.addr
            )));
        }
        if token.addr.checked_add(u64::from(token.len)).is_none() {
            return Err(FsError::invalid_argument(
                "rdma token [addr..addr+len) overflows u64",
            ));
        }

        if let Some(pref) = token.preferred_rail {
            if let Some(ep) = self.by_peer_rail.get(&pref) {
                if let Some(rk) = token.rail_rkeys.iter().find(|r| r.rail_index == pref) {
                    return Ok((Arc::clone(ep), rk.rkey));
                }
            }
        }
        for rk in &token.rail_rkeys {
            if let Some(ep) = self.by_peer_rail.get(&rk.rail_index) {
                return Ok((Arc::clone(ep), rk.rkey));
            }
        }
        Err(FsError::common(
            "no negotiated peer RDMA rail matches remote token rail_rkeys",
        ))
    }

    pub fn close_all(&self) {
        for ep in &self.all_endpoints {
            ep.trigger_drain_and_close();
        }
    }
}

impl Drop for RdmaConnState {
    fn drop(&mut self) {
        self.close_all();
    }
}

#[derive(Debug)]
struct SeqGateState {
    next_seq: u32,
    active_turn: Option<u32>,
    aborted: Option<String>,
}

/// Strict monotonic sequence gate serialization for concurrent pipelined RDMA writes.
pub struct RdmaWriteSeqGate {
    state: Mutex<SeqGateState>,
    notify: Notify,
}

impl Default for RdmaWriteSeqGate {
    fn default() -> Self {
        Self::new(0)
    }
}

impl RdmaWriteSeqGate {
    pub fn new(initial_seq: u32) -> Self {
        Self {
            state: Mutex::new(SeqGateState {
                next_seq: initial_seq,
                active_turn: None,
                aborted: None,
            }),
            notify: Notify::new(),
        }
    }

    pub fn abort(&self, reason: impl Into<String>) {
        let mut st = self.state.lock();
        if st.aborted.is_none() {
            st.aborted = Some(reason.into());
        }
        st.active_turn = None;
        drop(st);
        self.notify.notify_waiters();
    }

    pub fn is_aborted(&self) -> bool {
        self.state.lock().aborted.is_some()
    }

    /// Waits asynchronously (without holding locks across `.await`) until `seq_id` is next.
    pub async fn acquire_turn(self: &Arc<Self>, seq_id: u32) -> FsResult<SeqTurnGuard> {
        loop {
            let notified = self.notify.notified();
            {
                let mut st = self.state.lock();
                if let Some(reason) = &st.aborted {
                    return Err(FsError::common(reason.clone()));
                }
                if seq_id < st.next_seq || st.active_turn == Some(seq_id) {
                    return Err(FsError::invalid_argument(format!(
                        "duplicate or out-of-window rdma seq_id {} (expected {})",
                        seq_id, st.next_seq
                    )));
                }
                if seq_id == st.next_seq && st.active_turn.is_none() {
                    st.active_turn = Some(seq_id);
                    return Ok(SeqTurnGuard {
                        gate: Arc::clone(self),
                        seq_id,
                        completed: false,
                    });
                }
            }
            notified.await;
        }
    }

    fn complete_turn(&self, seq_id: u32) {
        {
            let mut st = self.state.lock();
            if st.active_turn == Some(seq_id) {
                st.active_turn = None;
                st.next_seq = st.next_seq.saturating_add(1);
            }
        }
        self.notify.notify_waiters();
    }
}

/// Drop-safe turn guard ensuring a failed/cancelled writer aborts the sequence gate
/// rather than stranding subsequent pipelined sequence numbers.
pub struct SeqTurnGuard {
    gate: Arc<RdmaWriteSeqGate>,
    seq_id: u32,
    completed: bool,
}

impl SeqTurnGuard {
    pub fn complete(mut self) {
        self.completed = true;
        self.gate.complete_turn(self.seq_id);
    }
}

impl Drop for SeqTurnGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.gate.abort("rdma write turn dropped before completion");
        }
    }
}

/// Shared worker-level RDMA runtime owning backend, MR slab pool, topology, and progress ring.
pub struct RdmaWorkerPlane {
    backend_kind: BackendKind,
    backend: Arc<dyn RdmaBackend>,
    mr_pool: Arc<MrPool>,
    topology: TopologyMatrix,
    worker_boot_epoch: u64,
    max_chunk_size: usize,
    max_inflight: usize,
    allow_foreign_subnet: bool,
    progress_ring: Arc<ProgressRing>,
    tcp_rma_fault_hook: Option<Arc<TcpRmaFaultHook>>,
}

impl RdmaWorkerPlane {
    /// Initializes the worker RDMA plane according to `[worker.rdma]`, respecting
    /// `fallback = "tcp" | "fail"` when no device / memlock headroom is available.
    pub fn from_worker_conf(
        conf: &RdmaWorkerConf,
        worker_hostname: &str,
    ) -> CommonResult<Option<Arc<Self>>> {
        if !conf.enabled {
            return Ok(None);
        }
        conf.validate()?;

        let kind = conf.backend_kind()?;
        let fallback = conf.fallback_policy()?;
        let preferred_ip = parse_preferred_ip(worker_hostname);

        let (backend_kind, backend, tcp_rma_fault_hook): (
            BackendKind,
            Arc<dyn RdmaBackend>,
            Option<Arc<TcpRmaFaultHook>>,
        ) = match kind {
            RdmaBackendKind::TcpRma => {
                let (bind_ip, advertise_ip) = resolve_tcp_rma_bind_and_advertise(worker_hostname);
                let tcp = Arc::new(TcpRmaBackend::new(
                    "curvine-worker",
                    bind_ip,
                    advertise_ip,
                    1,
                ));
                let hook = tcp.fault_hook();
                (BackendKind::TcpRma, tcp, Some(hook))
            }
            RdmaBackendKind::Auto | RdmaBackendKind::Verbs => {
                let wr_depth = (conf.max_inflight as u32 * 4).max(64);
                let vcfg = VerbsConfig {
                    preferred_local_ip: preferred_ip,
                    allow_foreign_subnet: conf.allow_foreign_subnet,
                    cq_poll_mode: map_poll_mode(conf.poll_mode_kind()?),
                    spin_grace_us: conf.spin_grace_us,
                    max_send_wr: wr_depth,
                    max_recv_wr: wr_depth,
                    ..VerbsConfig::default()
                };
                match VerbsBackend::new(vcfg) {
                    Ok(v) => (BackendKind::Verbs, Arc::new(v), None),
                    Err(e @ (RdmaError::NoDevice(_) | RdmaError::MemlockInsufficient(_))) => {
                        if fallback == RdmaFallbackPolicy::Tcp {
                            warn!(
                                "worker.rdma backend ({}) unavailable, falling back to TCP: {}",
                                kind.wire_name(),
                                e
                            );
                            RdmaMetrics::global().record_fallback("startup", "unavailable");
                            return Ok(None);
                        }
                        return err_box!(
                            "worker.rdma is enabled with fallback=\"fail\", initialization failed: {}",
                            e
                        );
                    }
                    Err(e) => return err_box!("worker.rdma initialization failed: {}", e),
                }
            }
            RdmaBackendKind::Libfabric => {
                let msg = "libfabric RDMA backend is not yet supported on this build (T11)";
                if fallback == RdmaFallbackPolicy::Tcp {
                    warn!("worker.rdma backend libfabric unavailable, falling back to TCP");
                    RdmaMetrics::global().record_fallback("startup", "libfabric_unavailable");
                    return Ok(None);
                }
                return err_box!("worker.rdma is enabled with fallback=\"fail\": {}", msg);
            }
        };

        let chunk_size = conf.chunk_size_bytes()?;
        let mr_pool_bytes = conf.mr_pool_bytes()?;
        let mut mr_cfg = MrPoolConfig::new(mr_pool_bytes, chunk_size);
        mr_cfg.hugepage = conf.hugepage;
        let mr_pool = match MrPool::new(backend.as_ref(), mr_cfg) {
            Ok(pool) => Arc::new(pool),
            Err(e @ (RdmaError::NoDevice(_) | RdmaError::MemlockInsufficient(_))) => {
                if fallback == RdmaFallbackPolicy::Tcp {
                    warn!(
                        "worker RDMA MrPool registration failed, falling back to TCP: {}",
                        e
                    );
                    RdmaMetrics::global().record_fallback("startup", "mr_pool_unavailable");
                    return Ok(None);
                }
                return err_box!("worker RDMA MrPool registration failed: {}", e);
            }
            Err(e) => return err_box!("worker RDMA MrPool registration failed: {}", e),
        };

        Self::from_components_with_hook(
            backend_kind,
            backend,
            mr_pool,
            chunk_size,
            conf.max_inflight,
            conf.allow_foreign_subnet,
            tcp_rma_fault_hook,
        )
        .map(Some)
    }

    /// Constructs a plane from pre-built backend and `MrPool` (reused in tests and probes).
    pub fn from_components(
        backend_kind: BackendKind,
        backend: Arc<dyn RdmaBackend>,
        mr_pool: Arc<MrPool>,
        max_chunk_size: usize,
        max_inflight: usize,
        allow_foreign_subnet: bool,
    ) -> CommonResult<Arc<Self>> {
        Self::from_components_with_hook(
            backend_kind,
            backend,
            mr_pool,
            max_chunk_size,
            max_inflight,
            allow_foreign_subnet,
            None,
        )
    }

    fn from_components_with_hook(
        backend_kind: BackendKind,
        backend: Arc<dyn RdmaBackend>,
        mr_pool: Arc<MrPool>,
        max_chunk_size: usize,
        max_inflight: usize,
        allow_foreign_subnet: bool,
        tcp_rma_fault_hook: Option<Arc<TcpRmaFaultHook>>,
    ) -> CommonResult<Arc<Self>> {
        let topology = TopologyMatrix::new(
            backend.rails().to_vec(),
            TopologyConfig {
                allow_foreign_subnet,
                ..TopologyConfig::default()
            },
        )?;
        let epoch = allocate_boot_epoch();
        info!(
            "initialized worker RDMA plane: backend={}, rails={}, mr_pool_bytes={}, chunk_size={}, max_inflight={}, boot_epoch={}",
            backend_kind.as_str(),
            backend.rails().len(),
            mr_pool.total_bytes(),
            max_chunk_size,
            max_inflight,
            epoch
        );
        Ok(Arc::new(Self {
            backend_kind,
            backend,
            mr_pool,
            topology,
            worker_boot_epoch: epoch,
            max_chunk_size,
            max_inflight,
            allow_foreign_subnet,
            progress_ring: Arc::new(ProgressRing::default()),
            tcp_rma_fault_hook,
        }))
    }

    pub fn tcp_rma_fault_hook(&self) -> Option<&Arc<TcpRmaFaultHook>> {
        self.tcp_rma_fault_hook.as_ref()
    }

    pub fn record_metrics_snapshot(&self) {
        let stats = self.mr_pool.stats();
        let m = RdmaMetrics::global();
        m.set_mr_pool_slots(stats.free_slots, stats.armed_slots, stats.quarantined_slots);
        if let Some(cq) = self.backend.cq_stats() {
            m.set_cq_reactor_mode_seconds(cq.poll_seconds(), cq.spin_seconds(), cq.sleep_seconds());
        }
    }

    pub fn backend_kind(&self) -> BackendKind {
        self.backend_kind
    }

    pub fn backend(&self) -> &Arc<dyn RdmaBackend> {
        &self.backend
    }

    pub fn mr_pool(&self) -> &Arc<MrPool> {
        &self.mr_pool
    }

    pub fn mr_pool_total_bytes(&self) -> u64 {
        self.mr_pool.total_bytes()
    }

    pub fn worker_boot_epoch(&self) -> u64 {
        self.worker_boot_epoch
    }

    pub fn max_chunk_size(&self) -> usize {
        self.max_chunk_size
    }

    pub fn max_inflight(&self) -> usize {
        self.max_inflight
    }

    pub fn progress_ring(&self) -> &Arc<ProgressRing> {
        &self.progress_ring
    }

    pub fn query_write_progress(
        &self,
        req: &QueryWriteProgressRequest,
    ) -> QueryWriteProgressResponse {
        self.progress_ring
            .query(req.block_id, req.session_nonce, req.req_id)
    }

    /// Negotiates connection-level RC QP endpoints in two steps:
    /// Worker prepares Responder endpoints, activates against `client_rails` handshakes FIRST,
    /// and returns `worker_rails` handshakes for the client to finish activation second.
    pub async fn bootstrap(
        &self,
        req: &RdmaBootstrapRequest,
    ) -> (RdmaBootstrapResponse, Option<Arc<RdmaConnState>>) {
        let started = std::time::Instant::now();
        let req_backend = req.backend.trim().to_ascii_lowercase();
        let our_backend = self.backend_kind.as_str();
        if req_backend != "auto" && req_backend != our_backend {
            RdmaMetrics::global().record_fallback("bootstrap", "backend_mismatch");
            RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());
            return (
                RdmaBootstrapResponse {
                    accepted: false,
                    fallback_reason: Some(format!(
                        "backend mismatch: client requested '{}', worker uses '{}'",
                        req.backend, our_backend
                    )),
                    worker_boot_epoch: self.worker_boot_epoch,
                    max_chunk_size: 0,
                    max_inflight: 0,
                    worker_rails: Vec::new(),
                },
                None,
            );
        }
        if req.client_rails.is_empty() {
            RdmaMetrics::global().record_fallback("bootstrap", "no_client_rails");
            RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());
            return (
                RdmaBootstrapResponse {
                    accepted: false,
                    fallback_reason: Some("client offered no RDMA rails".to_string()),
                    worker_boot_epoch: self.worker_boot_epoch,
                    max_chunk_size: 0,
                    max_inflight: 0,
                    worker_rails: Vec::new(),
                },
                None,
            );
        }

        let mut worker_rails = Vec::with_capacity(req.client_rails.len());
        let mut pairs = Vec::with_capacity(req.client_rails.len());
        let mut last_error: Option<String> = None;

        for (pos, client_rail) in req.client_rails.iter().enumerate() {
            let client_rail_idx = client_rail.rail_index.unwrap_or(pos as u32);
            let Some(peer_blob) = client_rail.handshake_blob.as_deref() else {
                last_error = Some(format!(
                    "client rail {} missing handshake_blob",
                    client_rail_idx
                ));
                worker_rails.push(RdmaRailEndpointProto::default());
                continue;
            };
            let peer_ip = decode_subnet_ip(client_rail.subnet_prefix.as_deref());
            let plan = match self.topology.plan(&RailSelectionQuery {
                caller_numa: client_rail.numa_node,
                peer_ip,
                preferred_rail: client_rail.rail_index,
                allow_foreign_subnet_override: Some(self.allow_foreign_subnet),
            }) {
                Ok(p) => p,
                Err(e) => {
                    last_error = Some(e.to_string());
                    worker_rails.push(RdmaRailEndpointProto::default());
                    continue;
                }
            };
            let worker_rail = plan.primary().clone();
            let pending = match self
                .backend
                .prepare_endpoint(worker_rail.rail_index, EndpointSide::Responder)
            {
                Ok(p) => p,
                Err(e) => {
                    last_error = Some(e.to_string());
                    worker_rails.push(RdmaRailEndpointProto::default());
                    continue;
                }
            };
            let local_blob = pending.local_handshake().to_vec();
            match pending.activate(peer_blob).await {
                Ok(ep) => {
                    worker_rails.push(RdmaRailEndpointProto {
                        rail_index: Some(worker_rail.rail_index),
                        device_name: Some(worker_rail.device_name.clone()),
                        link_layer: Some(rail_link_layer_code(&worker_rail)),
                        numa_node: worker_rail.numa_node,
                        subnet_prefix: Some(worker_rail.gid.to_vec()),
                        handshake_blob: Some(local_blob),
                    });
                    pairs.push((client_rail_idx, worker_rail.rail_index, ep));
                }
                Err(e) => {
                    last_error = Some(e.to_string());
                    worker_rails.push(RdmaRailEndpointProto::default());
                }
            }
        }

        if pairs.is_empty() {
            RdmaMetrics::global().record_fallback("bootstrap", "rail_rejected");
            RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());
            return (
                RdmaBootstrapResponse {
                    accepted: false,
                    fallback_reason: Some(last_error.unwrap_or_else(|| {
                        "all offered client rails rejected during RDMA bootstrap".to_string()
                    })),
                    worker_boot_epoch: self.worker_boot_epoch,
                    max_chunk_size: 0,
                    max_inflight: 0,
                    worker_rails: Vec::new(),
                },
                None,
            );
        }
        RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());

        let conn_state = Arc::new(RdmaConnState::new(
            req.client_boot_epoch,
            self.max_chunk_size,
            pairs,
        ));
        (
            RdmaBootstrapResponse {
                accepted: true,
                fallback_reason: None,
                worker_boot_epoch: self.worker_boot_epoch,
                max_chunk_size: self.max_chunk_size as u32,
                max_inflight: self.max_inflight as u32,
                worker_rails,
            },
            Some(conn_state),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_proto::RdmaRailRkeyProto;

    fn test_tcp_plane() -> Arc<RdmaWorkerPlane> {
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let backend = Arc::new(TcpRmaBackend::new("worker-test", lo, lo, 1));
        let mut cfg = MrPoolConfig::new(4 * 1024 * 1024, 1024 * 1024);
        cfg.hugepage = false;
        let pool = Arc::new(MrPool::new(backend.as_ref(), cfg).unwrap());
        RdmaWorkerPlane::from_components(BackendKind::TcpRma, backend, pool, 1024 * 1024, 4, false)
            .unwrap()
    }

    #[tokio::test]
    async fn seq_gate_orders_concurrent_writers_and_unblocks_on_abort() {
        let gate = Arc::new(RdmaWriteSeqGate::default());
        let g1 = Arc::clone(&gate);
        let order = Arc::new(Mutex::new(Vec::new()));
        let o1 = Arc::clone(&order);
        let t1 = tokio::spawn(async move {
            let guard = g1.acquire_turn(1).await.unwrap();
            o1.lock().push(1);
            guard.complete();
        });

        tokio::task::yield_now().await;
        let g0 = gate.acquire_turn(0).await.unwrap();
        order.lock().push(0);
        g0.complete();
        t1.await.unwrap();
        assert_eq!(*order.lock(), vec![0, 1]);

        // Dropping an active turn aborts the gate and unblocks subsequent sequence waiters.
        let g2 = gate.acquire_turn(2).await.unwrap();
        let g3_ref = Arc::clone(&gate);
        let t3 = tokio::spawn(async move { g3_ref.acquire_turn(3).await });
        tokio::task::yield_now().await;
        drop(g2);
        assert!(t3.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn worker_plane_bootstrap_and_token_resolution() {
        let plane = test_tcp_plane();
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let client_backend = TcpRmaBackend::new("client-test", lo, lo, 1);
        let client_pending = client_backend
            .prepare_endpoint(0, EndpointSide::Initiator)
            .unwrap();
        let c_rail = client_backend.rails()[0].clone();

        let req = RdmaBootstrapRequest {
            client_name: "c1".to_string(),
            backend: "tcp-rma".to_string(),
            client_boot_epoch: 11,
            client_rails: vec![RdmaRailEndpointProto {
                rail_index: Some(0),
                device_name: Some(c_rail.device_name),
                link_layer: Some(1),
                numa_node: c_rail.numa_node,
                subnet_prefix: Some(c_rail.gid.to_vec()),
                handshake_blob: Some(client_pending.local_handshake().to_vec()),
            }],
            component_info: None,
        };

        let (resp, conn_opt) = plane.bootstrap(&req).await;
        assert!(resp.accepted);
        let conn = conn_opt.unwrap();
        let client_ep = client_pending
            .activate(resp.worker_rails[0].handshake_blob.as_deref().unwrap())
            .await
            .unwrap();

        let tok = RdmaRemoteTokenProto {
            addr: 4096,
            len: 4096,
            session_nonce: 9,
            seq_id: 0,
            rail_rkeys: vec![RdmaRailRkeyProto {
                rail_index: 0,
                rkey: 1,
            }],
            preferred_rail: Some(0),
        };
        assert!(conn.resolve_token(&tok).is_ok());

        // Unaligned or oversized tokens must be rejected upfront.
        let mut bad = tok.clone();
        bad.addr = 4097;
        assert!(conn.resolve_token(&bad).is_err());
        let mut big = tok;
        big.len = (plane.max_chunk_size() + 4096) as u32;
        assert!(conn.resolve_token(&big).is_err());

        // Strict peer-rail routing: remapped peer_rail=0 -> worker_rail=1 must reject rail_index=1,
        // and multi-peer endpoints sharing worker_rail must all be retained in `endpoints()` for close.
        let mut multi_ep_conn = RdmaConnState::new(
            1,
            plane.max_chunk_size(),
            vec![
                (0, 0, Arc::clone(conn.by_peer_rail.get(&0).unwrap())),
                (1, 0, Arc::clone(conn.by_peer_rail.get(&0).unwrap())),
            ],
        );
        assert_eq!(multi_ep_conn.endpoints().count(), 2);
        multi_ep_conn.all_endpoints.clear();
        let remapped = RdmaConnState::new(
            1,
            plane.max_chunk_size(),
            vec![(0, 1, Arc::clone(conn.by_peer_rail.get(&0).unwrap()))],
        );
        let unnegotiated_tok = RdmaRemoteTokenProto {
            addr: 4096,
            len: 4096,
            session_nonce: 9,
            seq_id: 0,
            rail_rkeys: vec![RdmaRailRkeyProto {
                rail_index: 1,
                rkey: 1,
            }],
            preferred_rail: Some(1),
        };
        assert!(remapped.resolve_token(&unnegotiated_tok).is_err());
        let (_b_v6, adv_v6) = resolve_tcp_rma_bind_and_advertise("::1");
        assert!(matches!(adv_v6, IpAddr::V6(_)) && matches!(_b_v6, IpAddr::V6(_)));

        conn.close_all();
        client_ep.trigger_drain_and_close();
        client_ep.wait_drained().await;
    }

    #[tokio::test]
    async fn worker_plane_verbs_bootstrap_optional_hardware() {
        if std::env::var("CURVINE_RDMA_TEST").ok().as_deref() != Some("1") {
            return;
        }
        let conf = RdmaWorkerConf {
            enabled: true,
            backend: "verbs".to_string(),
            chunk_size: "64KB".to_string(),
            mr_pool: "2MB".to_string(),
            hugepage: false,
            max_inflight: 4,
            fallback: "fail".to_string(),
            ..RdmaWorkerConf::default()
        };
        conf.validate().unwrap();
        let plane = RdmaWorkerPlane::from_worker_conf(&conf, "0.0.0.0")
            .unwrap()
            .expect("CURVINE_RDMA_TEST=1 requires verbs device");
        assert_eq!(plane.backend_kind(), BackendKind::Verbs);
        assert_eq!(plane.mr_pool_total_bytes(), 2 * 1024 * 1024);

        let client_backend = VerbsBackend::new(VerbsConfig::default()).unwrap();
        let client_pending = client_backend
            .prepare_endpoint(0, EndpointSide::Initiator)
            .unwrap();
        let c_rail = client_backend.rails()[0].clone();
        let link_layer = rail_link_layer_code(&c_rail);
        let req = RdmaBootstrapRequest {
            client_name: "verbs-hw-c".to_string(),
            backend: "verbs".to_string(),
            client_boot_epoch: 123,
            client_rails: vec![RdmaRailEndpointProto {
                rail_index: Some(c_rail.rail_index),
                device_name: Some(c_rail.device_name),
                link_layer: Some(link_layer),
                numa_node: c_rail.numa_node,
                subnet_prefix: Some(c_rail.gid.to_vec()),
                handshake_blob: Some(client_pending.local_handshake().to_vec()),
            }],
            component_info: None,
        };
        let (resp, conn_opt) = plane.bootstrap(&req).await;
        assert!(
            resp.accepted,
            "verbs bootstrap rejected: {:?}",
            resp.fallback_reason
        );
        let conn = conn_opt.unwrap();
        let client_ep = client_pending
            .activate(resp.worker_rails[0].handshake_blob.as_deref().unwrap())
            .await
            .unwrap();

        conn.close_all();
        client_ep.trigger_drain_and_close();
        client_ep.wait_drained().await;
    }
}
