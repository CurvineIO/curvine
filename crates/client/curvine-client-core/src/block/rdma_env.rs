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

//! Client-side RDMA environment (`MrPool`, backend, topology, circuit breaker,
//! and pooled per-connection QP handles).

use curvine_config::{RdmaBackendKind, RdmaClientConf, RdmaFallbackPolicy, RdmaPollMode};
use curvine_error::{FsError, FsResult};
use curvine_metrics::RdmaMetrics;
use curvine_model::WorkerAddress;
use curvine_proto::RdmaRailEndpointProto;
use curvine_rdma::{
    BackendKind, EndpointSide, MrPool, MrPoolConfig, PollMode, RailInfo, RdmaBackend, RdmaEndpoint,
    RdmaError, RdmaPendingEndpoint, TcpRmaBackend, TopologyConfig, TopologyMatrix,
};
use curvine_rdma_verbs::{VerbsBackend, VerbsConfig};
use dashmap::DashMap;
use log::warn;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DEFAULT_CIRCUIT_BREAKER_COOLDOWN: Duration = Duration::from_secs(10);

static NEXT_CLIENT_EPOCH_SALT: AtomicU64 = AtomicU64::new(1);

fn allocate_boot_epoch() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let salt = NEXT_CLIENT_EPOCH_SALT.fetch_add(1, Ordering::Relaxed);
    (nanos ^ salt.rotate_left(19)).max(1)
}

fn map_poll_mode(mode: RdmaPollMode) -> PollMode {
    match mode {
        RdmaPollMode::Adaptive => PollMode::Adaptive,
        RdmaPollMode::Event => PollMode::Event,
        RdmaPollMode::Busy => PollMode::Busy,
    }
}

fn parse_preferred_ip(hostname: &str) -> Option<IpAddr> {
    let trimmed = hostname.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return (!ip.is_unspecified()).then_some(ip);
    }
    let addrs = (trimmed, 0u16).to_socket_addrs().ok()?;
    let mut first_valid = None;
    let mut first_non_loopback_v6 = None;
    for sock in addrs {
        let ip = sock.ip();
        if ip.is_unspecified() {
            continue;
        }
        if first_valid.is_none() {
            first_valid = Some(ip);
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
    first_non_loopback_v6.or(first_valid)
}

fn resolve_tcp_rma_bind_and_advertise(hostname: &str) -> (IpAddr, IpAddr) {
    let advertise = parse_preferred_ip(hostname).unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let bind = match advertise {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    (bind, advertise)
}

pub(crate) fn rail_link_layer_code(rail: &RailInfo) -> u32 {
    if rail.roce_v2 {
        2
    } else if rail.device_name.starts_with("efa") {
        3
    } else {
        1
    }
}

#[derive(Debug, Default)]
struct WorkerRdmaCircuit {
    tripped_until: Option<Instant>,
    last_reason: Option<String>,
    observed_worker_boot_epoch: Option<u64>,
}

/// Active RDMA RC QP endpoints bound to a single long-lived `BlockClient` TCP connection.
pub struct RdmaClientConn {
    pub worker_boot_epoch: u64,
    pub max_chunk_size: usize,
    pub max_inflight: usize,
    endpoints: HashMap<u32, Arc<dyn RdmaEndpoint>>,
    all_endpoints: Vec<Arc<dyn RdmaEndpoint>>,
    default_rail: u32,
}

impl RdmaClientConn {
    pub(crate) fn new(
        worker_boot_epoch: u64,
        max_chunk_size: usize,
        max_inflight: usize,
        pairs: Vec<(u32, Arc<dyn RdmaEndpoint>)>,
    ) -> FsResult<Arc<Self>> {
        if pairs.is_empty() {
            return Err(FsError::common(
                "cannot build RdmaClientConn with zero activated endpoints",
            ));
        }
        let default_rail = pairs[0].0;
        let recv_depth = max_inflight.saturating_mul(2).max(4);
        let mut endpoints = HashMap::with_capacity(pairs.len());
        let mut all_endpoints = Vec::with_capacity(pairs.len());
        for (client_rail, ep) in pairs {
            ep.post_recv_imm(recv_depth).map_err(|e| {
                FsError::io(std::io::Error::other(format!(
                    "failed to pre-post {recv_depth} RDMA RECV WQEs on client rail {client_rail}: {e}"
                )))
            })?;
            endpoints.insert(client_rail, Arc::clone(&ep));
            all_endpoints.push(ep);
        }
        Ok(Arc::new(Self {
            worker_boot_epoch,
            max_chunk_size,
            max_inflight,
            endpoints,
            all_endpoints,
            default_rail,
        }))
    }

    pub fn select_endpoint(&self, preferred_rail: Option<u32>) -> Option<Arc<dyn RdmaEndpoint>> {
        if let Some(r) = preferred_rail {
            if let Some(ep) = self.endpoints.get(&r) {
                return Some(Arc::clone(ep));
            }
        }
        self.endpoints
            .get(&self.default_rail)
            .or_else(|| self.all_endpoints.first())
            .map(Arc::clone)
    }

    pub fn close_all(&self) {
        for ep in &self.all_endpoints {
            ep.trigger_drain_and_close();
        }
    }
}

impl Drop for RdmaClientConn {
    fn drop(&mut self) {
        self.close_all();
    }
}

pub(crate) type PreparedClientRails = (
    Vec<(u32, Box<dyn RdmaPendingEndpoint>)>,
    Vec<RdmaRailEndpointProto>,
);

/// Client-wide RDMA runtime shared via `FsContext`.
pub struct RdmaClientEnv {
    backend_kind: BackendKind,
    backend: Arc<dyn RdmaBackend>,
    mr_pool: Arc<MrPool>,
    client_name: String,
    client_boot_epoch: u64,
    max_chunk_size: usize,
    max_inflight: usize,
    small_io_read: usize,
    small_io_write: usize,
    fallback_policy: RdmaFallbackPolicy,
    next_session_nonce: AtomicU64,
    circuits: DashMap<WorkerAddress, WorkerRdmaCircuit>,
    cooldown: Duration,
}

impl RdmaClientEnv {
    /// Validates `[client.rdma]` availability for `fallback = "fail"` without
    /// registering an `MrPool` or incrementing Prometheus fallback metrics.
    pub fn preflight_client_conf(conf: &RdmaClientConf, client_hostname: &str) -> FsResult<()> {
        if !conf.enabled {
            return Ok(());
        }
        conf.validate()
            .map_err(|e| FsError::common(e.to_string()))?;
        let kind = conf
            .backend_kind()
            .map_err(|e| FsError::common(e.to_string()))?;
        let fallback_policy = conf
            .fallback_policy()
            .map_err(|e| FsError::common(e.to_string()))?;
        if fallback_policy == RdmaFallbackPolicy::Tcp {
            return Ok(());
        }
        match kind {
            RdmaBackendKind::TcpRma => Ok(()),
            RdmaBackendKind::Libfabric => Err(FsError::unsupported(
                "client.rdma is enabled with fallback=\"fail\", libfabric is not yet available (T11)",
            )),
            RdmaBackendKind::Auto | RdmaBackendKind::Verbs => {
                let wr_depth = (conf.max_inflight as u32 * 4).max(64);
                let vcfg = VerbsConfig {
                    preferred_local_ip: parse_preferred_ip(client_hostname),
                    allow_foreign_subnet: conf.allow_foreign_subnet,
                    cq_poll_mode: map_poll_mode(
                        conf.poll_mode_kind()
                            .map_err(|e| FsError::common(e.to_string()))?,
                    ),
                    spin_grace_us: conf.spin_grace_us,
                    max_send_wr: wr_depth,
                    max_recv_wr: wr_depth,
                    ..VerbsConfig::default()
                };
                match VerbsBackend::probe_environment(&vcfg) {
                    Ok(_) => Ok(()),
                    Err(e @ (RdmaError::NoDevice(_) | RdmaError::MemlockInsufficient(_))) => {
                        Err(FsError::unsupported(format!(
                            "client.rdma is enabled with fallback=\"fail\", probe failed: {e}"
                        )))
                    }
                    Err(e) => Err(FsError::common(format!(
                        "client.rdma probe failed: {e}"
                    ))),
                }
            }
        }
    }

    /// Initializes client RDMA runtime per `[client.rdma]`.
    /// Returns `Ok(None)` when disabled or gracefully degraded to TCP (`fallback = "tcp"`).
    pub fn from_client_conf(
        conf: &RdmaClientConf,
        client_hostname: &str,
        client_name: &str,
    ) -> FsResult<Option<Arc<Self>>> {
        if !conf.enabled {
            return Ok(None);
        }
        conf.validate()
            .map_err(|e| FsError::common(e.to_string()))?;

        let kind = conf
            .backend_kind()
            .map_err(|e| FsError::common(e.to_string()))?;
        let fallback_policy = conf
            .fallback_policy()
            .map_err(|e| FsError::common(e.to_string()))?;
        let preferred_ip = parse_preferred_ip(client_hostname);

        let (backend_kind, backend): (BackendKind, Arc<dyn RdmaBackend>) = match kind {
            RdmaBackendKind::TcpRma => {
                let (bind_ip, advertise_ip) = resolve_tcp_rma_bind_and_advertise(client_hostname);
                (
                    BackendKind::TcpRma,
                    Arc::new(TcpRmaBackend::new(client_name, bind_ip, advertise_ip, 1)),
                )
            }
            RdmaBackendKind::Auto | RdmaBackendKind::Verbs => {
                let wr_depth = (conf.max_inflight as u32 * 4).max(64);
                let vcfg = VerbsConfig {
                    preferred_local_ip: preferred_ip,
                    allow_foreign_subnet: conf.allow_foreign_subnet,
                    cq_poll_mode: map_poll_mode(
                        conf.poll_mode_kind()
                            .map_err(|e| FsError::common(e.to_string()))?,
                    ),
                    spin_grace_us: conf.spin_grace_us,
                    max_send_wr: wr_depth,
                    max_recv_wr: wr_depth,
                    ..VerbsConfig::default()
                };
                match VerbsBackend::new(vcfg) {
                    Ok(v) => (BackendKind::Verbs, Arc::new(v)),
                    Err(e @ (RdmaError::NoDevice(_) | RdmaError::MemlockInsufficient(_))) => {
                        if fallback_policy == RdmaFallbackPolicy::Tcp {
                            warn!(
                                "client.rdma backend ({}) unavailable, falling back to TCP: {}",
                                kind.wire_name(),
                                e
                            );
                            RdmaMetrics::global().record_fallback("startup", "unavailable");
                            return Ok(None);
                        }
                        return Err(FsError::unsupported(format!(
                            "client.rdma is enabled with fallback=\"fail\", initialization failed: {e}"
                        )));
                    }
                    Err(e) => {
                        return Err(FsError::common(format!(
                            "client.rdma initialization failed: {e}"
                        )));
                    }
                }
            }
            RdmaBackendKind::Libfabric => {
                if fallback_policy == RdmaFallbackPolicy::Tcp {
                    warn!("client.rdma libfabric backend unavailable (T11), falling back to TCP");
                    RdmaMetrics::global().record_fallback("startup", "libfabric_unavailable");
                    return Ok(None);
                }
                return Err(FsError::unsupported(
                    "client.rdma is enabled with fallback=\"fail\", libfabric is not yet available (T11)",
                ));
            }
        };

        let chunk_size = conf
            .chunk_size_bytes()
            .map_err(|e| FsError::common(e.to_string()))?;
        let pool_bytes = conf
            .mr_pool_bytes()
            .map_err(|e| FsError::common(e.to_string()))?;
        let small_io_read = conf
            .small_io_read_bytes()
            .map_err(|e| FsError::common(e.to_string()))?;
        let small_io_write = conf
            .small_io_write_bytes()
            .map_err(|e| FsError::common(e.to_string()))?;

        let mut mr_cfg = MrPoolConfig::new(pool_bytes, chunk_size);
        mr_cfg.hugepage = conf.hugepage;
        let mr_pool = match MrPool::new(backend.as_ref(), mr_cfg) {
            Ok(pool) => Arc::new(pool),
            Err(e @ (RdmaError::NoDevice(_) | RdmaError::MemlockInsufficient(_))) => {
                if fallback_policy == RdmaFallbackPolicy::Tcp {
                    warn!(
                        "client.rdma MrPool registration failed, falling back to TCP: {}",
                        e
                    );
                    RdmaMetrics::global().record_fallback("startup", "mr_pool_unavailable");
                    return Ok(None);
                }
                return Err(FsError::unsupported(format!(
                    "client.rdma is enabled with fallback=\"fail\", MrPool failed: {e}"
                )));
            }
            Err(e) => {
                return Err(FsError::common(format!(
                    "client.rdma MrPool registration failed: {e}"
                )));
            }
        };

        Self::from_components(
            backend_kind,
            backend,
            mr_pool,
            client_name.to_string(),
            chunk_size,
            conf.max_inflight,
            small_io_read,
            small_io_write,
            fallback_policy,
        )
        .map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_components(
        backend_kind: BackendKind,
        backend: Arc<dyn RdmaBackend>,
        mr_pool: Arc<MrPool>,
        client_name: String,
        max_chunk_size: usize,
        max_inflight: usize,
        small_io_read: usize,
        small_io_write: usize,
        fallback_policy: RdmaFallbackPolicy,
    ) -> FsResult<Arc<Self>> {
        let _topology = TopologyMatrix::new(backend.rails().to_vec(), TopologyConfig::default())
            .map_err(|e| FsError::common(e.to_string()))?;
        let boot_epoch = allocate_boot_epoch();
        Ok(Arc::new(Self {
            backend_kind,
            backend,
            mr_pool,
            client_name,
            client_boot_epoch: boot_epoch,
            max_chunk_size,
            max_inflight,
            small_io_read,
            small_io_write,
            fallback_policy,
            next_session_nonce: AtomicU64::new(boot_epoch.max(1)),
            circuits: DashMap::new(),
            cooldown: DEFAULT_CIRCUIT_BREAKER_COOLDOWN,
        }))
    }

    pub fn backend(&self) -> &Arc<dyn RdmaBackend> {
        &self.backend
    }

    pub fn backend_kind(&self) -> BackendKind {
        self.backend_kind
    }

    pub fn mr_pool(&self) -> &Arc<MrPool> {
        &self.mr_pool
    }

    pub fn record_metrics_snapshot(&self) {
        if RdmaMetrics::worker_owns_gauges() {
            return;
        }
        let stats = self.mr_pool.stats();
        let m = RdmaMetrics::global();
        m.set_mr_pool_slots(stats.free_slots, stats.armed_slots, stats.quarantined_slots);
        if let Some(cq) = self.backend.cq_stats() {
            m.set_cq_reactor_mode_seconds(cq.poll_seconds(), cq.spin_seconds(), cq.sleep_seconds());
        }
    }

    pub fn client_name(&self) -> &str {
        &self.client_name
    }

    pub fn client_boot_epoch(&self) -> u64 {
        self.client_boot_epoch
    }

    pub fn max_chunk_size(&self) -> usize {
        self.max_chunk_size
    }

    pub fn max_inflight(&self) -> usize {
        self.max_inflight
    }

    pub fn fallback_policy(&self) -> RdmaFallbackPolicy {
        self.fallback_policy
    }

    pub fn allows_tcp_fallback(&self) -> bool {
        self.fallback_policy == RdmaFallbackPolicy::Tcp
    }

    pub fn next_session_nonce(&self) -> u64 {
        let v = self.next_session_nonce.fetch_add(1, Ordering::Relaxed);
        if v == 0 {
            self.next_session_nonce.fetch_add(1, Ordering::Relaxed)
        } else {
            v
        }
    }

    pub fn should_use_rdma_read(&self, remaining_len: i64) -> bool {
        remaining_len < 0 || remaining_len >= self.small_io_read as i64
    }

    pub fn should_use_rdma_write(&self, block_size_hint: i64, pos: i64) -> bool {
        if block_size_hint <= 0 {
            return true;
        }
        (block_size_hint - pos) >= self.small_io_write as i64
    }

    pub fn is_worker_tripped(&self, worker: &WorkerAddress) -> Option<String> {
        let now = Instant::now();
        let entry = self.circuits.get(worker)?;
        if let Some(until) = entry.tripped_until {
            if now < until {
                return Some(
                    entry
                        .last_reason
                        .clone()
                        .unwrap_or_else(|| "worker RDMA circuit breaker open".to_string()),
                );
            }
        }
        None
    }

    pub fn trip_worker(&self, worker: &WorkerAddress, reason: impl Into<String>) {
        let reason_str = reason.into();
        let mut entry = self.circuits.entry(worker.clone()).or_default();
        entry.tripped_until = Some(Instant::now() + self.cooldown);
        entry.last_reason = Some(reason_str);
    }

    pub fn expected_worker_epoch(&self, worker: &WorkerAddress) -> Option<u64> {
        self.circuits
            .get(worker)
            .and_then(|c| c.observed_worker_boot_epoch)
    }

    /// Records `worker_boot_epoch`; returns `true` when it differs from a previously observed
    /// epoch (indicating Worker restart since the last handshake).
    pub fn observe_worker_epoch(&self, worker: &WorkerAddress, epoch: u64) -> bool {
        let mut entry = self.circuits.entry(worker.clone()).or_default();
        let changed = matches!(entry.observed_worker_boot_epoch, Some(prev) if prev != epoch);
        entry.observed_worker_boot_epoch = Some(epoch);
        changed
    }

    /// Allocates local initiator `RdmaPendingEndpoint`s and matching `RdmaRailEndpointProto` list.
    pub(crate) fn prepare_bootstrap_endpoints(&self) -> FsResult<PreparedClientRails> {
        let rails = self.backend.rails();
        let mut pendings = Vec::with_capacity(rails.len());
        let mut protos = Vec::with_capacity(rails.len());
        for rail in rails {
            let pending = self
                .backend
                .prepare_endpoint(rail.rail_index, EndpointSide::Initiator)
                .map_err(|e| {
                    FsError::common(format!(
                        "prepare initiator endpoint on rail {} failed: {e}",
                        rail.rail_index
                    ))
                })?;
            let blob = pending.local_handshake().to_vec();
            protos.push(RdmaRailEndpointProto {
                rail_index: Some(rail.rail_index),
                device_name: Some(rail.device_name.clone()),
                link_layer: Some(rail_link_layer_code(rail)),
                numa_node: rail.numa_node,
                subnet_prefix: Some(rail.gid.to_vec()),
                handshake_blob: Some(blob),
            });
            pendings.push((rail.rail_index, pending));
        }
        Ok((pendings, protos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_worker(id: u32) -> WorkerAddress {
        WorkerAddress {
            worker_id: id,
            hostname: "127.0.0.1".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            rpc_port: 8997,
            web_port: 8998,
        }
    }

    #[test]
    fn client_env_respects_disabled_fallback_thresholds_and_circuit_breaker() {
        let mut conf = RdmaClientConf::default();
        assert!(RdmaClientEnv::from_client_conf(&conf, "127.0.0.1", "c1")
            .unwrap()
            .is_none());

        conf.enabled = true;
        conf.backend = "libfabric".to_string();
        conf.fallback = "tcp".to_string();
        assert!(RdmaClientEnv::from_client_conf(&conf, "127.0.0.1", "c1")
            .unwrap()
            .is_none());

        conf.fallback = "fail".to_string();
        assert!(RdmaClientEnv::from_client_conf(&conf, "127.0.0.1", "c1").is_err());

        let tcp_conf = RdmaClientConf {
            enabled: true,
            backend: "tcp-rma".to_string(),
            chunk_size: "64KB".to_string(),
            mr_pool: "2MB".to_string(),
            hugepage: false,
            small_io_read: "32KB".to_string(),
            small_io_write: "256KB".to_string(),
            ..RdmaClientConf::default()
        };
        let env = RdmaClientEnv::from_client_conf(&tcp_conf, "127.0.0.1", "c1")
            .unwrap()
            .unwrap();
        assert_eq!(env.backend_kind(), BackendKind::TcpRma);
        assert!(!env.should_use_rdma_read(16 * 1024));
        assert!(env.should_use_rdma_read(32 * 1024));
        assert!(!env.should_use_rdma_write(256 * 1024, 1024));
        assert!(env.should_use_rdma_write(256 * 1024, 0));

        let w = test_worker(7);
        assert!(env.is_worker_tripped(&w).is_none());
        env.trip_worker(&w, "qp fatal");
        assert!(env.is_worker_tripped(&w).is_some());

        assert!(!env.observe_worker_epoch(&w, 100));
        assert!(!env.observe_worker_epoch(&w, 100));
        assert!(env.observe_worker_epoch(&w, 200));
    }
}
