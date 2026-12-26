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

//! Pure-Rust loopback/networked TCP simulation backend implementing `RdmaBackend` and
//! `RdmaEndpoint` for `curvine-rdma::contract_suite` and OFED-free integration testing.

use crate::backend::{ControlFuture, EndpointSide, RdmaBackend, RdmaEndpoint, RdmaPendingEndpoint};
use crate::completion::{CompletionFuture, DrainTrigger, WaiterTable};
use crate::error::{RdmaError, RdmaResult};
use crate::handshake::{TcpRmaHandshake, IBV_MTU_4096};
use crate::types::{
    BackendKind, BackendProbeReport, ImmEvent, MemKind, RailInfo, RdmaReadReq, RdmaWriteReq,
    RegisteredMr,
};
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};

const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_QUEUED_READ_RESP_BYTES: usize = 64 * 1024 * 1024;
const MAX_QUEUED_INBOUND_WRITE_BYTES: usize = 64 * 1024 * 1024;
const MAX_QUEUED_INBOUND_READ_REQS: usize = 1024;
const MAX_ERROR_MSG_BYTES: usize = 512;
const WRITE_FRAME_HEADER_BYTES: usize = 34;
const READ_RESP_HEADER_BYTES: usize = 14;
/// Maximum payload bytes per `TcpRmaEndpoint::post_write` transfer.
pub const MAX_TCP_RMA_WRITE_PAYLOAD: usize = MAX_FRAME_BYTES - WRITE_FRAME_HEADER_BYTES;
/// Maximum payload bytes per `TcpRmaEndpoint::post_read` transfer.
pub const MAX_TCP_RMA_READ_PAYLOAD: usize = MAX_FRAME_BYTES - READ_RESP_HEADER_BYTES;

const NUM_PAGE_STRIPES: usize = 64;
const PAGE_SHIFT: usize = 12;

const MAGIC_HELLO: u8 = 1;
const OP_RMA_WRITE: u8 = 2;
const OP_RMA_READ: u8 = 3;
const OP_ACK: u8 = 4;
const OP_READ_RESP: u8 = 5;

const STATUS_OK: u8 = 0;
const STATUS_INVALID_TOKEN: u8 = 1;
const STATUS_QP_FATAL: u8 = 2;

const DEFAULT_BOOTSTRAP_TIMEOUT_MS: u64 = 30_000;

/// Optional fault-injection switch for deterministic chaos testing on `TcpRmaBackend`.
pub struct TcpRmaFaultHook {
    pub fail_next_write_fatal: AtomicBool,
    pub fail_next_read_fatal: AtomicBool,
    pub send_delay_ms: AtomicU64,
    pub ack_delay_ms: AtomicU64,
    pub bootstrap_timeout_ms: AtomicU64,
}

impl Default for TcpRmaFaultHook {
    fn default() -> Self {
        Self {
            fail_next_write_fatal: AtomicBool::new(false),
            fail_next_read_fatal: AtomicBool::new(false),
            send_delay_ms: AtomicU64::new(0),
            ack_delay_ms: AtomicU64::new(0),
            bootstrap_timeout_ms: AtomicU64::new(DEFAULT_BOOTSTRAP_TIMEOUT_MS),
        }
    }
}

impl TcpRmaFaultHook {
    pub fn inject_next_write_fatal(&self) {
        self.fail_next_write_fatal.store(true, Ordering::Release);
    }

    pub fn inject_next_read_fatal(&self) {
        self.fail_next_read_fatal.store(true, Ordering::Release);
    }

    pub fn set_send_delay_ms(&self, delay_ms: u64) {
        self.send_delay_ms.store(delay_ms, Ordering::Release);
    }

    pub fn set_ack_delay_ms(&self, delay_ms: u64) {
        self.ack_delay_ms.store(delay_ms, Ordering::Release);
    }

    pub fn set_bootstrap_timeout_ms(&self, timeout_ms: u64) {
        self.bootstrap_timeout_ms
            .store(timeout_ms.max(1), Ordering::Release);
    }
}

#[derive(Debug, Clone, Copy)]
struct MrBacking {
    addr: usize,
    len: usize,
    lkey: u32,
    rkey: u64,
    rail_index: u32,
    mem_kind: MemKind,
}

struct MrSlotGuard {
    inner: RwLock<Option<MrBacking>>,
}

struct MrRegistry {
    next_lkey: AtomicU32,
    next_rkey: AtomicU64,
    by_rkey: RwLock<HashMap<u64, Arc<MrSlotGuard>>>,
    by_lkey: RwLock<HashMap<u32, Arc<MrSlotGuard>>>,
}

/// Process-wide page synchronization stripes shared across all `TcpRmaBackend` / `MrRegistry`
/// instances so overlapping registrations across separate backends never race on raw memory.
fn shared_page_stripes() -> &'static [RwLock<()>] {
    static STRIPES: OnceLock<Vec<RwLock<()>>> = OnceLock::new();
    STRIPES
        .get_or_init(|| (0..NUM_PAGE_STRIPES).map(|_| RwLock::new(())).collect())
        .as_slice()
}

impl MrRegistry {
    fn new() -> Self {
        Self {
            next_lkey: AtomicU32::new(1),
            next_rkey: AtomicU64::new(0x1000_0001),
            by_rkey: RwLock::new(HashMap::new()),
            by_lkey: RwLock::new(HashMap::new()),
        }
    }

    fn stripe_mask(mem_kind: MemKind, addr: usize, len: usize) -> u64 {
        if matches!(mem_kind, MemKind::HostShm { .. }) {
            // HostShm regions can have multiple aliased virtual mappings in one process,
            // so serialize across all 64 shared stripes to stay synchronized with any HostPinned alias.
            return u64::MAX;
        }
        if len == 0 {
            return 0;
        }
        let start_page = addr >> PAGE_SHIFT;
        let end_page = (addr + len - 1) >> PAGE_SHIFT;
        if end_page - start_page + 1 >= NUM_PAGE_STRIPES {
            return u64::MAX;
        }
        let mut mask = 0u64;
        for page in start_page..=end_page {
            mask |= 1u64 << (page & (NUM_PAGE_STRIPES - 1));
        }
        mask
    }

    fn lock_stripes_read(
        mem_kind: MemKind,
        addr: usize,
        len: usize,
    ) -> Vec<RwLockReadGuard<'static, ()>> {
        let mask = Self::stripe_mask(mem_kind, addr, len);
        let stripes = shared_page_stripes();
        let mut guards = Vec::new();
        for (idx, lock) in stripes.iter().enumerate() {
            if (mask >> idx) & 1 != 0 {
                guards.push(lock.read());
            }
        }
        guards
    }

    fn lock_stripes_write(
        mem_kind: MemKind,
        addr: usize,
        len: usize,
    ) -> Vec<RwLockWriteGuard<'static, ()>> {
        let mask = Self::stripe_mask(mem_kind, addr, len);
        let stripes = shared_page_stripes();
        let mut guards = Vec::new();
        for (idx, lock) in stripes.iter().enumerate() {
            if (mask >> idx) & 1 != 0 {
                guards.push(lock.write());
            }
        }
        guards
    }

    fn register(
        self: &Arc<Self>,
        rail_index: u32,
        addr: *mut u8,
        len: usize,
        mem_kind: MemKind,
    ) -> RdmaResult<Arc<dyn RegisteredMr>> {
        if addr.is_null() || len == 0 {
            return Err(RdmaError::InvalidToken(
                "cannot register null or zero-length memory region".to_string(),
            ));
        }
        let base = addr as usize;
        if base.checked_add(len).is_none() {
            return Err(RdmaError::InvalidToken(
                "registered memory region overflows address space".to_string(),
            ));
        }
        let mut by_rkey = self.by_rkey.write();
        let mut by_lkey = self.by_lkey.write();
        let mut lkey = 0u32;
        for _ in 0..=by_lkey.len().min(65_536) {
            let candidate = self.next_lkey.fetch_add(1, Ordering::Relaxed);
            if candidate != 0 && !by_lkey.contains_key(&candidate) {
                lkey = candidate;
                break;
            }
        }
        if lkey == 0 {
            return Err(RdmaError::PoolExhausted);
        }
        let mut rkey = 0u64;
        for _ in 0..=by_rkey.len().min(65_536) {
            let candidate = self.next_rkey.fetch_add(1, Ordering::Relaxed);
            if candidate != 0 && !by_rkey.contains_key(&candidate) {
                rkey = candidate;
                break;
            }
        }
        if rkey == 0 {
            return Err(RdmaError::PoolExhausted);
        }
        let backing = MrBacking {
            addr: base,
            len,
            lkey,
            rkey,
            rail_index,
            mem_kind,
        };
        let slot = Arc::new(MrSlotGuard {
            inner: RwLock::new(Some(backing)),
        });
        by_rkey.insert(rkey, slot.clone());
        by_lkey.insert(lkey, slot.clone());

        Ok(Arc::new(TcpRmaRegisteredMr {
            registry: self.clone(),
            slot,
            backing,
            deregistered: parking_lot::Mutex::new(false),
        }))
    }

    fn deregister(&self, lkey: u32, rkey: u64, slot: &MrSlotGuard) {
        self.by_lkey.write().remove(&lkey);
        self.by_rkey.write().remove(&rkey);
        *slot.inner.write() = None;
    }

    fn validate_range(
        backing: &MrBacking,
        expected_rail: u32,
        addr: u64,
        len: usize,
    ) -> RdmaResult<usize> {
        if backing.rail_index != expected_rail {
            return Err(RdmaError::InvalidToken(format!(
                "key belongs to rail {}, cannot be used on rail {}",
                backing.rail_index, expected_rail
            )));
        }
        let target = usize::try_from(addr)
            .map_err(|_| RdmaError::InvalidToken("address exceeds usize".to_string()))?;
        let end = target
            .checked_add(len)
            .ok_or_else(|| RdmaError::InvalidToken("address + len overflow".to_string()))?;
        let backing_end = backing.addr + backing.len;
        if target < backing.addr || end > backing_end {
            return Err(RdmaError::InvalidToken(format!(
                "slice [0x{target:x}..0x{end:x}) outside registered MR [0x{:x}..0x{backing_end:x})",
                backing.addr
            )));
        }
        Ok(target)
    }

    fn validate_local_range(
        &self,
        rail_index: u32,
        lkey: u32,
        addr: u64,
        len: usize,
    ) -> RdmaResult<()> {
        let slot = self
            .by_lkey
            .read()
            .get(&lkey)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidToken(format!("unknown local lkey {lkey}")))?;
        let guard = slot.inner.read();
        let backing = guard
            .as_ref()
            .ok_or_else(|| RdmaError::InvalidToken(format!("deregistered local lkey {lkey}")))?;
        Self::validate_range(backing, rail_index, addr, len)?;
        Ok(())
    }

    fn copy_from_local_into(
        &self,
        rail_index: u32,
        lkey: u32,
        addr: u64,
        len: usize,
        dst: &mut Vec<u8>,
    ) -> RdmaResult<()> {
        let slot = self
            .by_lkey
            .read()
            .get(&lkey)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidToken(format!("unknown local lkey {lkey}")))?;
        let guard = slot.inner.read();
        let backing = guard
            .as_ref()
            .ok_or_else(|| RdmaError::InvalidToken(format!("deregistered local lkey {lkey}")))?;
        Self::append_backing_bytes(backing, rail_index, addr, len, dst)
    }

    fn write_to_local(&self, rail_index: u32, lkey: u32, addr: u64, data: &[u8]) -> RdmaResult<()> {
        let slot = self
            .by_lkey
            .read()
            .get(&lkey)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidToken(format!("unknown local lkey {lkey}")))?;
        let guard = slot.inner.read();
        let backing = guard
            .as_ref()
            .ok_or_else(|| RdmaError::InvalidToken(format!("deregistered local lkey {lkey}")))?;
        let ptr_addr = Self::validate_range(backing, rail_index, addr, data.len())?;
        if data.is_empty() {
            return Ok(());
        }
        let _stripe_guards = Self::lock_stripes_write(backing.mem_kind, ptr_addr, data.len());
        // SAFETY: `_stripe_guards` gives exclusive access across all overlapping MRs and shm
        // aliases while `guard` prevents concurrent deregistration.
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr_addr as *mut u8, data.len());
        }
        Ok(())
    }

    fn read_from_remote_into(
        &self,
        rail_index: u32,
        rkey: u64,
        addr: u64,
        len: usize,
        dst: &mut Vec<u8>,
    ) -> RdmaResult<()> {
        let slot = self
            .by_rkey
            .read()
            .get(&rkey)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidToken(format!("unknown remote rkey {rkey}")))?;
        let guard = slot.inner.read();
        let backing = guard
            .as_ref()
            .ok_or_else(|| RdmaError::InvalidToken(format!("deregistered remote rkey {rkey}")))?;
        Self::append_backing_bytes(backing, rail_index, addr, len, dst)
    }

    fn append_backing_bytes(
        backing: &MrBacking,
        rail_index: u32,
        addr: u64,
        len: usize,
        dst: &mut Vec<u8>,
    ) -> RdmaResult<()> {
        let ptr_addr = Self::validate_range(backing, rail_index, addr, len)?;
        if len == 0 {
            return Ok(());
        }
        let _stripe_guards = Self::lock_stripes_read(backing.mem_kind, ptr_addr, len);
        // SAFETY: `backing` covers `[ptr_addr, ptr_addr + len)`, slot read lock prevents
        // deregister, and `_stripe_guards` prevents concurrent DMA writes to any overlapping alias.
        let slice = unsafe { std::slice::from_raw_parts(ptr_addr as *const u8, len) };
        dst.extend_from_slice(slice);
        Ok(())
    }

    fn write_to_remote(
        &self,
        rail_index: u32,
        rkey: u64,
        addr: u64,
        data: &[u8],
    ) -> RdmaResult<()> {
        let slot = self
            .by_rkey
            .read()
            .get(&rkey)
            .cloned()
            .ok_or_else(|| RdmaError::InvalidToken(format!("unknown remote rkey {rkey}")))?;
        let guard = slot.inner.read();
        let backing = guard
            .as_ref()
            .ok_or_else(|| RdmaError::InvalidToken(format!("deregistered remote rkey {rkey}")))?;
        let ptr_addr = Self::validate_range(backing, rail_index, addr, data.len())?;
        if data.is_empty() {
            return Ok(());
        }
        let _stripe_guards = Self::lock_stripes_write(backing.mem_kind, ptr_addr, data.len());
        // SAFETY: `_stripe_guards` gives exclusive page-level access across all overlapping MRs
        // while `guard` prevents concurrent deregistration.
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr_addr as *mut u8, data.len());
        }
        Ok(())
    }
}

struct TcpRmaRegisteredMr {
    registry: Arc<MrRegistry>,
    slot: Arc<MrSlotGuard>,
    backing: MrBacking,
    deregistered: parking_lot::Mutex<bool>,
}

impl RegisteredMr for TcpRmaRegisteredMr {
    fn rail_index(&self) -> u32 {
        self.backing.rail_index
    }

    fn addr(&self) -> u64 {
        self.backing.addr as u64
    }

    fn len(&self) -> usize {
        self.backing.len
    }

    fn lkey(&self) -> u32 {
        self.backing.lkey
    }

    fn rkey(&self) -> u64 {
        self.backing.rkey
    }

    fn mem_kind(&self) -> MemKind {
        self.backing.mem_kind
    }

    fn try_deregister(&self) -> RdmaResult<()> {
        let mut done = self.deregistered.lock();
        if !*done {
            self.registry
                .deregister(self.backing.lkey, self.backing.rkey, &self.slot);
            *done = true;
        }
        Ok(())
    }
}

impl Drop for TcpRmaRegisteredMr {
    fn drop(&mut self) {
        let _ = self.try_deregister();
    }
}

/// Pure-Rust TCP simulation backend supporting `contract_suite` and integration tests
/// without requiring kernel RDMA drivers or `libibverbs.so.1`.
pub struct TcpRmaBackend {
    name: String,
    bind_ip: IpAddr,
    advertise_ip: IpAddr,
    rails: Vec<RailInfo>,
    registry: Arc<MrRegistry>,
    next_endpoint_id: AtomicU64,
    next_endpoint_idx: AtomicU32,
    next_nonce: AtomicU64,
    fault_hook: Arc<TcpRmaFaultHook>,
}

impl TcpRmaBackend {
    /// Creates a loopback `TcpRmaBackend` suitable for unit tests and local contract suites.
    pub fn loopback(name: impl Into<String>) -> Self {
        Self::new(
            name,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            1,
        )
    }

    /// Creates a `TcpRmaBackend` binding `bind_ip` and advertising `advertise_ip` across `num_rails`.
    pub fn new(
        name: impl Into<String>,
        bind_ip: IpAddr,
        advertise_ip: IpAddr,
        num_rails: u32,
    ) -> Self {
        let count = num_rails.max(1);
        let mut rails = Vec::with_capacity(count as usize);
        for idx in 0..count {
            let gid = ip_to_gid(advertise_ip);
            rails.push(RailInfo {
                rail_index: idx,
                device_name: format!("tcp-rma-{idx}"),
                port_num: 1,
                gid_index: 0,
                gid,
                lid: 0,
                active_mtu_bytes: 4096,
                active_mtu_enum: IBV_MTU_4096,
                active_speed_gbps: 100,
                max_mr_size: u64::MAX / 2,
                numa_node: Some(0),
                local_ip: Some(advertise_ip),
                roce_v2: false,
            });
        }
        let seed = next_backend_seed();
        Self {
            name: name.into(),
            bind_ip,
            advertise_ip,
            rails,
            registry: Arc::new(MrRegistry::new()),
            next_endpoint_id: AtomicU64::new(1),
            next_endpoint_idx: AtomicU32::new(1),
            next_nonce: AtomicU64::new(seed),
            fault_hook: Arc::new(TcpRmaFaultHook::default()),
        }
    }

    /// Returns the shared fault-injection switch attached to endpoints created by this backend.
    pub fn fault_hook(&self) -> Arc<TcpRmaFaultHook> {
        self.fault_hook.clone()
    }

    fn rail_exists(&self, rail_index: u32) -> RdmaResult<()> {
        if self.rails.iter().any(|r| r.rail_index == rail_index) {
            Ok(())
        } else {
            Err(RdmaError::NoDevice(format!(
                "tcp-rma rail_index {rail_index} does not exist"
            )))
        }
    }
}

impl RdmaBackend for TcpRmaBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::TcpRma
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn rails(&self) -> &[RailInfo] {
        &self.rails
    }

    fn probe(&self) -> RdmaResult<BackendProbeReport> {
        Ok(BackendProbeReport {
            kind: BackendKind::TcpRma,
            library_loaded: true,
            memlock_limit_bytes: None,
            hugepages_total: None,
            hugepages_free: None,
            rails: self.rails.clone(),
        })
    }

    unsafe fn register_mr(
        &self,
        rail_index: u32,
        addr: *mut u8,
        len: usize,
        mem_kind: MemKind,
    ) -> RdmaResult<Arc<dyn RegisteredMr>> {
        self.rail_exists(rail_index)?;
        if let MemKind::DeviceDmabuf { .. } = mem_kind {
            return Err(RdmaError::NoDevice(
                "tcp-rma does not support DeviceDmabuf memory regions".to_string(),
            ));
        }
        self.registry.register(rail_index, addr, len, mem_kind)
    }

    fn prepare_endpoint(
        &self,
        rail_index: u32,
        side: EndpointSide,
    ) -> RdmaResult<Box<dyn RdmaPendingEndpoint>> {
        self.rail_exists(rail_index)?;
        let endpoint_id = self.next_endpoint_id.fetch_add(1, Ordering::Relaxed);
        let endpoint_idx = (self.next_endpoint_idx.fetch_add(1, Ordering::Relaxed)) & 0x00ff_ffff;
        let endpoint_nonce = self.next_nonce.fetch_add(1, Ordering::Relaxed);

        let (std_listener, advertised_addr) = match side {
            EndpointSide::Responder => {
                let listener = std::net::TcpListener::bind((self.bind_ip, 0))
                    .map_err(|e| bootstrap_io_err("responder bind failed", e))?;
                listener
                    .set_nonblocking(true)
                    .map_err(|e| bootstrap_io_err("responder set_nonblocking failed", e))?;
                let bound = listener
                    .local_addr()
                    .map_err(|e| bootstrap_io_err("responder local_addr failed", e))?;
                let advertised = SocketAddr::new(self.advertise_ip, bound.port());
                (Some(listener), advertised)
            }
            EndpointSide::Initiator => (None, SocketAddr::from(([0, 0, 0, 0], 0))),
        };

        let local_handshake = TcpRmaHandshake {
            listen_addr: advertised_addr,
            rail_index,
            endpoint_nonce,
        }
        .encode()?;

        Ok(Box::new(TcpRmaPendingEndpoint {
            endpoint_id,
            endpoint_idx,
            rail_index,
            endpoint_nonce,
            bind_ip: self.bind_ip,
            side,
            local_handshake,
            std_listener,
            registry: self.registry.clone(),
            fault_hook: self.fault_hook.clone(),
        }))
    }
}

struct TcpRmaPendingEndpoint {
    endpoint_id: u64,
    endpoint_idx: u32,
    rail_index: u32,
    endpoint_nonce: u64,
    bind_ip: IpAddr,
    side: EndpointSide,
    local_handshake: Vec<u8>,
    std_listener: Option<std::net::TcpListener>,
    registry: Arc<MrRegistry>,
    fault_hook: Arc<TcpRmaFaultHook>,
}

impl RdmaPendingEndpoint for TcpRmaPendingEndpoint {
    fn rail_index(&self) -> u32 {
        self.rail_index
    }

    fn local_handshake(&self) -> &[u8] {
        &self.local_handshake
    }

    fn activate(
        self: Box<Self>,
        peer_handshake: &[u8],
    ) -> ControlFuture<'static, RdmaResult<Arc<dyn RdmaEndpoint>>> {
        let peer_decoded = TcpRmaHandshake::decode(peer_handshake);
        Box::pin(async move {
            let peer = peer_decoded?;
            if peer.rail_index != self.rail_index {
                return Err(RdmaError::HandshakeRejected(format!(
                    "tcp-rma rail_index mismatch: local {}, peer {}",
                    self.rail_index, peer.rail_index
                )));
            }
            match self.side {
                EndpointSide::Initiator => {
                    if peer.listen_addr.port() == 0 {
                        return Err(RdmaError::HandshakeRejected(
                            "peer tcp-rma listen port is 0".to_string(),
                        ));
                    }
                    let timeout_ms = self.fault_hook.bootstrap_timeout_ms.load(Ordering::Acquire);
                    let bind_ip = self.bind_ip;
                    let stream = tokio::time::timeout(Duration::from_millis(timeout_ms), async {
                        let socket = match peer.listen_addr {
                            SocketAddr::V4(_) => {
                                if !bind_ip.is_ipv4() && !bind_ip.is_unspecified() {
                                    return Err(RdmaError::HandshakeRejected(format!(
                                        "configured bind_ip {bind_ip} cannot connect to IPv4 peer {}",
                                        peer.listen_addr
                                    )));
                                }
                                let sock = TcpSocket::new_v4()
                                    .map_err(|e| bootstrap_io_err("initiator socket failed", e))?;
                                if bind_ip.is_ipv4() {
                                    sock.bind(SocketAddr::new(bind_ip, 0)).map_err(|e| {
                                        bootstrap_io_err("initiator bind failed", e)
                                    })?;
                                }
                                sock
                            }
                            SocketAddr::V6(_) => {
                                if !bind_ip.is_ipv6() && !bind_ip.is_unspecified() {
                                    return Err(RdmaError::HandshakeRejected(format!(
                                        "configured bind_ip {bind_ip} cannot connect to IPv6 peer {}",
                                        peer.listen_addr
                                    )));
                                }
                                let sock = TcpSocket::new_v6()
                                    .map_err(|e| bootstrap_io_err("initiator socket failed", e))?;
                                if bind_ip.is_ipv6() {
                                    sock.bind(SocketAddr::new(bind_ip, 0)).map_err(|e| {
                                        bootstrap_io_err("initiator bind failed", e)
                                    })?;
                                }
                                sock
                            }
                        };
                        let mut stream = socket
                            .connect(peer.listen_addr)
                            .await
                            .map_err(|e| bootstrap_io_err("initiator connect failed", e))?;
                        let _ = stream.set_nodelay(true);
                        send_hello(&mut stream, self.endpoint_nonce, peer.endpoint_nonce).await?;
                        recv_hello_ack(&mut stream, peer.endpoint_nonce).await?;
                        Ok::<TcpStream, RdmaError>(stream)
                    })
                    .await
                    .map_err(|_| {
                        RdmaError::HandshakeRejected(
                            "initiator bootstrap connect/hello timed out".to_string(),
                        )
                    })??;
                    Ok(TcpRmaEndpoint::start_with_stream(
                        self.endpoint_id,
                        self.endpoint_idx,
                        self.rail_index,
                        self.local_handshake,
                        self.registry,
                        self.fault_hook,
                        stream,
                    ) as Arc<dyn RdmaEndpoint>)
                }
                EndpointSide::Responder => {
                    if peer.listen_addr.port() != 0 {
                        return Err(RdmaError::HandshakeRejected(
                            "responder cannot connect to another responder (non-zero listen port)"
                                .to_string(),
                        ));
                    }
                    let std_listener = self.std_listener.ok_or_else(|| {
                        RdmaError::HandshakeRejected("missing responder listener".to_string())
                    })?;
                    let listener = TcpListener::from_std(std_listener)
                        .map_err(|e| bootstrap_io_err("responder listener setup failed", e))?;
                    Ok(TcpRmaEndpoint::start_with_listener(
                        self.endpoint_id,
                        self.endpoint_idx,
                        self.rail_index,
                        self.local_handshake,
                        self.registry,
                        self.fault_hook,
                        listener,
                        self.endpoint_nonce,
                        peer.endpoint_nonce,
                    ) as Arc<dyn RdmaEndpoint>)
                }
            }
        })
    }
}

enum OutboundReq {
    Write { wr_id: u64, req: RdmaWriteReq },
    Read { wr_id: u64, req: RdmaReadReq },
    Shutdown,
}

enum OutboundResp {
    RawFrame {
        bytes: Vec<u8>,
        _permit: Option<OwnedSemaphorePermit>,
    },
    /// Flush queued outbound responses before exiting cleanly on terminal protocol errors.
    FlushAndShutdown,
}

enum WakerBatch {
    Empty,
    One(Waker),
    Many(Vec<Waker>),
}

impl WakerBatch {
    fn wake_all(self) {
        match self {
            Self::Empty => {}
            Self::One(w) => w.wake(),
            Self::Many(ws) => {
                for w in ws {
                    w.wake();
                }
            }
        }
    }
}

#[derive(Default)]
struct WaiterMap {
    next_id: u64,
    primary: Option<(u64, Waker)>,
    overflow: VecDeque<(u64, Waker)>,
}

impl WaiterMap {
    fn needs_waker(&self, slot: Option<u64>, waker: &Waker) -> bool {
        if let Some(id) = slot {
            if let Some((pid, existing)) = self.primary.as_ref() {
                if *pid == id {
                    return !existing.will_wake(waker);
                }
            }
            if let Some((_, existing)) = self.overflow.iter().find(|(wid, _)| *wid == id) {
                return !existing.will_wake(waker);
            }
        }
        true
    }

    fn register_cloned(&mut self, slot: &mut Option<u64>, cloned: Waker) -> Option<Waker> {
        if let Some(id) = *slot {
            if let Some((pid, existing)) = self.primary.as_mut() {
                if *pid == id {
                    return Some(std::mem::replace(existing, cloned));
                }
            }
            if let Some((_, existing)) = self.overflow.iter_mut().find(|(wid, _)| *wid == id) {
                return Some(std::mem::replace(existing, cloned));
            }
        }
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let id = self.next_id;
        if self.primary.is_none() && self.overflow.is_empty() {
            self.primary = Some((id, cloned));
        } else {
            self.overflow.push_back((id, cloned));
        }
        *slot = Some(id);
        None
    }

    fn take(&mut self, slot: &mut Option<u64>) -> Option<Waker> {
        slot.take().and_then(|id| self.remove(id))
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        if let Some((pid, _)) = self.primary.as_ref() {
            if *pid == id {
                let removed = self.primary.take().map(|(_, w)| w);
                self.primary = self.overflow.pop_front();
                return removed;
            }
        }
        if let Some(pos) = self.overflow.iter().position(|(wid, _)| *wid == id) {
            return self.overflow.remove(pos).map(|(_, w)| w);
        }
        None
    }

    fn drain_wakers(&mut self) -> WakerBatch {
        if self.overflow.is_empty() {
            match self.primary.take() {
                Some((_, w)) => WakerBatch::One(w),
                None => WakerBatch::Empty,
            }
        } else {
            let mut out =
                Vec::with_capacity(self.overflow.len() + usize::from(self.primary.is_some()));
            if let Some((_, w)) = self.primary.take() {
                out.push(w);
            }
            out.extend(self.overflow.drain(..).map(|(_, w)| w));
            WakerBatch::Many(out)
        }
    }

    /// Pops the oldest waiting receiver `(id, waker)` in strict FIFO order without allocating so
    /// each incoming immediate event wakes and reserves exclusively for that receiver.
    fn pop_one_waiter(&mut self) -> Option<(u64, Waker)> {
        if let Some(pair) = self.primary.take() {
            self.primary = self.overflow.pop_front();
            return Some(pair);
        }
        self.overflow.pop_front()
    }
}

#[derive(Clone, Copy)]
struct QueuedImm {
    arrival_seq: u64,
    event: ImmEvent,
}

#[derive(Default)]
struct RecvImmState {
    posted_credits: usize,
    next_arrival_seq: u64,
    /// Events directly reserved for the exact parked waiter popped by `push_imm_or_rnr`.
    pinned: HashMap<u64, QueuedImm>,
    /// Unpinned events awaiting consumption, ordered strictly by `arrival_seq`.
    unpinned_events: BTreeMap<u64, ImmEvent>,
    /// Waiters popped and woken on cancellation handoff (FIFO wake order).
    handoff_waiters: VecDeque<u64>,
    waiters: WaiterMap,
    terminal_err: Option<RdmaError>,
}

impl RecvImmState {
    fn is_waiter_queue_empty(&self) -> bool {
        self.waiters.primary.is_none() && self.waiters.overflow.is_empty()
    }

    fn take_unpinned_at(&mut self, index: usize) -> Option<ImmEvent> {
        let key = *self.unpinned_events.keys().nth(index)?;
        self.unpinned_events.remove(&key)
    }
}

#[derive(Default)]
struct DrainState {
    drained: bool,
    waiters: WaiterMap,
}

struct ReadTarget {
    lkey: u32,
    local_addr: u64,
    len: usize,
}

struct InflightOp {
    sending: bool,
    sent: bool,
    kind: InflightOpKind,
}

enum InflightOpKind {
    Write,
    Read(ReadTarget),
}

struct TcpRmaEndpointInner {
    id: u64,
    endpoint_idx: u32,
    rail_index: u32,
    generation_tag: u16,
    local_handshake: Vec<u8>,
    registry: Arc<MrRegistry>,
    fault_hook: Arc<TcpRmaFaultHook>,
    waiters: Arc<WaiterTable>,
    inflight_ops: Mutex<HashMap<u64, InflightOp>>,
    recv_imm: Mutex<RecvImmState>,
    outbound_tx: mpsc::UnboundedSender<OutboundReq>,
    resp_tx: mpsc::UnboundedSender<OutboundResp>,
    /// Serializes submission admission (`post_write` / `post_read`) against `finish_drain`.
    submit_gate: RwLock<bool>,
    alive: AtomicBool,
    draining: AtomicBool,
    terminal_err: Mutex<Option<RdmaError>>,
    drain_tx: watch::Sender<bool>,
    drain_rx: watch::Receiver<bool>,
    drain_state: Mutex<DrainState>,
}

impl TcpRmaEndpointInner {
    fn close_admission_only(&self, err: Option<RdmaError>) {
        {
            let mut open = self.submit_gate.write();
            *open = false;
            self.alive.store(false, Ordering::Release);
        }
        if let Some(reason) = err {
            let mut slot = self.terminal_err.lock();
            if slot.is_none() {
                *slot = Some(reason);
            }
        }
    }

    fn trigger_drain_with_error(&self, err: Option<RdmaError>) {
        self.close_admission_only(err);
        if !self.draining.swap(true, Ordering::AcqRel) {
            let _ = self.drain_tx.send(true);
            let _ = self.outbound_tx.send(OutboundReq::Shutdown);
        }
    }
}

impl DrainTrigger for TcpRmaEndpointInner {
    fn trigger_drain_and_close(&self) {
        self.trigger_drain_with_error(None);
    }
}

impl TcpRmaEndpointInner {
    fn finish_drain(&self, reason: RdmaError) {
        // Close admission under `submit_gate`, then release it before invoking waiter callbacks
        // so reentrant wakers never deadlock acquiring the gate.
        let op_wakers = {
            let mut open = self.submit_gate.write();
            *open = false;
            self.alive.store(false, Ordering::Release);
            self.draining.store(true, Ordering::Release);
            self.inflight_ops.lock().clear();
            self.waiters.fail_all_pending_deferred(&reason)
        };
        for w in op_wakers {
            w.wake();
        }

        let recv_wakers = {
            let mut recv = self.recv_imm.lock();
            if recv.terminal_err.is_none() {
                recv.terminal_err = Some(reason.clone_summary());
            }
            recv.waiters.drain_wakers()
        };
        recv_wakers.wake_all();

        let drain_wakers = {
            let mut ds = self.drain_state.lock();
            ds.drained = true;
            ds.waiters.drain_wakers()
        };
        drain_wakers.wake_all();
    }

    fn push_imm_or_rnr(&self, seq_id: u32) -> Result<(), String> {
        let waker = {
            let mut recv = self.recv_imm.lock();
            if recv.posted_credits == 0 {
                return Err("no pre-posted RECV WQE available (RNR)".to_string());
            }
            recv.posted_credits -= 1;
            let arrival_seq = recv.next_arrival_seq;
            recv.next_arrival_seq = recv.next_arrival_seq.wrapping_add(1);
            let item = QueuedImm {
                arrival_seq,
                event: ImmEvent { seq_id },
            };
            if let Some((wid, waker)) = recv.waiters.pop_one_waiter() {
                recv.pinned.insert(wid, item);
                Some(waker)
            } else {
                recv.unpinned_events.insert(item.arrival_seq, item.event);
                None
            }
        };
        if let Some(w) = waker {
            w.wake();
        }
        Ok(())
    }
}

struct DriverCleanupGuard {
    inner: Arc<TcpRmaEndpointInner>,
    finished: bool,
}

impl Drop for DriverCleanupGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.inner.finish_drain(RdmaError::Cancelled);
        }
    }
}

struct TcpRmaEndpoint {
    inner: Arc<TcpRmaEndpointInner>,
}

impl Drop for TcpRmaEndpoint {
    fn drop(&mut self) {
        // Background tasks hold `Arc<TcpRmaEndpointInner>`, so dropping the last public
        // `Arc<TcpRmaEndpoint>` automatically initiates non-blocking shutdown.
        self.inner.trigger_drain_and_close();
    }
}

impl TcpRmaEndpoint {
    fn new_inner(
        id: u64,
        endpoint_idx: u32,
        rail_index: u32,
        local_handshake: Vec<u8>,
        registry: Arc<MrRegistry>,
        fault_hook: Arc<TcpRmaFaultHook>,
    ) -> (
        Arc<TcpRmaEndpointInner>,
        mpsc::UnboundedReceiver<OutboundReq>,
        mpsc::UnboundedReceiver<OutboundResp>,
    ) {
        let (outbound_tx, outbound_rx) = mpsc::unbounded_channel();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel();
        let (drain_tx, drain_rx) = watch::channel(false);
        let inner = Arc::new(TcpRmaEndpointInner {
            id,
            endpoint_idx,
            rail_index,
            generation_tag: 1,
            local_handshake,
            registry,
            fault_hook,
            waiters: WaiterTable::new(1024),
            inflight_ops: Mutex::new(HashMap::new()),
            recv_imm: Mutex::new(RecvImmState::default()),
            outbound_tx,
            resp_tx,
            submit_gate: RwLock::new(true),
            alive: AtomicBool::new(true),
            draining: AtomicBool::new(false),
            terminal_err: Mutex::new(None),
            drain_tx,
            drain_rx,
            drain_state: Mutex::new(DrainState::default()),
        });
        (inner, outbound_rx, resp_rx)
    }

    fn start_with_stream(
        id: u64,
        endpoint_idx: u32,
        rail_index: u32,
        local_handshake: Vec<u8>,
        registry: Arc<MrRegistry>,
        fault_hook: Arc<TcpRmaFaultHook>,
        stream: TcpStream,
    ) -> Arc<Self> {
        let (inner, outbound_rx, resp_rx) = Self::new_inner(
            id,
            endpoint_idx,
            rail_index,
            local_handshake,
            registry,
            fault_hook,
        );
        let driver_inner = inner.clone();
        // Arm cleanup before spawning so unpolled tasks dropped on runtime shutdown still drain.
        let guard = DriverCleanupGuard {
            inner: driver_inner.clone(),
            finished: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
            run_stream_driver(driver_inner, stream, outbound_rx, resp_rx).await;
            guard.finished = true;
        });
        Arc::new(Self { inner })
    }

    #[allow(clippy::too_many_arguments)]
    fn start_with_listener(
        id: u64,
        endpoint_idx: u32,
        rail_index: u32,
        local_handshake: Vec<u8>,
        registry: Arc<MrRegistry>,
        fault_hook: Arc<TcpRmaFaultHook>,
        listener: TcpListener,
        local_nonce: u64,
        expected_peer_nonce: u64,
    ) -> Arc<Self> {
        let (inner, outbound_rx, resp_rx) = Self::new_inner(
            id,
            endpoint_idx,
            rail_index,
            local_handshake,
            registry,
            fault_hook,
        );
        let driver_inner = inner.clone();
        // Arm cleanup before spawning so unpolled tasks dropped on runtime shutdown still drain.
        let guard = DriverCleanupGuard {
            inner: driver_inner.clone(),
            finished: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
            let mut drain_rx = driver_inner.drain_rx.clone();
            let timeout_ms = driver_inner
                .fault_hook
                .bootstrap_timeout_ms
                .load(Ordering::Acquire);
            let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
            let accepted = tokio::select! {
                biased;
                _ = drain_rx.wait_for(|v| *v) => {
                    driver_inner.finish_drain(RdmaError::Cancelled);
                    guard.finished = true;
                    return;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    driver_inner.finish_drain(RdmaError::HandshakeRejected(
                        "responder bootstrap accept timed out".to_string(),
                    ));
                    guard.finished = true;
                    return;
                }
                res = listener.accept() => res,
            };
            let (mut stream, _) = match accepted {
                Ok(pair) => pair,
                Err(e) => {
                    driver_inner.finish_drain(bootstrap_io_err("responder accept failed", e));
                    guard.finished = true;
                    return;
                }
            };
            drop(listener);
            let _ = stream.set_nodelay(true);
            let hello_res = tokio::select! {
                biased;
                _ = drain_rx.wait_for(|v| *v) => Err(RdmaError::Cancelled),
                _ = tokio::time::sleep_until(deadline) => Err(RdmaError::HandshakeRejected(
                    "responder bootstrap hello timed out".to_string(),
                )),
                res = async {
                    recv_hello(&mut stream, expected_peer_nonce, local_nonce).await?;
                    send_hello_ack(&mut stream, local_nonce).await
                } => res,
            };
            match hello_res {
                Ok(()) => run_stream_driver(driver_inner, stream, outbound_rx, resp_rx).await,
                Err(err) => driver_inner.finish_drain(err),
            }
            guard.finished = true;
        });
        Arc::new(Self { inner })
    }
}

// SAFETY: `TcpRmaEndpoint` resolves `post_read`/`post_write` `Ok(())` only after payload
// memory copies finish, and resolves `poll_drained_waiter` `Poll::Ready(())` only after the
// connection driver task has closed the socket and ceased touching any registered buffers.
unsafe impl RdmaEndpoint for TcpRmaEndpoint {
    fn id(&self) -> u64 {
        self.inner.id
    }

    fn endpoint_idx(&self) -> u32 {
        self.inner.endpoint_idx
    }

    fn rail_index(&self) -> u32 {
        self.inner.rail_index
    }

    fn generation_tag(&self) -> u16 {
        self.inner.generation_tag
    }

    fn is_alive(&self) -> bool {
        self.inner.alive.load(Ordering::Acquire) && !self.inner.draining.load(Ordering::Acquire)
    }

    fn local_handshake(&self) -> &[u8] {
        &self.inner.local_handshake
    }

    unsafe fn post_write(&self, req: RdmaWriteReq) -> CompletionFuture {
        if (req.len as usize) > MAX_TCP_RMA_WRITE_PAYLOAD {
            return CompletionFuture::ready(Err(RdmaError::InvalidToken(format!(
                "write length {} exceeds tcp-rma frame limit {}",
                req.len, MAX_TCP_RMA_WRITE_PAYLOAD
            ))));
        }
        if self
            .inner
            .fault_hook
            .fail_next_write_fatal
            .swap(false, Ordering::AcqRel)
        {
            let fatal = RdmaError::QpFatal("injected IBV_WC_RETRY_EXC_ERR on write".to_string());
            self.inner
                .trigger_drain_with_error(Some(fatal.clone_summary()));
            return CompletionFuture::ready(Err(fatal));
        }
        let gate = self.inner.submit_gate.read();
        if !*gate || !self.is_alive() {
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "endpoint is closed or draining".to_string(),
            )));
        }
        if let Err(err) = self.inner.registry.validate_local_range(
            self.inner.rail_index,
            req.local_lkey,
            req.local_addr,
            req.len as usize,
        ) {
            return CompletionFuture::ready(Err(err));
        }
        let wr_id = match self.inner.waiters.allocate(self.inner.endpoint_idx) {
            Ok(id) => id,
            Err(e) => {
                if e.is_qp_fatal() {
                    drop(gate);
                    self.inner.trigger_drain_with_error(Some(e.clone_summary()));
                }
                return CompletionFuture::ready(Err(e));
            }
        };
        self.inner.inflight_ops.lock().insert(
            wr_id,
            InflightOp {
                sending: false,
                sent: false,
                kind: InflightOpKind::Write,
            },
        );
        let trigger: Arc<dyn DrainTrigger> = self.inner.clone();
        if self
            .inner
            .outbound_tx
            .send(OutboundReq::Write { wr_id, req })
            .is_err()
        {
            self.inner.inflight_ops.lock().remove(&wr_id);
            self.inner.waiters.abandon_allocated(wr_id);
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "outbound transport channel closed".to_string(),
            )));
        }
        CompletionFuture::pending(self.inner.waiters.clone(), wr_id, Some(trigger))
    }

    unsafe fn post_read(&self, req: RdmaReadReq) -> CompletionFuture {
        if (req.len as usize) > MAX_TCP_RMA_READ_PAYLOAD {
            return CompletionFuture::ready(Err(RdmaError::InvalidToken(format!(
                "read length {} exceeds tcp-rma frame limit {}",
                req.len, MAX_TCP_RMA_READ_PAYLOAD
            ))));
        }
        if self
            .inner
            .fault_hook
            .fail_next_read_fatal
            .swap(false, Ordering::AcqRel)
        {
            let fatal = RdmaError::QpFatal("injected IBV_WC_RETRY_EXC_ERR on read".to_string());
            self.inner
                .trigger_drain_with_error(Some(fatal.clone_summary()));
            return CompletionFuture::ready(Err(fatal));
        }
        let gate = self.inner.submit_gate.read();
        if !*gate || !self.is_alive() {
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "endpoint is closed or draining".to_string(),
            )));
        }
        if let Err(err) = self.inner.registry.validate_local_range(
            self.inner.rail_index,
            req.local_lkey,
            req.local_addr,
            req.len as usize,
        ) {
            return CompletionFuture::ready(Err(err));
        }
        let wr_id = match self.inner.waiters.allocate(self.inner.endpoint_idx) {
            Ok(id) => id,
            Err(e) => {
                if e.is_qp_fatal() {
                    drop(gate);
                    self.inner.trigger_drain_with_error(Some(e.clone_summary()));
                }
                return CompletionFuture::ready(Err(e));
            }
        };
        self.inner.inflight_ops.lock().insert(
            wr_id,
            InflightOp {
                sending: false,
                sent: false,
                kind: InflightOpKind::Read(ReadTarget {
                    lkey: req.local_lkey,
                    local_addr: req.local_addr,
                    len: req.len as usize,
                }),
            },
        );
        let trigger: Arc<dyn DrainTrigger> = self.inner.clone();
        if self
            .inner
            .outbound_tx
            .send(OutboundReq::Read { wr_id, req })
            .is_err()
        {
            self.inner.inflight_ops.lock().remove(&wr_id);
            self.inner.waiters.abandon_allocated(wr_id);
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "outbound transport channel closed".to_string(),
            )));
        }
        CompletionFuture::pending(self.inner.waiters.clone(), wr_id, Some(trigger))
    }

    fn post_recv_imm(&self, count: usize) -> RdmaResult<()> {
        if !self.is_alive() {
            return Err(RdmaError::QpFatal(
                "cannot post RECV WQE on closed endpoint".to_string(),
            ));
        }
        let mut recv = self.inner.recv_imm.lock();
        recv.posted_credits = recv.posted_credits.saturating_add(count);
        Ok(())
    }

    fn poll_recv_imm_waiter(
        &self,
        waiter_id: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<RdmaResult<ImmEvent>> {
        let mut cloned_waker: Option<Waker> = None;
        loop {
            let (poll, dropped_waker) = {
                let mut recv = self.inner.recv_imm.lock();
                if let Some(item) = waiter_id.and_then(|id| recv.pinned.remove(&id)) {
                    let old = recv.waiters.take(waiter_id);
                    (Some(Poll::Ready(Ok(item.event))), old)
                } else if let Some(pos) =
                    waiter_id.and_then(|id| recv.handoff_waiters.iter().position(|&wid| wid == id))
                {
                    recv.handoff_waiters.remove(pos);
                    let ev = recv
                        .take_unpinned_at(pos)
                        .expect("handoff_waiters indices map 1-to-1 to front of unpinned_events");
                    let old = recv.waiters.take(waiter_id);
                    (Some(Poll::Ready(Ok(ev))), old)
                } else if recv.is_waiter_queue_empty()
                    && recv.unpinned_events.len() > recv.handoff_waiters.len()
                {
                    let surplus_idx = recv.handoff_waiters.len();
                    let ev = recv
                        .take_unpinned_at(surplus_idx)
                        .expect("checked unpinned_events has surplus beyond handoff_waiters");
                    let old = recv.waiters.take(waiter_id);
                    (Some(Poll::Ready(Ok(ev))), old)
                } else if let Some(err) = recv.terminal_err.as_ref().map(|e| e.clone_summary()) {
                    let old = recv.waiters.take(waiter_id);
                    (Some(Poll::Ready(Err(err))), old)
                } else if !recv.waiters.needs_waker(*waiter_id, cx.waker()) {
                    (Some(Poll::Pending), None)
                } else if let Some(cw) = cloned_waker.take() {
                    let old = recv.waiters.register_cloned(waiter_id, cw);
                    (Some(Poll::Pending), old)
                } else {
                    (None, None)
                }
            };
            drop(dropped_waker);
            if let Some(ready) = poll {
                drop(cloned_waker);
                return ready;
            }
            cloned_waker = Some(cx.waker().clone());
        }
    }

    fn cancel_recv_imm_waiter(&self, waiter_id: u64) {
        let (old, handoff) = {
            let mut recv = self.inner.recv_imm.lock();
            let old = recv.waiters.remove(waiter_id);
            if let Some(cancelled) = recv.pinned.remove(&waiter_id) {
                recv.unpinned_events
                    .insert(cancelled.arrival_seq, cancelled.event);
            } else if let Some(pos) = recv.handoff_waiters.iter().position(|&w| w == waiter_id) {
                recv.handoff_waiters.remove(pos);
            }
            let handoff = if recv.unpinned_events.len() > recv.handoff_waiters.len() {
                if let Some((next_id, next_waker)) = recv.waiters.pop_one_waiter() {
                    recv.handoff_waiters.push_back(next_id);
                    Some(next_waker)
                } else {
                    None
                }
            } else {
                None
            };
            (old, handoff)
        };
        drop(old);
        if let Some(w) = handoff {
            w.wake();
        }
    }

    fn trigger_drain_and_close(&self) {
        self.inner.trigger_drain_and_close();
    }

    fn poll_drained_waiter(&self, waiter_id: &mut Option<u64>, cx: &mut Context<'_>) -> Poll<()> {
        let mut cloned_waker: Option<Waker> = None;
        loop {
            let (poll, dropped_waker) = {
                let mut ds = self.inner.drain_state.lock();
                if ds.drained {
                    let old = ds.waiters.take(waiter_id);
                    (Some(Poll::Ready(())), old)
                } else if !ds.waiters.needs_waker(*waiter_id, cx.waker()) {
                    (Some(Poll::Pending), None)
                } else if let Some(cw) = cloned_waker.take() {
                    let old = ds.waiters.register_cloned(waiter_id, cw);
                    (Some(Poll::Pending), old)
                } else {
                    (None, None)
                }
            };
            drop(dropped_waker);
            if let Some(ready) = poll {
                drop(cloned_waker);
                return ready;
            }
            cloned_waker = Some(cx.waker().clone());
        }
    }

    fn cancel_drained_waiter(&self, waiter_id: u64) {
        let old = self.inner.drain_state.lock().waiters.remove(waiter_id);
        drop(old);
    }

    fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
        self.inner.clone()
    }
}

fn next_backend_seed() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x =
        ((std::process::id() as u64) << 32) ^ nanos ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn bootstrap_io_err(ctx: &str, err: impl std::fmt::Display) -> RdmaError {
    RdmaError::HandshakeRejected(format!("bootstrap io failure ({ctx}): {err}"))
}

async fn send_hello(
    stream: &mut TcpStream,
    local_nonce: u64,
    expected_peer_nonce: u64,
) -> RdmaResult<()> {
    let mut buf = [0u8; 17];
    buf[0] = MAGIC_HELLO;
    buf[1..9].copy_from_slice(&local_nonce.to_le_bytes());
    buf[9..17].copy_from_slice(&expected_peer_nonce.to_le_bytes());
    stream
        .write_all(&buf)
        .await
        .map_err(|e| bootstrap_io_err("send_hello write failed", e))?;
    stream
        .flush()
        .await
        .map_err(|e| bootstrap_io_err("send_hello flush failed", e))?;
    Ok(())
}

async fn recv_hello(
    stream: &mut TcpStream,
    expected_peer_nonce: u64,
    expected_local_nonce: u64,
) -> RdmaResult<()> {
    let mut buf = [0u8; 17];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| bootstrap_io_err("recv_hello read failed", e))?;
    if buf[0] != MAGIC_HELLO {
        return Err(RdmaError::HandshakeRejected(format!(
            "unexpected tcp-rma hello magic {}",
            buf[0]
        )));
    }
    let peer_nonce = u64::from_le_bytes(buf[1..9].try_into().expect("8-byte peer nonce"));
    let target_nonce = u64::from_le_bytes(buf[9..17].try_into().expect("8-byte target nonce"));
    if peer_nonce != expected_peer_nonce || target_nonce != expected_local_nonce {
        return Err(RdmaError::HandshakeRejected(format!(
            "tcp-rma hello nonce mismatch: expected ({expected_peer_nonce}, {expected_local_nonce}), got ({peer_nonce}, {target_nonce})"
        )));
    }
    Ok(())
}

async fn send_hello_ack(stream: &mut TcpStream, local_nonce: u64) -> RdmaResult<()> {
    let mut buf = [0u8; 9];
    buf[0] = MAGIC_HELLO;
    buf[1..9].copy_from_slice(&local_nonce.to_le_bytes());
    stream
        .write_all(&buf)
        .await
        .map_err(|e| bootstrap_io_err("send_hello_ack write failed", e))?;
    stream
        .flush()
        .await
        .map_err(|e| bootstrap_io_err("send_hello_ack flush failed", e))?;
    Ok(())
}

async fn recv_hello_ack(stream: &mut TcpStream, expected_peer_nonce: u64) -> RdmaResult<()> {
    let mut buf = [0u8; 9];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| bootstrap_io_err("recv_hello_ack read failed", e))?;
    if buf[0] != MAGIC_HELLO {
        return Err(RdmaError::HandshakeRejected(format!(
            "unexpected tcp-rma hello-ack magic {}",
            buf[0]
        )));
    }
    let peer_nonce = u64::from_le_bytes(buf[1..9].try_into().expect("8-byte peer nonce"));
    if peer_nonce != expected_peer_nonce {
        return Err(RdmaError::HandshakeRejected(format!(
            "tcp-rma responder nonce mismatch: expected {expected_peer_nonce}, got {peer_nonce}"
        )));
    }
    Ok(())
}

async fn write_packet(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    frame: &[u8],
) -> RdmaResult<()> {
    let len = u32::try_from(frame.len()).map_err(|_| {
        RdmaError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "frame exceeds u32 length",
        ))
    })?;
    writer.write_all(&len.to_le_bytes()).await?;
    writer.write_all(frame).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_packet(reader: &mut tokio::net::tcp::OwnedReadHalf) -> RdmaResult<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(RdmaError::Io(e)),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(RdmaError::QpFatal(format!(
            "corrupt tcp-rma frame length {len}"
        )));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(Some(buf))
}

fn encode_ack(op_id: u64, status: u8, msg: &str) -> Vec<u8> {
    let msg_bytes = msg.as_bytes();
    let msg_len = msg_bytes.len().min(u16::MAX as usize);
    let mut buf = Vec::with_capacity(12 + msg_len);
    buf.push(OP_ACK);
    buf.extend_from_slice(&op_id.to_le_bytes());
    buf.push(status);
    buf.extend_from_slice(&(msg_len as u16).to_le_bytes());
    buf.extend_from_slice(&msg_bytes[..msg_len]);
    buf
}

fn encode_read_resp(op_id: u64, status: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(READ_RESP_HEADER_BYTES + payload.len());
    buf.push(OP_READ_RESP);
    buf.extend_from_slice(&op_id.to_le_bytes());
    buf.push(status);
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn bounded_lossy_utf8(bytes: &[u8]) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_ERROR_MSG_BYTES)]).into_owned()
}

fn map_status_error(status: u8, msg: String) -> RdmaResult<()> {
    match status {
        STATUS_OK => Ok(()),
        STATUS_INVALID_TOKEN => Err(RdmaError::InvalidToken(msg)),
        _ => Err(RdmaError::QpFatal(msg)),
    }
}

async fn run_stream_driver(
    inner: Arc<TcpRmaEndpointInner>,
    stream: TcpStream,
    mut outbound_rx: mpsc::UnboundedReceiver<OutboundReq>,
    mut resp_rx: mpsc::UnboundedReceiver<OutboundResp>,
) {
    enum RmaInboundOp {
        Write {
            op_id: u64,
            remote_addr: u64,
            rkey: u64,
            has_imm: bool,
            imm_data: u32,
            packet: Vec<u8>,
            _write_permit: OwnedSemaphorePermit,
        },
        Read {
            op_id: u64,
            remote_addr: u64,
            rkey: u64,
            len: usize,
            _read_permit: OwnedSemaphorePermit,
        },
        OverloadFatal {
            op_id: u64,
            is_read: bool,
            reason: String,
        },
    }

    let (mut reader, mut writer) = stream.into_split();
    let (flush_tx, mut flush_rx) = watch::channel::<Option<tokio::time::Instant>>(None);
    let (rma_work_tx, mut rma_work_rx) = mpsc::unbounded_channel::<RmaInboundOp>();
    let read_resp_budget = Arc::new(Semaphore::new(MAX_QUEUED_READ_RESP_BYTES));
    let write_req_budget = Arc::new(Semaphore::new(MAX_QUEUED_INBOUND_WRITE_BYTES));
    let read_req_budget = Arc::new(Semaphore::new(MAX_QUEUED_INBOUND_READ_REQS));

    let writer_inner = inner.clone();
    let mut writer_drain_rx = inner.drain_rx.clone();
    let writer_fut = async move {
        enum OutboundItem {
            Resp(OutboundResp),
            Req(OutboundReq),
        }

        const MAX_RESP_BURST: u8 = 8;
        let mut flushing = false;
        let mut flush_deadline: Option<tokio::time::Instant> = None;
        let mut resp_streak: u8 = 0;
        loop {
            if *writer_drain_rx.borrow_and_update() {
                break;
            }
            if let Some(d) = *flush_rx.borrow_and_update() {
                flushing = true;
                flush_deadline.get_or_insert(d);
            }
            let item = if let Some(deadline) = flush_deadline {
                tokio::select! {
                    biased;
                    _ = writer_drain_rx.wait_for(|v| *v) => break,
                    _ = tokio::time::sleep_until(deadline) => {
                        writer_inner.trigger_drain_with_error(None);
                        break;
                    }
                    maybe_resp = resp_rx.recv() => match maybe_resp {
                        Some(resp) => OutboundItem::Resp(resp),
                        None => break,
                    }
                }
            } else {
                let forced_req = if resp_streak >= MAX_RESP_BURST && !flushing {
                    resp_streak = 0;
                    match outbound_rx.try_recv() {
                        Ok(req) => Some(OutboundItem::Req(req)),
                        Err(mpsc::error::TryRecvError::Disconnected) => break,
                        Err(mpsc::error::TryRecvError::Empty) => None,
                    }
                } else {
                    None
                };
                if let Some(req) = forced_req {
                    req
                } else {
                    tokio::select! {
                        biased;
                        _ = writer_drain_rx.wait_for(|v| *v) => break,
                        _ = flush_rx.changed() => {
                            if let Some(d) = *flush_rx.borrow_and_update() {
                                flushing = true;
                                flush_deadline.get_or_insert(d);
                            }
                            continue;
                        }
                        // Prioritize ACK / READ responses ahead of unsent outbound requests, bounded by
                        // `MAX_RESP_BURST`, so neither response budgets nor local reverse requests starve.
                        maybe_resp = resp_rx.recv() => match maybe_resp {
                            Some(resp) => OutboundItem::Resp(resp),
                            None => break,
                        },
                        maybe_req = outbound_rx.recv(), if !flushing => match maybe_req {
                            Some(req) => OutboundItem::Req(req),
                            None => break,
                        }
                    }
                }
            };

            match &item {
                OutboundItem::Resp(_) => resp_streak = resp_streak.saturating_add(1),
                OutboundItem::Req(_) => resp_streak = 0,
            }

            enum OutboundReqOrResp {
                Resp {
                    bytes: Vec<u8>,
                    _permit: Option<OwnedSemaphorePermit>,
                },
                Req(OutboundReq),
            }

            let req_msg = match item {
                OutboundItem::Resp(OutboundResp::FlushAndShutdown) => break,
                OutboundItem::Resp(OutboundResp::RawFrame { bytes, _permit }) => {
                    OutboundReqOrResp::Resp { bytes, _permit }
                }
                OutboundItem::Req(OutboundReq::Shutdown) => break,
                OutboundItem::Req(req) => OutboundReqOrResp::Req(req),
            };

            let delay_ms = match &req_msg {
                OutboundReqOrResp::Req(_) => writer_inner
                    .fault_hook
                    .send_delay_ms
                    .load(Ordering::Acquire),
                OutboundReqOrResp::Resp { .. } => {
                    writer_inner.fault_hook.ack_delay_ms.load(Ordering::Acquire)
                }
            };
            if delay_ms > 0 && !flushing {
                tokio::select! {
                    biased;
                    _ = writer_drain_rx.wait_for(|v| *v) => break,
                    _ = flush_rx.changed() => {
                        if let Some(d) = *flush_rx.borrow() {
                            flushing = true;
                            flush_deadline.get_or_insert(d);
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                }
                if flushing && matches!(req_msg, OutboundReqOrResp::Req(_)) {
                    continue;
                }
            }

            enum BuiltFrame {
                Skip,
                Packet {
                    wr_id: Option<u64>,
                    bytes: Vec<u8>,
                    _permit: Option<OwnedSemaphorePermit>,
                },
            }

            let built = match req_msg {
                OutboundReqOrResp::Resp { bytes, _permit } => BuiltFrame::Packet {
                    wr_id: None,
                    bytes,
                    _permit,
                },
                OutboundReqOrResp::Req(OutboundReq::Shutdown) => unreachable!(),
                OutboundReqOrResp::Req(OutboundReq::Write { wr_id, req }) => {
                    let mut frame = Vec::with_capacity(WRITE_FRAME_HEADER_BYTES + req.len as usize);
                    frame.push(OP_RMA_WRITE);
                    frame.extend_from_slice(&wr_id.to_le_bytes());
                    frame.extend_from_slice(&req.remote_addr.to_le_bytes());
                    frame.extend_from_slice(&req.remote_rkey.to_le_bytes());
                    match req.imm_data {
                        Some(imm) => {
                            frame.push(1);
                            frame.extend_from_slice(&imm.to_le_bytes());
                        }
                        None => {
                            frame.push(0);
                            frame.extend_from_slice(&0u32.to_le_bytes());
                        }
                    }
                    frame.extend_from_slice(&req.len.to_le_bytes());
                    match writer_inner.registry.copy_from_local_into(
                        writer_inner.rail_index,
                        req.local_lkey,
                        req.local_addr,
                        req.len as usize,
                        &mut frame,
                    ) {
                        Ok(()) => BuiltFrame::Packet {
                            wr_id: Some(wr_id),
                            bytes: frame,
                            _permit: None,
                        },
                        Err(err) => {
                            writer_inner.inflight_ops.lock().remove(&wr_id);
                            writer_inner.waiters.complete(wr_id, Err(err));
                            BuiltFrame::Skip
                        }
                    }
                }
                OutboundReqOrResp::Req(OutboundReq::Read { wr_id, req }) => {
                    let mut frame = Vec::with_capacity(29);
                    frame.push(OP_RMA_READ);
                    frame.extend_from_slice(&wr_id.to_le_bytes());
                    frame.extend_from_slice(&req.remote_addr.to_le_bytes());
                    frame.extend_from_slice(&req.remote_rkey.to_le_bytes());
                    frame.extend_from_slice(&req.len.to_le_bytes());
                    BuiltFrame::Packet {
                        wr_id: Some(wr_id),
                        bytes: frame,
                        _permit: None,
                    }
                }
            };

            match built {
                BuiltFrame::Skip => continue,
                BuiltFrame::Packet {
                    wr_id,
                    bytes,
                    _permit,
                } => {
                    if let Some(op_id) = wr_id {
                        if let Some(entry) = writer_inner.inflight_ops.lock().get_mut(&op_id) {
                            entry.sending = true;
                        }
                    }
                    let write_fut = write_packet(&mut writer, &bytes);
                    tokio::pin!(write_fut);
                    let write_res = loop {
                        if let Some(deadline) = flush_deadline {
                            tokio::select! {
                                biased;
                                _ = writer_drain_rx.wait_for(|v| *v) => {
                                    break None;
                                }
                                _ = tokio::time::sleep_until(deadline) => {
                                    writer_inner.trigger_drain_with_error(None);
                                    break None;
                                }
                                res = &mut write_fut => break Some(res),
                            }
                        } else {
                            tokio::select! {
                                biased;
                                _ = writer_drain_rx.wait_for(|v| *v) => {
                                    break None;
                                }
                                changed = flush_rx.changed() => {
                                    if changed.is_ok() {
                                        if let Some(d) = *flush_rx.borrow_and_update() {
                                            flushing = true;
                                            flush_deadline = Some(d);
                                            continue;
                                        }
                                    }
                                    flushing = true;
                                    flush_deadline = Some(
                                        tokio::time::Instant::now() + Duration::from_millis(100),
                                    );
                                }
                                res = &mut write_fut => break Some(res),
                            }
                        }
                    };
                    drop(_permit);
                    match write_res {
                        None => break,
                        Some(Ok(())) => {
                            // Transition to `sent` only once all frame bytes have finished writing.
                            if let Some(op_id) = wr_id {
                                if let Some(entry) =
                                    writer_inner.inflight_ops.lock().get_mut(&op_id)
                                {
                                    entry.sent = true;
                                }
                            }
                        }
                        Some(Err(err)) => {
                            let summary = err.clone_summary();
                            writer_inner.trigger_drain_with_error(Some(summary));
                            if let Some(id) = wr_id {
                                writer_inner.inflight_ops.lock().remove(&id);
                                writer_inner.waiters.complete(id, Err(err));
                            }
                            break;
                        }
                    }
                }
            }
        }
        let _ = tokio::time::timeout(Duration::from_millis(50), writer.shutdown()).await;
    };

    let worker_inner = inner.clone();
    let mut worker_drain_rx = inner.drain_rx.clone();
    let worker_flush_tx = flush_tx.clone();
    let mut worker_flush_rx = flush_tx.subscribe();
    let rma_worker_fut = async move {
        let mut worker_deadline: Option<tokio::time::Instant> =
            *worker_flush_rx.borrow_and_update();
        loop {
            let op = if let Some(deadline) = worker_deadline {
                tokio::select! {
                    biased;
                    _ = worker_drain_rx.wait_for(|v| *v) => break,
                    _ = tokio::time::sleep_until(deadline) => {
                        worker_inner.trigger_drain_with_error(None);
                        break;
                    }
                    maybe_op = rma_work_rx.recv() => match maybe_op {
                        Some(op) => op,
                        None => break,
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = worker_drain_rx.wait_for(|v| *v) => break,
                    _ = worker_flush_rx.changed() => {
                        worker_deadline = *worker_flush_rx.borrow_and_update();
                        continue;
                    }
                    maybe_op = rma_work_rx.recv() => match maybe_op {
                        Some(op) => op,
                        None => break,
                    }
                }
            };

            match op {
                RmaInboundOp::Write {
                    op_id,
                    remote_addr,
                    rkey,
                    has_imm,
                    imm_data,
                    packet,
                    _write_permit,
                } => {
                    let write_res = worker_inner.registry.write_to_remote(
                        worker_inner.rail_index,
                        rkey,
                        remote_addr,
                        &packet[WRITE_FRAME_HEADER_BYTES..],
                    );
                    drop(packet);
                    drop(_write_permit);
                    let ack = match write_res {
                        Ok(()) => {
                            if has_imm {
                                match worker_inner.push_imm_or_rnr(imm_data) {
                                    Ok(()) => encode_ack(op_id, STATUS_OK, ""),
                                    Err(msg) => {
                                        let rnr_err = RdmaError::QpFatal(msg.clone());
                                        worker_inner.close_admission_only(Some(rnr_err));
                                        let ack = encode_ack(op_id, STATUS_QP_FATAL, &msg);
                                        let _ = worker_inner.resp_tx.send(OutboundResp::RawFrame {
                                            bytes: ack,
                                            _permit: None,
                                        });
                                        let _ = worker_inner
                                            .resp_tx
                                            .send(OutboundResp::FlushAndShutdown);
                                        let _ = worker_flush_tx.send(Some(
                                            tokio::time::Instant::now()
                                                + Duration::from_millis(100),
                                        ));
                                        break;
                                    }
                                }
                            } else {
                                encode_ack(op_id, STATUS_OK, "")
                            }
                        }
                        Err(RdmaError::InvalidToken(msg)) => {
                            encode_ack(op_id, STATUS_INVALID_TOKEN, &msg)
                        }
                        Err(err) => encode_ack(op_id, STATUS_QP_FATAL, &err.to_string()),
                    };
                    let _ = worker_inner.resp_tx.send(OutboundResp::RawFrame {
                        bytes: ack,
                        _permit: None,
                    });
                }
                RmaInboundOp::Read {
                    op_id,
                    remote_addr,
                    rkey,
                    len,
                    _read_permit,
                } => {
                    if len > MAX_TCP_RMA_READ_PAYLOAD {
                        let resp = encode_read_resp(
                            op_id,
                            STATUS_INVALID_TOKEN,
                            b"read length exceeds tcp-rma frame limit",
                        );
                        let _ = worker_inner.resp_tx.send(OutboundResp::RawFrame {
                            bytes: resp,
                            _permit: None,
                        });
                        continue;
                    }
                    let permits = (len.max(1)) as u32;
                    let permit_fut = read_resp_budget.clone().acquire_many_owned(permits);
                    tokio::pin!(permit_fut);
                    let permit = loop {
                        if let Some(deadline) = worker_deadline {
                            tokio::select! {
                                biased;
                                _ = worker_drain_rx.wait_for(|v| *v) => break None,
                                _ = tokio::time::sleep_until(deadline) => {
                                    worker_inner.trigger_drain_with_error(None);
                                    break None;
                                }
                                res = &mut permit_fut => break res.ok(),
                            }
                        } else {
                            tokio::select! {
                                biased;
                                _ = worker_drain_rx.wait_for(|v| *v) => break None,
                                _ = worker_flush_rx.changed() => {
                                    worker_deadline = *worker_flush_rx.borrow_and_update();
                                }
                                res = &mut permit_fut => break res.ok(),
                            }
                        }
                    };
                    let Some(permit) = permit else {
                        break;
                    };
                    let mut resp = Vec::with_capacity(READ_RESP_HEADER_BYTES + len);
                    resp.push(OP_READ_RESP);
                    resp.extend_from_slice(&op_id.to_le_bytes());
                    resp.push(STATUS_OK);
                    resp.extend_from_slice(&(len as u32).to_le_bytes());
                    let resp = match worker_inner.registry.read_from_remote_into(
                        worker_inner.rail_index,
                        rkey,
                        remote_addr,
                        len,
                        &mut resp,
                    ) {
                        Ok(()) => resp,
                        Err(RdmaError::InvalidToken(msg)) => {
                            encode_read_resp(op_id, STATUS_INVALID_TOKEN, msg.as_bytes())
                        }
                        Err(err) => {
                            encode_read_resp(op_id, STATUS_QP_FATAL, err.to_string().as_bytes())
                        }
                    };
                    let _ = worker_inner.resp_tx.send(OutboundResp::RawFrame {
                        bytes: resp,
                        _permit: Some(permit),
                    });
                }
                RmaInboundOp::OverloadFatal {
                    op_id,
                    is_read,
                    reason,
                } => {
                    let frame = if is_read {
                        let bounded_len = reason.len().min(MAX_ERROR_MSG_BYTES);
                        encode_read_resp(op_id, STATUS_QP_FATAL, &reason.as_bytes()[..bounded_len])
                    } else {
                        encode_ack(op_id, STATUS_QP_FATAL, &reason)
                    };
                    let _ = worker_inner.resp_tx.send(OutboundResp::RawFrame {
                        bytes: frame,
                        _permit: None,
                    });
                    let _ = worker_inner.resp_tx.send(OutboundResp::FlushAndShutdown);
                    let _ = worker_flush_tx.send(Some(
                        tokio::time::Instant::now() + Duration::from_millis(100),
                    ));
                    break;
                }
            }
        }
    };

    let reader_inner = inner.clone();
    let mut reader_drain_rx = inner.drain_rx.clone();
    let mut reader_flush_rx = flush_tx.subscribe();
    let reader_fut = async move {
        let mut defer_drain_to_worker = false;
        let reason = loop {
            let packet = tokio::select! {
                biased;
                _ = reader_drain_rx.wait_for(|v| *v) => {
                    break reader_inner
                        .terminal_err
                        .lock()
                        .as_ref()
                        .map(|e| e.clone_summary())
                        .unwrap_or(RdmaError::Cancelled);
                }
                _ = reader_flush_rx.wait_for(|opt| opt.is_some()) => {
                    break reader_inner
                        .terminal_err
                        .lock()
                        .as_ref()
                        .map(|e| e.clone_summary())
                        .unwrap_or(RdmaError::Cancelled);
                }
                res = read_packet(&mut reader) => match res {
                    Ok(Some(pkt)) => pkt,
                    Ok(None) => break RdmaError::QpFatal("peer tcp-rma stream closed".to_string()),
                    Err(err) => break err,
                }
            };

            match packet[0] {
                OP_RMA_WRITE => {
                    if packet.len() < WRITE_FRAME_HEADER_BYTES {
                        break RdmaError::QpFatal("truncated RMA_WRITE frame".to_string());
                    }
                    let op_id = u64::from_le_bytes(packet[1..9].try_into().expect("op_id"));
                    let remote_addr = u64::from_le_bytes(packet[9..17].try_into().expect("addr"));
                    let rkey = u64::from_le_bytes(packet[17..25].try_into().expect("rkey"));
                    let has_imm = packet[25] != 0;
                    let imm_data = u32::from_le_bytes(packet[26..30].try_into().expect("imm"));
                    let payload_len =
                        u32::from_le_bytes(packet[30..34].try_into().expect("len")) as usize;
                    if packet.len() != WRITE_FRAME_HEADER_BYTES + payload_len {
                        break RdmaError::QpFatal(
                            "mismatched RMA_WRITE payload length".to_string(),
                        );
                    }
                    let Ok(write_permit) = write_req_budget
                        .clone()
                        .try_acquire_many_owned(payload_len.max(1) as u32)
                    else {
                        let msg = "inbound write queue byte budget exceeded".to_string();
                        let overload_err = RdmaError::QpFatal(msg.clone());
                        reader_inner.close_admission_only(Some(overload_err.clone_summary()));
                        // Route overload fatal ACK through `rma_work_tx` so earlier in-queue
                        // writes apply and acknowledge strictly in arrival order first.
                        let _ = rma_work_tx.send(RmaInboundOp::OverloadFatal {
                            op_id,
                            is_read: false,
                            reason: msg,
                        });
                        // Arm an independent hard flush deadline immediately so deadlocked
                        // bidirectional traffic still drains even if worker awaits response budget.
                        let _ = flush_tx.send(Some(
                            tokio::time::Instant::now() + Duration::from_millis(100),
                        ));
                        defer_drain_to_worker = true;
                        break overload_err;
                    };
                    if rma_work_tx
                        .send(RmaInboundOp::Write {
                            op_id,
                            remote_addr,
                            rkey,
                            has_imm,
                            imm_data,
                            packet,
                            _write_permit: write_permit,
                        })
                        .is_err()
                    {
                        break RdmaError::Cancelled;
                    }
                }
                OP_RMA_READ => {
                    if packet.len() != 29 {
                        break RdmaError::QpFatal("invalid RMA_READ frame length".to_string());
                    }
                    let op_id = u64::from_le_bytes(packet[1..9].try_into().expect("op_id"));
                    let remote_addr = u64::from_le_bytes(packet[9..17].try_into().expect("addr"));
                    let rkey = u64::from_le_bytes(packet[17..25].try_into().expect("rkey"));
                    let len = u32::from_le_bytes(packet[25..29].try_into().expect("len")) as usize;
                    let Ok(read_permit) = read_req_budget.clone().try_acquire_owned() else {
                        let msg = "inbound read request queue budget exceeded".to_string();
                        let overload_err = RdmaError::QpFatal(msg.clone());
                        reader_inner.close_admission_only(Some(overload_err.clone_summary()));
                        let _ = rma_work_tx.send(RmaInboundOp::OverloadFatal {
                            op_id,
                            is_read: true,
                            reason: msg,
                        });
                        let _ = flush_tx.send(Some(
                            tokio::time::Instant::now() + Duration::from_millis(100),
                        ));
                        defer_drain_to_worker = true;
                        break overload_err;
                    };
                    if rma_work_tx
                        .send(RmaInboundOp::Read {
                            op_id,
                            remote_addr,
                            rkey,
                            len,
                            _read_permit: read_permit,
                        })
                        .is_err()
                    {
                        break RdmaError::Cancelled;
                    }
                }
                OP_ACK => {
                    if packet.len() < 12 {
                        break RdmaError::QpFatal("truncated OP_ACK frame".to_string());
                    }
                    let op_id = u64::from_le_bytes(packet[1..9].try_into().expect("op_id"));
                    let status = packet[9];
                    let msg_len =
                        u16::from_le_bytes(packet[10..12].try_into().expect("msg_len")) as usize;
                    if packet.len() != 12 + msg_len {
                        break RdmaError::QpFatal("corrupt OP_ACK message length".to_string());
                    }
                    let msg = bounded_lossy_utf8(&packet[12..]);
                    let res = match take_sent_inflight_op(&reader_inner, op_id).await {
                        Some(InflightOp { sent: false, .. }) => Err(RdmaError::QpFatal(
                            "protocol error: received OP_ACK before request finished sending"
                                .to_string(),
                        )),
                        Some(InflightOp {
                            sent: true,
                            kind: InflightOpKind::Write,
                            ..
                        }) => map_status_error(status, msg),
                        Some(InflightOp {
                            sent: true,
                            kind: InflightOpKind::Read(_),
                            ..
                        }) => Err(RdmaError::QpFatal(
                            "protocol error: received OP_ACK for outstanding read".to_string(),
                        )),
                        None => Err(RdmaError::QpFatal(
                            "protocol error: received OP_ACK for unknown op_id".to_string(),
                        )),
                    };
                    let fatal_err = res
                        .as_ref()
                        .err()
                        .filter(|e| e.is_qp_fatal())
                        .map(|e| e.clone_summary());
                    if let Some(ref fatal) = fatal_err {
                        reader_inner.trigger_drain_with_error(Some(fatal.clone_summary()));
                    }
                    reader_inner.waiters.complete(op_id, res);
                    if let Some(fatal) = fatal_err {
                        break fatal;
                    }
                }
                OP_READ_RESP => {
                    if packet.len() < READ_RESP_HEADER_BYTES {
                        break RdmaError::QpFatal("truncated OP_READ_RESP frame".to_string());
                    }
                    let op_id = u64::from_le_bytes(packet[1..9].try_into().expect("op_id"));
                    let status = packet[9];
                    let payload_len =
                        u32::from_le_bytes(packet[10..14].try_into().expect("payload_len"))
                            as usize;
                    if packet.len() != READ_RESP_HEADER_BYTES + payload_len {
                        break RdmaError::QpFatal(
                            "corrupt OP_READ_RESP payload length".to_string(),
                        );
                    }
                    let inflight = take_sent_inflight_op(&reader_inner, op_id).await;
                    let payload = &packet[READ_RESP_HEADER_BYTES..];
                    let res = match inflight {
                        Some(InflightOp { sent: false, .. }) => Err(RdmaError::QpFatal(
                            "protocol error: received OP_READ_RESP before request finished sending"
                                .to_string(),
                        )),
                        Some(InflightOp {
                            sent: true,
                            kind: InflightOpKind::Read(tgt),
                            ..
                        }) => {
                            if status == STATUS_OK {
                                if payload.len() != tgt.len {
                                    Err(RdmaError::QpFatal(format!(
                                        "read length mismatch: expected {}, got {}",
                                        tgt.len,
                                        payload.len()
                                    )))
                                } else {
                                    reader_inner.registry.write_to_local(
                                        reader_inner.rail_index,
                                        tgt.lkey,
                                        tgt.local_addr,
                                        payload,
                                    )
                                }
                            } else {
                                map_status_error(status, bounded_lossy_utf8(payload))
                            }
                        }
                        Some(InflightOp {
                            sent: true,
                            kind: InflightOpKind::Write,
                            ..
                        }) => Err(RdmaError::QpFatal(
                            "protocol error: received OP_READ_RESP for outstanding write"
                                .to_string(),
                        )),
                        None => Err(RdmaError::QpFatal(
                            "protocol error: received OP_READ_RESP for unknown op_id".to_string(),
                        )),
                    };
                    let fatal_err = res
                        .as_ref()
                        .err()
                        .filter(|e| e.is_qp_fatal())
                        .map(|e| e.clone_summary());
                    if let Some(ref fatal) = fatal_err {
                        reader_inner.trigger_drain_with_error(Some(fatal.clone_summary()));
                    }
                    reader_inner.waiters.complete(op_id, res);
                    if let Some(fatal) = fatal_err {
                        break fatal;
                    }
                }
                other => {
                    break RdmaError::QpFatal(format!("unknown tcp-rma frame opcode {other}"));
                }
            }
        };

        drop(rma_work_tx);
        if !defer_drain_to_worker && reader_flush_rx.borrow().is_none() {
            reader_inner.trigger_drain_with_error(Some(reason.clone_summary()));
        }
        reason
    };

    let ((), (), terminal_reason) = tokio::join!(writer_fut, rma_worker_fut, reader_fut);
    inner.finish_drain(terminal_reason);
}

async fn take_sent_inflight_op(inner: &TcpRmaEndpointInner, op_id: u64) -> Option<InflightOp> {
    {
        let mut ops = inner.inflight_ops.lock();
        match ops.get(&op_id) {
            Some(op) if !op.sent && op.sending => {}
            _ => return ops.remove(&op_id),
        }
    }
    // Give `writer_fut` one scheduler turn in case multi-thread execution completed `write_packet`
    // and only lagged marking `sent = true`; backpressured writes remain `sent == false`.
    tokio::task::yield_now().await;
    inner.inflight_ops.lock().remove(&op_id)
}

fn ip_to_gid(ip: IpAddr) -> [u8; 16] {
    match ip {
        IpAddr::V4(v4) => {
            let mut gid = [0u8; 16];
            gid[10] = 0xff;
            gid[11] = 0xff;
            gid[12..16].copy_from_slice(&v4.octets());
            gid
        }
        IpAddr::V6(v6) => v6.octets(),
    }
}

#[cfg(test)]
mod tests {
    use super::{bounded_lossy_utf8, MAX_ERROR_MSG_BYTES};

    #[test]
    fn error_message_decoder_bounds_oversized_payloads() {
        let oversized = vec![b'x'; 1024 * 1024];
        let bounded = bounded_lossy_utf8(&oversized);
        assert_eq!(bounded.len(), MAX_ERROR_MSG_BYTES);
    }
}
