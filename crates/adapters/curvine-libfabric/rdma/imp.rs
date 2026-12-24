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

use super::addr;
use super::error::map_fi_error;
use crate::ffi;
use curvine_rdma::{
    Access, BoxFuture, Completion, EndpointAddr, MemoryRegion, RdmaEndpoint, RdmaError, RdmaResult,
    RegisteredSlice, RemoteRegion,
};
use std::collections::{HashMap, VecDeque};
use std::ffi::CString;
use std::os::raw::{c_char, c_void};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_REGION_ID: u64 = (1u64 << 24) - 1;
const MAX_REGION_LEN: u64 = 1u64 << 40;
const OFFSET_BITS: u32 = 40;
const OFFSET_MASK: u64 = (1u64 << OFFSET_BITS) - 1;
const KEY_PREFIX: u64 = 0xC0FF_0000_0000_0000;
const KEY_PREFIX_MASK: u64 = 0xFFFF_0000_0000_0000;
const CONNECT_PROGRESS_POLLS: usize = 8;
const CONNECT_PROGRESS_SLEEP: Duration = Duration::from_micros(250);
const ENSURE_CONNECTED_TIMEOUT: Duration = Duration::from_millis(50);

static NEXT_DOMAIN_SEQ: AtomicU64 = AtomicU64::new(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn alloc_domain_salt() -> u64 {
    let seq = NEXT_DOMAIN_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut x =
        seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ pid.rotate_left(17) ^ nanos.rotate_left(31);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    x & 0xFF_FFFF
}

struct RawDomain(*mut ffi::CvfiDomain);
unsafe impl Send for RawDomain {}
unsafe impl Sync for RawDomain {}

struct RawEp(*mut ffi::CvfiEp);
unsafe impl Send for RawEp {}

#[repr(C, align(8))]
struct AddrBuf([u8; 128]);

impl AddrBuf {
    fn new() -> Self {
        Self([0u8; 128])
    }
}

struct RegionRecord {
    id: u64,
    key: u64,
    base_ptr: u64,
    len: usize,
    access: Access,
    mr: usize,
    inflight: usize,
}

impl RegionRecord {
    fn base_addr(&self, virt_addr: bool) -> u64 {
        if virt_addr {
            self.base_ptr
        } else {
            self.id << OFFSET_BITS
        }
    }
}

#[derive(Default)]
struct RegionTable {
    by_id: HashMap<u64, RegionRecord>,
    by_key: HashMap<u64, u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetaState {
    Listening,
    Connecting,
    Accepting,
    Connected,
    Disconnected,
    Closed,
}

struct EndpointMeta {
    state: MetaState,
    remote_addr: Option<EndpointAddr>,
    pending: usize,
    peer: Option<Weak<Mutex<EndpointMeta>>>,
}

struct DomainInner {
    raw: RawDomain,
    next_id: AtomicU64,
    key_salt: u64,
    virt_addr: bool,
    prov_key: bool,
    max_inject: usize,
    regions: Mutex<RegionTable>,
    registry: Mutex<HashMap<Vec<u8>, Arc<Mutex<EndpointMeta>>>>,
}

impl Drop for DomainInner {
    fn drop(&mut self) {
        let table = {
            let mut regions = lock(&self.regions);
            let mrs: Vec<usize> = regions.by_id.drain().map(|(_, record)| record.mr).collect();
            regions.by_key.clear();
            mrs
        };
        for mr in table {
            unsafe { ffi::cvfi_mr_close(mr as *mut c_void) };
        }
        unsafe { ffi::cvfi_domain_close(self.raw.0) };
    }
}

struct LocalInfo {
    ptr: u64,
    desc: usize,
    key: u64,
}

struct RemoteInfo {
    addr: u64,
    key: u64,
    tracked_key: Option<u64>,
}

impl DomainInner {
    fn error_with_context(error: RdmaError, context: &str) -> RdmaError {
        if context.is_empty() {
            return error;
        }
        match error {
            RdmaError::Unsupported(msg) => RdmaError::Unsupported(format!("{context}: {msg}")),
            RdmaError::InvalidConfig(msg) => RdmaError::InvalidConfig(format!("{context}: {msg}")),
            RdmaError::Memory(msg) => RdmaError::Memory(format!("{context}: {msg}")),
            RdmaError::PermissionDenied(msg) => {
                RdmaError::PermissionDenied(format!("{context}: {msg}"))
            }
            RdmaError::NotConnected => RdmaError::NotConnected,
            RdmaError::QueueFull => RdmaError::QueueFull,
            RdmaError::Timeout => RdmaError::Timeout,
            RdmaError::Io(e) => {
                RdmaError::Io(std::io::Error::new(e.kind(), format!("{context}: {e}")))
            }
        }
    }

    fn open(node: &str) -> RdmaResult<Self> {
        let c_node = CString::new(node)
            .map_err(|_| RdmaError::InvalidConfig("node name contains NUL".into()))?;
        let mut raw: *mut ffi::CvfiDomain = std::ptr::null_mut();
        let mut errbuf = [0 as c_char; 256];
        let ret = unsafe {
            ffi::cvfi_domain_open(c_node.as_ptr(), &mut raw, errbuf.as_mut_ptr(), errbuf.len())
        };
        if ret != 0 {
            let context = unsafe { std::ffi::CStr::from_ptr(errbuf.as_ptr()) }
                .to_string_lossy()
                .into_owned();
            let context = if context.is_empty() {
                String::new()
            } else {
                format!("libfabric domain open failed: {context}")
            };
            return Err(Self::error_with_context(map_fi_error(-ret), &context));
        }
        if raw.is_null() {
            return Err(RdmaError::InvalidConfig(
                "libfabric returned a null domain".into(),
            ));
        }
        let max_inject = unsafe { ffi::cvfi_domain_max_inject(raw) };
        let virt_addr = unsafe { ffi::cvfi_domain_uses_virt_addr(raw) } != 0;
        let prov_key = unsafe { ffi::cvfi_domain_uses_prov_key(raw) } != 0;
        Ok(Self {
            raw: RawDomain(raw),
            next_id: AtomicU64::new(1),
            key_salt: alloc_domain_salt(),
            virt_addr,
            prov_key,
            max_inject,
            regions: Mutex::new(RegionTable::default()),
            registry: Mutex::new(HashMap::new()),
        })
    }

    fn allocate_region_id(&self) -> RdmaResult<u64> {
        for _ in 0..1024 {
            let raw = self.next_id.fetch_add(1, Ordering::Relaxed);
            if raw == 0 {
                continue;
            }
            let id = raw & MAX_REGION_ID;
            if id == 0 {
                continue;
            }
            if lock(&self.regions).by_id.contains_key(&id) {
                continue;
            }
            return Ok(id);
        }
        Err(RdmaError::Memory(
            "unable to allocate a unique memory region id".into(),
        ))
    }

    fn register(&self, buffer: &mut [u8], access: Access) -> RdmaResult<MemoryRegion> {
        if buffer.is_empty() {
            return Err(RdmaError::InvalidConfig(
                "registered buffer must not be empty".to_string(),
            ));
        }
        if !self.virt_addr && buffer.len() as u64 > MAX_REGION_LEN {
            return Err(RdmaError::InvalidConfig(
                "registered buffer exceeds libfabric offset address range".into(),
            ));
        }
        let id = self.allocate_region_id()?;
        let requested_key = if self.prov_key {
            0
        } else {
            KEY_PREFIX | (self.key_salt << 24) | id
        };
        let local_write = access.contains(Access::LOCAL_WRITE) as i32;
        let remote_write = access.contains(Access::REMOTE_WRITE) as i32;
        let remote_read = access.contains(Access::REMOTE_READ) as i32;
        let mut mr: *mut c_void = std::ptr::null_mut();
        let ret = unsafe {
            ffi::cvfi_mr_register(
                self.raw.0,
                buffer.as_mut_ptr() as *mut c_void,
                buffer.len(),
                local_write,
                remote_write,
                remote_read,
                requested_key,
                &mut mr,
            )
        };
        if ret != 0 {
            return Err(map_fi_error(-ret));
        }
        if mr.is_null() {
            return Err(RdmaError::Memory(
                "libfabric returned a null memory region".into(),
            ));
        }
        let key = unsafe { ffi::cvfi_mr_key(mr) };
        let base_ptr = buffer.as_mut_ptr() as u64;
        let record = RegionRecord {
            id,
            key,
            base_ptr,
            len: buffer.len(),
            access,
            mr: mr as usize,
            inflight: 0,
        };
        let mut regions = lock(&self.regions);
        if regions.by_key.contains_key(&key) {
            drop(regions);
            unsafe { ffi::cvfi_mr_close(mr) };
            return Err(RdmaError::InvalidConfig(
                "libfabric memory region key conflict".into(),
            ));
        }
        let addr = record.base_addr(self.virt_addr);
        regions.by_key.insert(key, id);
        regions.by_id.insert(id, record);
        drop(regions);
        Ok(MemoryRegion {
            id,
            addr,
            len: buffer.len(),
            key,
        })
    }

    fn deregister(&self, region: &MemoryRegion) -> RdmaResult<()> {
        let record = {
            let mut regions = lock(&self.regions);
            let inflight = regions
                .by_id
                .get(&region.id)
                .map(|record| record.inflight)
                .ok_or_else(|| {
                    RdmaError::InvalidConfig(format!("region {} is not registered", region.id))
                })?;
            if inflight > 0 {
                return Err(RdmaError::InvalidConfig(format!(
                    "region {} still has in-flight operations",
                    region.id
                )));
            }
            let record = regions.by_id.remove(&region.id).unwrap();
            if regions.by_key.get(&record.key).copied() == Some(region.id) {
                regions.by_key.remove(&record.key);
            }
            record
        };
        unsafe { ffi::cvfi_mr_close(record.mr as *mut c_void) };
        Ok(())
    }

    fn release_key(&self, key: u64) {
        let mut regions = lock(&self.regions);
        if let Some(id) = regions.by_key.get(&key).copied() {
            if let Some(record) = regions.by_id.get_mut(&id) {
                record.inflight = record.inflight.saturating_sub(1);
            }
        }
    }

    fn acquire_local(
        &self,
        slice: &RegisteredSlice<'_>,
        require_local_write: bool,
        op: &str,
    ) -> RdmaResult<LocalInfo> {
        let mut regions = lock(&self.regions);
        let record = regions.by_id.get_mut(&slice.region.id).ok_or_else(|| {
            RdmaError::InvalidConfig(format!("region {} is not registered", slice.region.id))
        })?;
        if record.key != slice.region.key {
            return Err(RdmaError::InvalidConfig(
                "local region descriptor does not match registration".into(),
            ));
        }
        if require_local_write && !record.access.contains(Access::LOCAL_WRITE) {
            return Err(RdmaError::PermissionDenied(format!(
                "region lacks access bit {}",
                Access::LOCAL_WRITE
            )));
        }
        let end = slice
            .offset
            .checked_add(slice.len)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;
        if end > record.len {
            return Err(RdmaError::InvalidConfig(format!(
                "rma {op} range exceeds region"
            )));
        }
        let ptr = record
            .base_ptr
            .checked_add(slice.offset as u64)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;
        let desc = unsafe { ffi::cvfi_mr_desc(record.mr as *mut c_void) } as usize;
        let key = record.key;
        record.inflight += 1;
        Ok(LocalInfo { ptr, desc, key })
    }

    fn acquire_remote(
        &self,
        remote: &RemoteRegion,
        need_bit: u32,
        op: &str,
    ) -> RdmaResult<RemoteInfo> {
        if !self.prov_key && (remote.key & KEY_PREFIX_MASK) != KEY_PREFIX {
            return Err(RdmaError::InvalidConfig(format!(
                "region {} is not registered",
                remote.key
            )));
        }
        remote
            .addr
            .checked_add(remote.len as u64)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;

        let mut regions = lock(&self.regions);
        let local_id = regions.by_key.get(&remote.key).copied();
        if let Some(id) = local_id {
            let (record_id, base, len, access, key) = {
                let record = regions.by_id.get(&id).ok_or_else(|| {
                    RdmaError::InvalidConfig(format!("region {} is not registered", remote.key))
                })?;
                (
                    record.id,
                    record.base_addr(self.virt_addr),
                    record.len,
                    record.access,
                    record.key,
                )
            };
            if !access.contains(need_bit) {
                return Err(RdmaError::PermissionDenied(format!(
                    "region lacks access bit {need_bit}"
                )));
            }
            let offset = remote.addr.checked_sub(base).ok_or_else(|| {
                RdmaError::InvalidConfig("remote address below region base".into())
            })?;
            let end = offset
                .checked_add(remote.len as u64)
                .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;
            if end > len as u64 {
                return Err(RdmaError::InvalidConfig(format!(
                    "rma {op} range exceeds region"
                )));
            }
            let lf_addr = if self.virt_addr { remote.addr } else { offset };
            if let Some(record) = regions.by_id.get_mut(&record_id) {
                record.inflight += 1;
            }
            return Ok(RemoteInfo {
                addr: lf_addr,
                key,
                tracked_key: Some(remote.key),
            });
        }

        let lf_addr = if self.virt_addr {
            remote.addr
        } else if remote.addr >= MAX_REGION_LEN {
            remote.addr & OFFSET_MASK
        } else {
            remote.addr
        };
        Ok(RemoteInfo {
            addr: lf_addr,
            key: remote.key,
            tracked_key: None,
        })
    }

    fn register_meta(&self, raw: Vec<u8>, meta: Arc<Mutex<EndpointMeta>>) {
        lock(&self.registry).insert(raw, meta);
    }

    fn lookup_meta(&self, raw: &[u8]) -> Option<Arc<Mutex<EndpointMeta>>> {
        lock(&self.registry).get(raw).cloned()
    }

    fn remove_meta(&self, raw: &[u8], meta: &Arc<Mutex<EndpointMeta>>) {
        let mut registry = lock(&self.registry);
        if let Some(existing) = registry.get(raw) {
            if Arc::ptr_eq(existing, meta) {
                registry.remove(raw);
            }
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct OpSlot {
    context: ffi::CvfiContext,
    active: bool,
    is_rx: bool,
    posted: bool,
    user_ctx: u64,
    expected_len: usize,
    local_key: u64,
    local_ptr: u64,
    local_len: usize,
    desc: usize,
    remote_key: u64,
    has_remote_key: bool,
}

impl OpSlot {
    fn clear(&mut self) {
        *self = OpSlot::default();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EpState {
    Listening,
    Connecting,
    Accepting,
    Connected,
    Disconnected,
    Closed,
}

pub struct LibfabricDomain {
    inner: Arc<DomainInner>,
}

impl LibfabricDomain {
    pub fn open() -> RdmaResult<Self> {
        let node = std::env::var("LIBFABRIC_NODE").unwrap_or_else(|_| "127.0.0.1".to_string());
        Self::open_with_node(&node)
    }

    pub fn open_with_node(node: &str) -> RdmaResult<Self> {
        Ok(Self {
            inner: Arc::new(DomainInner::open(node)?),
        })
    }

    /// # Safety
    ///
    /// The caller must keep the buffer alive and unaliased until the region
    /// is deregistered and all operations on it have completed.
    pub unsafe fn register(&self, buffer: &mut [u8], access: Access) -> RdmaResult<MemoryRegion> {
        self.inner.register(buffer, access)
    }

    pub fn deregister(&self, region: &MemoryRegion) -> RdmaResult<()> {
        self.inner.deregister(region)
    }

    pub fn max_inject_write(&self) -> usize {
        self.inner.max_inject
    }

    pub fn create_endpoint(
        &self,
        tx_depth: usize,
        rx_depth: usize,
    ) -> RdmaResult<LibfabricEndpoint> {
        if tx_depth == 0 || rx_depth == 0 {
            return Err(RdmaError::InvalidConfig(
                "endpoint queue depth must be greater than zero".to_string(),
            ));
        }
        let slots_len = tx_depth
            .checked_add(rx_depth)
            .and_then(|sum| sum.checked_add(16))
            .ok_or_else(|| {
                RdmaError::InvalidConfig(
                    "endpoint queue depth exceeds libfabric limits".to_string(),
                )
            })?;
        if tx_depth > u32::MAX as usize
            || rx_depth > u32::MAX as usize
            || slots_len > u32::MAX as usize
        {
            return Err(RdmaError::InvalidConfig(
                "endpoint queue depth exceeds libfabric limits".to_string(),
            ));
        }
        let slots_len = tx_depth + rx_depth;
        let mut addr_buf = AddrBuf::new();
        let mut addr_len = addr_buf.0.len();
        let mut raw: *mut ffi::CvfiEp = std::ptr::null_mut();
        let ret = unsafe {
            ffi::cvfi_ep_create(
                self.inner.raw.0,
                tx_depth,
                rx_depth,
                &mut raw,
                addr_buf.0.as_mut_ptr(),
                addr_buf.0.len(),
                &mut addr_len,
            )
        };
        if ret != 0 {
            return Err(map_fi_error(-ret));
        }
        if raw.is_null() || addr_len == 0 || addr_len > addr_buf.0.len() {
            if !raw.is_null() {
                unsafe { ffi::cvfi_ep_close(raw) };
            }
            return Err(RdmaError::InvalidConfig(
                "libfabric returned an invalid endpoint address".into(),
            ));
        }
        let local_raw = addr_buf.0[..addr_len].to_vec();
        let local_addr = addr::encode(&local_raw);
        let meta = Arc::new(Mutex::new(EndpointMeta {
            state: MetaState::Listening,
            remote_addr: None,
            pending: 0,
            peer: None,
        }));
        self.inner.register_meta(local_raw.clone(), meta.clone());
        let slots: Vec<OpSlot> = (0..slots_len).map(|_| OpSlot::default()).collect();
        Ok(LibfabricEndpoint {
            domain: self.inner.clone(),
            raw: RawEp(raw),
            c_closed: false,
            local_raw,
            local_addr,
            meta,
            state: EpState::Listening,
            last_error: None,
            tx_depth,
            rx_depth,
            slots: slots.into_boxed_slice(),
            peer_raw: None,
            reserved_target: None,
            ready: VecDeque::new(),
        })
    }
}

pub struct LibfabricEndpoint {
    domain: Arc<DomainInner>,
    raw: RawEp,
    c_closed: bool,
    local_raw: Vec<u8>,
    local_addr: EndpointAddr,
    meta: Arc<Mutex<EndpointMeta>>,
    state: EpState,
    last_error: Option<i32>,
    tx_depth: usize,
    rx_depth: usize,
    slots: Box<[OpSlot]>,
    peer_raw: Option<Vec<u8>>,
    reserved_target: Option<Arc<Mutex<EndpointMeta>>>,
    ready: VecDeque<Completion>,
}

impl LibfabricEndpoint {
    fn raw_ptr(&self) -> *mut ffi::CvfiEp {
        self.raw.0
    }

    fn slot_index(&self, ctx: usize) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let base = std::ptr::addr_of!(self.slots[0].context) as usize;
        if ctx < base {
            return None;
        }
        let off = ctx - base;
        let size = std::mem::size_of::<OpSlot>();
        if size == 0 || !off.is_multiple_of(size) {
            return None;
        }
        let idx = off / size;
        if idx < self.slots.len() {
            Some(idx)
        } else {
            None
        }
    }

    fn slot_ctx_ptr(&self, idx: usize) -> *mut c_void {
        let slot = self.slots.as_ptr().wrapping_add(idx) as *mut OpSlot;
        unsafe { std::ptr::addr_of_mut!((*slot).context) as *mut c_void }
    }

    fn reserve_tx_index(&self) -> RdmaResult<usize> {
        (0..self.tx_depth)
            .find(|&i| !self.slots[i].active)
            .ok_or(RdmaError::QueueFull)
    }

    fn reserve_rx_index(&self) -> RdmaResult<usize> {
        (self.tx_depth..self.tx_depth + self.rx_depth)
            .find(|&i| !self.slots[i].active)
            .ok_or(RdmaError::QueueFull)
    }

    fn release_slot_keys(&self, slot: &OpSlot) {
        self.domain.release_key(slot.local_key);
        if slot.has_remote_key {
            self.domain.release_key(slot.remote_key);
        }
    }

    fn release_target_reservation(&mut self) {
        if let Some(target) = self.reserved_target.take() {
            let mut meta = lock(&target);
            meta.pending = meta.pending.saturating_sub(1);
        }
    }

    fn query_getpeer(&self) -> Option<Vec<u8>> {
        if self.c_closed {
            return None;
        }
        let mut buf = AddrBuf::new();
        let mut len = buf.0.len();
        let ret = unsafe { ffi::cvfi_ep_getpeer(self.raw_ptr(), buf.0.as_mut_ptr(), &mut len) };
        if ret == 0 && len > 0 && len <= buf.0.len() {
            Some(buf.0[..len].to_vec())
        } else {
            None
        }
    }

    fn close_c_resources(&mut self) {
        if !self.c_closed {
            self.c_closed = true;
            unsafe { ffi::cvfi_ep_close(self.raw.0) };
        }
    }

    fn mark_closed(&mut self, remove_registry: bool) {
        let peer = {
            let mut meta = lock(&self.meta);
            meta.state = MetaState::Closed;
            meta.remote_addr = None;
            meta.pending = 0;
            meta.peer.take()
        };
        if remove_registry {
            self.domain.remove_meta(&self.local_raw, &self.meta);
        }
        if let Some(weak) = peer {
            if let Some(peer_meta) = weak.upgrade() {
                let mut meta = lock(&peer_meta);
                if meta.state != MetaState::Closed {
                    meta.state = MetaState::Disconnected;
                    meta.remote_addr = None;
                    meta.pending = 0;
                }
                meta.peer = None;
            }
        }
    }

    fn mark_disconnected(&mut self) {
        let peer = {
            let mut meta = lock(&self.meta);
            meta.state = MetaState::Disconnected;
            meta.remote_addr = None;
            meta.pending = 0;
            meta.peer.take()
        };
        self.domain.remove_meta(&self.local_raw, &self.meta);
        if let Some(weak) = peer {
            if let Some(peer_meta) = weak.upgrade() {
                let mut meta = lock(&peer_meta);
                if meta.state != MetaState::Closed {
                    meta.state = MetaState::Disconnected;
                    meta.remote_addr = None;
                }
                meta.peer = None;
            }
        }
    }

    fn flush_active_slots(&mut self) {
        for idx in 0..self.slots.len() {
            if !self.slots[idx].active {
                continue;
            }
            let slot = self.slots[idx];
            self.slots[idx].clear();
            self.release_slot_keys(&slot);
            self.ready
                .push_back(Completion::err(slot.user_ctx, RdmaError::NotConnected));
        }
    }

    fn handle_cq_entry(&mut self, ctx: usize, len: usize, is_error: bool, err: i32) {
        let idx = match self.slot_index(ctx) {
            Some(idx) => idx,
            None => return,
        };
        if !self.slots[idx].active {
            return;
        }
        let slot = self.slots[idx];
        self.slots[idx].clear();
        self.release_slot_keys(&slot);
        let completion = if is_error {
            Completion::err(slot.user_ctx, map_fi_error(err))
        } else {
            let transferred = if slot.is_rx { len } else { slot.expected_len };
            Completion::ok(slot.user_ctx, transferred)
        };
        self.ready.push_back(completion);
    }

    fn drain_cq_into_ready(&mut self) -> RdmaResult<()> {
        if self.c_closed {
            return Ok(());
        }
        loop {
            let mut entries = [ffi::CvfiCqEntry::default(); 32];
            let n = unsafe {
                ffi::cvfi_ep_poll_cq(self.raw_ptr(), entries.as_mut_ptr(), entries.len())
            };
            if n < 0 {
                return Err(map_fi_error(-n));
            }
            let count = n as usize;
            if count == 0 {
                break;
            }
            for entry in &entries[..count] {
                self.handle_cq_entry(entry.ctx, entry.len, entry.is_error != 0, entry.err);
            }
            if count < entries.len() {
                break;
            }
        }
        Ok(())
    }

    fn post_queued_recvs(&mut self) -> RdmaResult<()> {
        for idx in self.tx_depth..self.tx_depth + self.rx_depth {
            let slot = self.slots[idx];
            if !slot.active || slot.posted {
                continue;
            }
            let ctx = self.slot_ctx_ptr(idx);
            let ret = unsafe {
                ffi::cvfi_ep_post_recv(
                    self.raw_ptr(),
                    slot.local_ptr as *mut c_void,
                    slot.local_len,
                    slot.desc as *mut c_void,
                    ctx,
                )
            };
            if ret == 0 {
                self.slots[idx].posted = true;
            } else {
                self.slots[idx].clear();
                self.release_slot_keys(&slot);
                self.ready
                    .push_back(Completion::err(slot.user_ctx, map_fi_error(-ret)));
            }
        }
        Ok(())
    }

    fn on_connected_event(&mut self) {
        if !matches!(self.state, EpState::Connecting | EpState::Accepting) {
            return;
        }
        self.state = EpState::Connected;
        self.last_error = None;

        let peer_raw = self.query_getpeer();
        if let Some(raw) = peer_raw.clone() {
            self.peer_raw = Some(raw.clone());
            let peer_addr = addr::encode(&raw);
            let local_addr = self.local_addr.clone();
            {
                let mut meta = lock(&self.meta);
                meta.state = MetaState::Connected;
                if meta.remote_addr.is_none() {
                    meta.remote_addr = Some(peer_addr);
                }
                meta.pending = 0;
            }
            if let Some(peer_meta) = self.domain.lookup_meta(&raw) {
                {
                    let mut meta = lock(&peer_meta);
                    meta.state = MetaState::Connected;
                    if meta.remote_addr.is_none() {
                        meta.remote_addr = Some(local_addr);
                    }
                    meta.pending = 0;
                    meta.peer = Some(Arc::downgrade(&self.meta));
                }
                lock(&self.meta).peer = Some(Arc::downgrade(&peer_meta));
            }
        } else {
            lock(&self.meta).state = MetaState::Connected;
        }

        let _ = self.post_queued_recvs();
    }

    fn handle_disconnect(&mut self, err: Option<i32>) {
        if matches!(self.state, EpState::Closed | EpState::Disconnected) {
            if let Some(code) = err {
                self.last_error = Some(code);
            }
            return;
        }
        self.last_error = err;
        let _ = self.drain_cq_into_ready();
        self.flush_active_slots();
        self.close_c_resources();
        self.state = EpState::Disconnected;
        self.peer_raw = None;
        self.release_target_reservation();
        self.mark_disconnected();
    }

    fn pump_eq_events(&mut self) -> RdmaResult<()> {
        if self.c_closed {
            return Ok(());
        }
        if matches!(self.state, EpState::Connecting | EpState::Connected) {
            let disconnected = {
                let meta = lock(&self.meta);
                meta.state == MetaState::Disconnected || meta.remote_addr.is_none()
            };
            if disconnected {
                self.handle_disconnect(None);
                return Ok(());
            }
        }
        for _ in 0..16 {
            let mut event = ffi::CvfiEqEvent::default();
            let ret = unsafe { ffi::cvfi_ep_poll_eq(self.raw_ptr(), &mut event) };
            if ret < 0 {
                return Err(map_fi_error(-ret));
            }
            if ret == 0 {
                break;
            }
            match event.type_ {
                ffi::CVFI_EVENT_CONNREQ_ACCEPTED => {
                    self.state = EpState::Accepting;
                    lock(&self.meta).state = MetaState::Accepting;
                }
                ffi::CVFI_EVENT_CONNECTED => {
                    self.on_connected_event();
                    break;
                }
                ffi::CVFI_EVENT_SHUTDOWN => {
                    self.handle_disconnect(None);
                    break;
                }
                ffi::CVFI_EVENT_ERROR => {
                    self.handle_disconnect(Some(event.err));
                    break;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn ensure_connected(&mut self) -> RdmaResult<()> {
        match self.state {
            EpState::Connected => {
                let disconnected = {
                    let meta = lock(&self.meta);
                    meta.state == MetaState::Disconnected || meta.remote_addr.is_none()
                };
                if disconnected {
                    self.handle_disconnect(None);
                    return Err(RdmaError::NotConnected);
                }
                Ok(())
            }
            EpState::Connecting => {
                let deadline = Instant::now() + ENSURE_CONNECTED_TIMEOUT;
                loop {
                    self.pump_eq_events()?;
                    match self.state {
                        EpState::Connected => return Ok(()),
                        EpState::Disconnected | EpState::Closed => {
                            return Err(self
                                .last_error
                                .map(map_fi_error)
                                .unwrap_or(RdmaError::NotConnected));
                        }
                        _ => {}
                    }
                    if Instant::now() >= deadline {
                        return Err(RdmaError::NotConnected);
                    }
                    std::thread::sleep(Duration::from_micros(200));
                }
            }
            _ => Err(RdmaError::NotConnected),
        }
    }

    fn complete_ready(&mut self, out: &mut Vec<Completion>) -> usize {
        let mut count = 0;
        while let Some(completion) = self.ready.pop_front() {
            out.push(completion);
            count += 1;
        }
        count
    }
}

impl Drop for LibfabricEndpoint {
    fn drop(&mut self) {
        if self.state != EpState::Closed {
            if !self.c_closed {
                let _ = self.drain_cq_into_ready();
            }
            self.flush_active_slots();
            self.ready.clear();
            self.close_c_resources();
            self.state = EpState::Closed;
            self.release_target_reservation();
            self.mark_closed(true);
        }
    }
}

impl RdmaEndpoint for LibfabricEndpoint {
    fn local_addr(&self) -> RdmaResult<EndpointAddr> {
        Ok(self.local_addr.clone())
    }

    fn remote_addr(&self) -> Option<EndpointAddr> {
        lock(&self.meta).remote_addr.clone()
    }

    fn connect(&mut self, remote: &EndpointAddr, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<()>> {
        let remote = remote.clone();
        Box::pin(async move {
            let raw_remote = addr::decode(&remote)?;
            match self.state {
                EpState::Closed | EpState::Disconnected => return Err(RdmaError::NotConnected),
                EpState::Connecting | EpState::Accepting | EpState::Connected => {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint is already connected".to_string(),
                    ));
                }
                EpState::Listening => {}
            }
            if raw_remote == self.local_raw {
                return Err(RdmaError::InvalidConfig(
                    "endpoint cannot connect to itself".to_string(),
                ));
            }
            let target_meta = self.domain.lookup_meta(&raw_remote);
            if let Some(target) = &target_meta {
                let mut meta = lock(target);
                if meta.state == MetaState::Closed {
                    return Err(RdmaError::NotConnected);
                }
                if meta.state == MetaState::Connecting
                    || meta.state == MetaState::Accepting
                    || meta.state == MetaState::Connected
                    || meta.pending > 0
                {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint already has a peer".to_string(),
                    ));
                }
                meta.pending += 1;
            }
            {
                let mut meta = lock(&self.meta);
                meta.state = MetaState::Connecting;
                meta.remote_addr = Some(remote.clone());
            }
            self.reserved_target = target_meta;
            let ret = unsafe {
                ffi::cvfi_ep_connect(self.raw_ptr(), raw_remote.as_ptr(), raw_remote.len())
            };
            if ret != 0 {
                let code = -ret;
                self.state = EpState::Connecting;
                self.last_error = Some(code);
                self.handle_disconnect(Some(code));
                return Err(map_fi_error(code));
            }
            self.state = EpState::Connecting;

            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            let mut initiated = false;
            let mut progress_polls = 0usize;
            loop {
                if let Err(err) = self.pump_eq_events() {
                    self.handle_disconnect(None);
                    return Err(err);
                }
                if self.state == EpState::Connected {
                    return Ok(());
                }
                if matches!(self.state, EpState::Disconnected | EpState::Closed) {
                    let err = self
                        .last_error
                        .take()
                        .map(map_fi_error)
                        .unwrap_or(RdmaError::NotConnected);
                    return Err(err);
                }
                if !initiated {
                    let tcp = unsafe { ffi::cvfi_ep_tcp_connected(self.raw_ptr()) };
                    if tcp == 1 {
                        initiated = true;
                        progress_polls = 0;
                    }
                } else {
                    progress_polls += 1;
                    if progress_polls > CONNECT_PROGRESS_POLLS {
                        return Ok(());
                    }
                }
                if timeout_ms == 0 || Instant::now() >= deadline {
                    self.handle_disconnect(None);
                    return Err(RdmaError::Timeout);
                }
                if initiated {
                    tokio::time::sleep(CONNECT_PROGRESS_SLEEP).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        })
    }

    fn accept(&mut self, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<EndpointAddr>> {
        Box::pin(async move {
            match self.state {
                EpState::Closed | EpState::Disconnected => return Err(RdmaError::NotConnected),
                EpState::Connecting | EpState::Connected => {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint is already connected".to_string(),
                    ));
                }
                EpState::Listening | EpState::Accepting => {}
            }
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            loop {
                self.pump_eq_events()?;
                if self.state == EpState::Connected {
                    let peer_raw = self
                        .peer_raw
                        .clone()
                        .or_else(|| self.query_getpeer())
                        .ok_or(RdmaError::NotConnected)?;
                    return Ok(addr::encode(&peer_raw));
                }
                if matches!(self.state, EpState::Disconnected | EpState::Closed) {
                    return Err(self
                        .last_error
                        .take()
                        .map(map_fi_error)
                        .unwrap_or(RdmaError::NotConnected));
                }
                if timeout_ms == 0 || Instant::now() >= deadline {
                    return Err(RdmaError::Timeout);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    }

    fn poll_completions(&mut self, out: &mut Vec<Completion>) -> RdmaResult<usize> {
        if !self.c_closed {
            self.drain_cq_into_ready()?;
            self.pump_eq_events()?;
        }
        Ok(self.complete_ready(out))
    }

    fn post_send(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        let tx_idx = self.reserve_tx_index()?;
        let local_info = self.domain.acquire_local(&local, false, "send")?;
        if let Err(err) = self.ensure_connected() {
            self.domain.release_key(local_info.key);
            return Err(err);
        }
        self.slots[tx_idx] = OpSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            is_rx: false,
            posted: false,
            user_ctx: ctx,
            expected_len: local.len,
            local_key: local_info.key,
            local_ptr: local_info.ptr,
            local_len: local.len,
            desc: local_info.desc,
            remote_key: 0,
            has_remote_key: false,
        };
        let slot_ptr = self.slot_ctx_ptr(tx_idx);
        let ret = unsafe {
            ffi::cvfi_ep_post_send(
                self.raw_ptr(),
                local_info.ptr as *const c_void,
                local.len,
                local_info.desc as *mut c_void,
                slot_ptr,
            )
        };
        if ret != 0 {
            self.slots[tx_idx].clear();
            self.domain.release_key(local_info.key);
            return Err(map_fi_error(-ret));
        }
        self.slots[tx_idx].posted = true;
        Ok(())
    }

    fn post_recv(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        let local_info = self.domain.acquire_local(&local, true, "recv")?;
        if matches!(self.state, EpState::Closed | EpState::Disconnected) {
            self.domain.release_key(local_info.key);
            return Err(RdmaError::NotConnected);
        }
        let rx_idx = match self.reserve_rx_index() {
            Ok(idx) => idx,
            Err(err) => {
                self.domain.release_key(local_info.key);
                return Err(err);
            }
        };
        self.slots[rx_idx] = OpSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            is_rx: true,
            posted: false,
            user_ctx: ctx,
            expected_len: local.len,
            local_key: local_info.key,
            local_ptr: local_info.ptr,
            local_len: local.len,
            desc: local_info.desc,
            remote_key: 0,
            has_remote_key: false,
        };
        if self.state == EpState::Connected {
            let slot_ptr = self.slot_ctx_ptr(rx_idx);
            let ret = unsafe {
                ffi::cvfi_ep_post_recv(
                    self.raw_ptr(),
                    local_info.ptr as *mut c_void,
                    local.len,
                    local_info.desc as *mut c_void,
                    slot_ptr,
                )
            };
            if ret != 0 {
                self.slots[rx_idx].clear();
                self.domain.release_key(local_info.key);
                return Err(map_fi_error(-ret));
            }
            self.slots[rx_idx].posted = true;
        }
        Ok(())
    }

    fn post_write(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()> {
        let tx_idx = self.reserve_tx_index()?;
        self.ensure_connected()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "write length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let local_info = self.domain.acquire_local(&local, false, "write local")?;
        let remote_info = match self
            .domain
            .acquire_remote(&remote, Access::REMOTE_WRITE, "write")
        {
            Ok(info) => info,
            Err(err) => {
                self.domain.release_key(local_info.key);
                return Err(err);
            }
        };
        let slot_ptr = self.slot_ctx_ptr(tx_idx);
        self.slots[tx_idx] = OpSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            is_rx: false,
            posted: false,
            user_ctx: ctx,
            expected_len: local.len,
            local_key: local_info.key,
            local_ptr: local_info.ptr,
            local_len: local.len,
            desc: local_info.desc,
            remote_key: remote_info.tracked_key.unwrap_or(0),
            has_remote_key: remote_info.tracked_key.is_some(),
        };
        let ret = unsafe {
            ffi::cvfi_ep_post_write(
                self.raw_ptr(),
                local_info.ptr as *const c_void,
                local.len,
                local_info.desc as *mut c_void,
                remote_info.addr,
                remote_info.key,
                slot_ptr,
            )
        };
        if ret != 0 {
            self.slots[tx_idx].clear();
            self.domain.release_key(local_info.key);
            if let Some(key) = remote_info.tracked_key {
                self.domain.release_key(key);
            }
            return Err(map_fi_error(-ret));
        }
        self.slots[tx_idx].posted = true;
        Ok(())
    }

    fn post_read(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()> {
        let tx_idx = self.reserve_tx_index()?;
        self.ensure_connected()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "read length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let remote_info =
            self.domain
                .acquire_remote(&remote, Access::REMOTE_READ, "read remote")?;
        let local_info = match self.domain.acquire_local(&local, true, "read local") {
            Ok(info) => info,
            Err(err) => {
                if let Some(key) = remote_info.tracked_key {
                    self.domain.release_key(key);
                }
                return Err(err);
            }
        };
        let slot_ptr = self.slot_ctx_ptr(tx_idx);
        self.slots[tx_idx] = OpSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            is_rx: false,
            posted: false,
            user_ctx: ctx,
            expected_len: local.len,
            local_key: local_info.key,
            local_ptr: local_info.ptr,
            local_len: local.len,
            desc: local_info.desc,
            remote_key: remote_info.tracked_key.unwrap_or(0),
            has_remote_key: remote_info.tracked_key.is_some(),
        };
        let ret = unsafe {
            ffi::cvfi_ep_post_read(
                self.raw_ptr(),
                local_info.ptr as *mut c_void,
                local.len,
                local_info.desc as *mut c_void,
                remote_info.addr,
                remote_info.key,
                slot_ptr,
            )
        };
        if ret != 0 {
            self.slots[tx_idx].clear();
            self.domain.release_key(local_info.key);
            if let Some(key) = remote_info.tracked_key {
                self.domain.release_key(key);
            }
            return Err(map_fi_error(-ret));
        }
        self.slots[tx_idx].posted = true;
        Ok(())
    }

    fn post_inject_write(&mut self, buf: &[u8], remote: RemoteRegion) -> RdmaResult<()> {
        self.reserve_tx_index()?;
        self.ensure_connected()?;
        let max_inject = self.domain.max_inject;
        if buf.len() > max_inject {
            return Err(RdmaError::InvalidConfig(format!(
                "inject write payload {} exceeds {max_inject} bytes",
                buf.len()
            )));
        }
        if buf.len() > remote.len {
            return Err(RdmaError::InvalidConfig(
                "inject write payload exceeds remote region".to_string(),
            ));
        }
        let remote_info =
            self.domain
                .acquire_remote(&remote, Access::REMOTE_WRITE, "inject write")?;
        let ret = unsafe {
            ffi::cvfi_ep_post_inject_write(
                self.raw_ptr(),
                buf.as_ptr(),
                buf.len(),
                remote_info.addr,
                remote_info.key,
            )
        };
        if let Some(key) = remote_info.tracked_key {
            self.domain.release_key(key);
        }
        if ret != 0 {
            return Err(map_fi_error(-ret));
        }
        Ok(())
    }

    fn tx_size_left(&self) -> usize {
        (0..self.tx_depth)
            .filter(|&i| !self.slots[i].active)
            .count()
    }

    fn rx_size_left(&self) -> usize {
        (self.tx_depth..self.tx_depth + self.rx_depth)
            .filter(|&i| !self.slots[i].active)
            .count()
    }

    fn shutdown(&mut self) -> RdmaResult<()> {
        if self.state == EpState::Closed {
            return Ok(());
        }
        if !self.c_closed {
            let _ = self.drain_cq_into_ready();
        }
        self.flush_active_slots();
        self.close_c_resources();
        self.state = EpState::Closed;
        self.last_error = None;
        self.peer_raw = None;
        self.release_target_reservation();
        self.mark_closed(true);
        Ok(())
    }
}
