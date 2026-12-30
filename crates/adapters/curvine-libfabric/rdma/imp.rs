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
use std::time::{Duration, Instant};

const MAX_REGION_ID: u64 = u64::MAX - 1;
const MAX_REGION_LEN: u64 = 1u64 << 40;
const CONNECT_POLL_INTERVAL: Duration = Duration::from_micros(500);
const CLOSE_RETRY_LIMIT: usize = 64;
// libfabric FI_KEY_NOTAVAIL from fabric.h.
const FI_KEY_NOTAVAIL: u64 = u64::MAX;

static NEXT_REGION_ID: AtomicU64 = AtomicU64::new(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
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
            0
        }
    }
}

#[derive(Default)]
struct RegionTable {
    by_id: HashMap<u64, RegionRecord>,
    by_key: HashMap<u64, u64>,
    unavailable_key_regions: usize,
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
    next_key: AtomicU64,
    mr_key_size: usize,
    virt_addr: bool,
    prov_key: bool,
    max_inject: usize,
    regions: Mutex<RegionTable>,
    registry: Mutex<HashMap<Vec<u8>, Arc<Mutex<EndpointMeta>>>>,
    connect_lock: Mutex<()>,
}

impl Drop for DomainInner {
    fn drop(&mut self) {
        let mut all_closed = true;
        {
            let mut regions = lock(&self.regions);
            for (_, record) in regions.by_id.drain() {
                let ret = unsafe { ffi::cvfi_mr_close(record.mr as *mut c_void) };
                if ret != 0 {
                    all_closed = false;
                }
            }
            regions.by_key.clear();
            regions.unavailable_key_regions = 0;
        }
        if all_closed {
            let _ = unsafe { ffi::cvfi_domain_close(self.raw.0) };
        }
    }
}

struct LocalInfo {
    region_id: u64,
    ptr: u64,
    desc: usize,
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
        let mr_key_size = unsafe { ffi::cvfi_domain_mr_key_size(raw) };
        Ok(Self {
            raw: RawDomain(raw),
            next_key: AtomicU64::new(1),
            mr_key_size,
            virt_addr,
            prov_key,
            max_inject,
            regions: Mutex::new(RegionTable::default()),
            registry: Mutex::new(HashMap::new()),
            connect_lock: Mutex::new(()),
        })
    }

    fn allocate_region_id(&self) -> RdmaResult<u64> {
        let mut current = NEXT_REGION_ID.load(Ordering::Relaxed);
        loop {
            if current == 0 || current > MAX_REGION_ID {
                return Err(RdmaError::Memory(
                    "libfabric memory region identity space exhausted".into(),
                ));
            }
            match NEXT_REGION_ID.compare_exchange_weak(
                current,
                current + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(current),
                Err(actual) => current = actual,
            }
        }
    }

    fn app_key_max(&self) -> u64 {
        let bytes = self.mr_key_size.min(8);
        if bytes == 0 {
            0
        } else if bytes >= 8 {
            u64::MAX
        } else {
            (1u64 << (bytes * 8)) - 1
        }
    }

    fn allocate_app_key(&self) -> RdmaResult<u64> {
        let max = self.app_key_max();
        let mut current = self.next_key.load(Ordering::Relaxed);
        loop {
            if current == 0 || current > max {
                return Err(RdmaError::Memory(format!(
                    "libfabric application memory key space exhausted ({} bytes)",
                    self.mr_key_size
                )));
            }
            match self.next_key.compare_exchange_weak(
                current,
                current.wrapping_add(1),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(current),
                Err(actual) => current = actual,
            }
        }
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
        if !self.prov_key && self.mr_key_size == 0 {
            return Err(RdmaError::InvalidConfig(
                "libfabric provider requires application memory keys but reported zero key size"
                    .into(),
            ));
        }
        let id = self.allocate_region_id()?;
        let requested_key = if self.prov_key {
            0
        } else {
            self.allocate_app_key()?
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
        let key_available = key != FI_KEY_NOTAVAIL;
        if key_available && regions.by_key.contains_key(&key) {
            let ret = unsafe { ffi::cvfi_mr_close(mr) };
            if ret != 0 {
                regions.by_id.insert(id, record);
                return Err(map_fi_error(-ret));
            }
            return Err(RdmaError::InvalidConfig(
                "libfabric memory region key conflict".into(),
            ));
        }
        let addr = record.base_addr(self.virt_addr);
        if key_available {
            regions.by_key.insert(key, id);
        } else {
            regions.unavailable_key_regions += 1;
        }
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
        let mut regions = lock(&self.regions);
        let existing = regions.by_id.get(&region.id).ok_or_else(|| {
            RdmaError::InvalidConfig(format!("region {} is not registered", region.id))
        })?;
        if existing.key != region.key
            || existing.len != region.len
            || existing.base_addr(self.virt_addr) != region.addr
        {
            return Err(RdmaError::InvalidConfig(
                "region descriptor does not match registration".into(),
            ));
        }
        if existing.inflight > 0 {
            return Err(RdmaError::InvalidConfig(format!(
                "region {} still has in-flight operations",
                region.id
            )));
        }
        let ret = unsafe { ffi::cvfi_mr_close(existing.mr as *mut c_void) };
        if ret != 0 {
            return Err(map_fi_error(-ret));
        }
        let record = regions.by_id.remove(&region.id).unwrap();
        if record.key == FI_KEY_NOTAVAIL {
            regions.unavailable_key_regions = regions.unavailable_key_regions.saturating_sub(1);
        } else if regions.by_key.get(&record.key).copied() == Some(region.id) {
            regions.by_key.remove(&record.key);
        }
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

    fn release_region(&self, id: u64) {
        let mut regions = lock(&self.regions);
        if let Some(record) = regions.by_id.get_mut(&id) {
            record.inflight = record.inflight.saturating_sub(1);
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
        let region_id = record.id;
        record.inflight += 1;
        Ok(LocalInfo {
            region_id,
            ptr,
            desc,
        })
    }

    fn acquire_remote(
        &self,
        remote: &RemoteRegion,
        need_bit: u32,
        op: &str,
        trust_local: bool,
    ) -> RdmaResult<RemoteInfo> {
        let remote_len = u64::try_from(remote.len)
            .map_err(|_| RdmaError::InvalidConfig("rma range overflow".into()))?;
        if remote_len > MAX_REGION_LEN {
            return Err(RdmaError::InvalidConfig(
                "remote region exceeds maximum supported length".into(),
            ));
        }
        remote
            .addr
            .checked_add(remote_len)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;

        if !trust_local {
            return Ok(RemoteInfo {
                addr: remote.addr,
                key: remote.key,
                tracked_key: None,
            });
        }

        let mut regions = lock(&self.regions);
        let id = match regions.by_key.get(&remote.key).copied() {
            Some(id) => id,
            None if remote.key == FI_KEY_NOTAVAIL && regions.unavailable_key_regions > 0 => {
                return Err(RdmaError::PermissionDenied(
                    "region has no remote access key".to_string(),
                ));
            }
            None => {
                return Err(RdmaError::InvalidConfig(format!(
                    "region {} is not registered",
                    remote.key
                )));
            }
        };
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
        let offset = remote
            .addr
            .checked_sub(base)
            .ok_or_else(|| RdmaError::InvalidConfig("remote address below region base".into()))?;
        let end = offset
            .checked_add(remote_len)
            .ok_or_else(|| RdmaError::InvalidConfig("rma range overflow".into()))?;
        if end > len as u64 {
            return Err(RdmaError::InvalidConfig(format!(
                "rma {op} range exceeds region"
            )));
        }
        if !access.contains(need_bit) {
            return Err(RdmaError::PermissionDenied(format!(
                "region lacks access bit {need_bit}"
            )));
        }
        if let Some(record) = regions.by_id.get_mut(&record_id) {
            record.inflight += 1;
        }
        Ok(RemoteInfo {
            addr: remote.addr,
            key,
            tracked_key: Some(remote.key),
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
    local_id: u64,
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

#[derive(Clone, Copy, Default)]
struct InjectSlot {
    context: ffi::CvfiContext,
    active: bool,
    remote_key: u64,
    has_remote_key: bool,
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

impl std::fmt::Debug for LibfabricDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LibfabricDomain").finish_non_exhaustive()
    }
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
        let slots_len = tx_depth.checked_add(rx_depth).ok_or_else(|| {
            RdmaError::InvalidConfig("endpoint queue depth exceeds libfabric limits".to_string())
        })?;
        let cq_len = slots_len.checked_add(16).ok_or_else(|| {
            RdmaError::InvalidConfig("endpoint queue depth exceeds libfabric limits".to_string())
        })?;
        if tx_depth > u32::MAX as usize
            || rx_depth > u32::MAX as usize
            || slots_len > u32::MAX as usize
            || cq_len > u32::MAX as usize
        {
            return Err(RdmaError::InvalidConfig(
                "endpoint queue depth exceeds libfabric limits".to_string(),
            ));
        }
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
                let _ = unsafe { ffi::cvfi_ep_close(raw) };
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
        let tx_free: Vec<usize> = (0..tx_depth).rev().collect();
        let rx_free: Vec<usize> = (tx_depth..slots_len).rev().collect();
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
            inject_slots: (0..tx_depth).map(|_| InjectSlot::default()).collect(),
            pending_cq_error: None,
            tx_free,
            rx_free,
            peer_raw: None,
            peer_same_domain: false,
            reserved_target: None,
            ready: VecDeque::new(),
            #[cfg(test)]
            test_accept_pause: None,
            #[cfg(test)]
            test_accept_paused: false,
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
    inject_slots: Box<[InjectSlot]>,
    pending_cq_error: Option<i32>,
    tx_free: Vec<usize>,
    rx_free: Vec<usize>,
    peer_raw: Option<Vec<u8>>,
    peer_same_domain: bool,
    reserved_target: Option<Arc<Mutex<EndpointMeta>>>,
    ready: VecDeque<Completion>,
    #[cfg(test)]
    test_accept_pause: Option<Arc<tokio::sync::Notify>>,
    #[cfg(test)]
    test_accept_paused: bool,
}

struct ConnectGuard<'a> {
    ep: &'a mut LibfabricEndpoint,
    armed: bool,
}

impl<'a> ConnectGuard<'a> {
    fn new(ep: &'a mut LibfabricEndpoint) -> Self {
        Self { ep, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.ep.abort_connect();
        }
    }
}

struct AcceptGuard<'a> {
    ep: &'a mut LibfabricEndpoint,
    armed: bool,
}

impl<'a> AcceptGuard<'a> {
    fn new(ep: &'a mut LibfabricEndpoint) -> Self {
        Self { ep, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for AcceptGuard<'_> {
    fn drop(&mut self) {
        if self.armed && self.ep.state == EpState::Accepting {
            let _ = self.ep.restore_listening_with(true);
        }
    }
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

    fn inject_slot_index(&self, ctx: usize) -> Option<usize> {
        if self.inject_slots.is_empty() {
            return None;
        }
        let base = std::ptr::addr_of!(self.inject_slots[0].context) as usize;
        if ctx < base {
            return None;
        }
        let off = ctx - base;
        let size = std::mem::size_of::<InjectSlot>();
        if size == 0 || !off.is_multiple_of(size) {
            return None;
        }
        let idx = off / size;
        if idx < self.inject_slots.len() {
            Some(idx)
        } else {
            None
        }
    }

    fn inject_ctx_ptr(&self, idx: usize) -> *mut c_void {
        let slot = self.inject_slots.as_ptr().wrapping_add(idx) as *mut InjectSlot;
        unsafe { std::ptr::addr_of_mut!((*slot).context) as *mut c_void }
    }

    fn release_inject_slot(&mut self, idx: usize) -> Option<InjectSlot> {
        let slot = self.inject_slots.get(idx).copied()?;
        if !slot.active {
            return None;
        }
        self.inject_slots[idx] = InjectSlot::default();
        if slot.has_remote_key {
            self.domain.release_key(slot.remote_key);
        }
        self.tx_free.push(idx);
        Some(slot)
    }

    fn record_cq_error(&mut self, err: i32) {
        if self.pending_cq_error.is_none() {
            self.pending_cq_error = Some(err);
        }
    }

    fn reserve_tx_index(&mut self) -> RdmaResult<usize> {
        self.tx_free.pop().ok_or(RdmaError::QueueFull)
    }

    fn reserve_rx_index(&mut self) -> RdmaResult<usize> {
        self.rx_free.pop().ok_or(RdmaError::QueueFull)
    }

    fn release_slot(&mut self, idx: usize) -> Option<OpSlot> {
        if !self.slots[idx].active {
            return None;
        }
        let slot = self.slots[idx];
        self.slots[idx].clear();
        self.release_slot_keys(&slot);
        if slot.is_rx {
            self.rx_free.push(idx);
        } else {
            self.tx_free.push(idx);
        }
        Some(slot)
    }

    fn release_slot_keys(&self, slot: &OpSlot) {
        self.domain.release_region(slot.local_id);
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

    fn close_c_resources(&mut self) -> RdmaResult<()> {
        if self.c_closed {
            return Ok(());
        }
        let ret = unsafe { ffi::cvfi_ep_close(self.raw.0) };
        if ret != 0 {
            return Err(map_fi_error(-ret));
        }
        self.c_closed = true;
        Ok(())
    }

    fn close_and_flush(&mut self) -> RdmaResult<()> {
        let mut drain_error = None;
        if !self.c_closed {
            if let Err(err) = self.drain_cq_into_ready() {
                drain_error = Some(err);
            }
            self.close_c_resources()?;
        }
        // Release slots only after the provider endpoint is closed; a failed
        // close must keep in-flight registrations alive for retry/drop.
        self.flush_active_slots();
        match drain_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn abort_connect(&mut self) {
        if self.state == EpState::Connecting {
            let _ = self.restore_listening();
        } else {
            self.release_target_reservation();
        }
    }

    fn restore_listening(&mut self) -> RdmaResult<()> {
        self.restore_listening_with(false)
    }

    fn restore_listening_with(&mut self, keep_port: bool) -> RdmaResult<()> {
        self.release_target_reservation();
        self.peer_raw = None;
        self.peer_same_domain = false;
        let ret = unsafe { ffi::cvfi_ep_relisten(self.raw.0, i32::from(keep_port)) };
        if ret != 0 {
            let code = -ret;
            self.last_error = Some(code);
            let close_result = self.close_and_flush();
            self.state = EpState::Disconnected;
            self.mark_disconnected();
            return match close_result {
                Ok(()) => Err(map_fi_error(code)),
                Err(err) => Err(err),
            };
        }
        let mut addr_buf = AddrBuf::new();
        let mut addr_len = addr_buf.0.len();
        let addr_ret =
            unsafe { ffi::cvfi_ep_local_addr(self.raw.0, addr_buf.0.as_mut_ptr(), &mut addr_len) };
        if addr_ret != 0 || addr_len == 0 || addr_len > addr_buf.0.len() {
            self.last_error = Some(if addr_ret != 0 {
                -addr_ret
            } else {
                libc::EINVAL
            });
            self.pending_cq_error = None;
            let close_result = self.close_and_flush();
            self.state = EpState::Disconnected;
            self.mark_disconnected();
            return match close_result {
                Ok(()) => Err(RdmaError::InvalidConfig(
                    "libfabric returned an invalid listener address".into(),
                )),
                Err(err) => Err(err),
            };
        }
        let new_raw = addr_buf.0[..addr_len].to_vec();
        if new_raw != self.local_raw {
            self.domain.remove_meta(&self.local_raw, &self.meta);
            self.local_raw = new_raw;
            self.local_addr = addr::encode(&self.local_raw);
        }
        self.state = EpState::Listening;
        self.last_error = None;
        self.pending_cq_error = None;
        let old_peer = {
            let mut meta = lock(&self.meta);
            let old_peer = meta.peer.take();
            meta.state = MetaState::Listening;
            meta.remote_addr = None;
            meta.pending = 0;
            old_peer
        };
        if let Some(weak) = old_peer {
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
        self.domain
            .register_meta(self.local_raw.clone(), self.meta.clone());
        Ok(())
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
                    meta.pending = 0;
                }
                meta.peer = None;
            }
        }
    }

    fn flush_active_slots(&mut self) {
        for idx in 0..self.slots.len() {
            if let Some(slot) = self.release_slot(idx) {
                self.ready
                    .push_back(Completion::err(slot.user_ctx, RdmaError::NotConnected));
            }
        }
        for idx in 0..self.inject_slots.len() {
            let _ = self.release_inject_slot(idx);
        }
    }

    fn handle_cq_entry(&mut self, ctx: usize, len: usize, is_error: bool, err: i32) {
        if let Some(idx) = self.slot_index(ctx) {
            let slot = match self.release_slot(idx) {
                Some(slot) => slot,
                None => return,
            };
            let completion = if is_error {
                Completion::err(slot.user_ctx, map_fi_error(err))
            } else if slot.is_rx && len > slot.local_len {
                Completion::err(
                    slot.user_ctx,
                    RdmaError::InvalidConfig(
                        "receive completion length exceeds posted buffer".into(),
                    ),
                )
            } else {
                let transferred = if slot.is_rx { len } else { slot.expected_len };
                Completion::ok(slot.user_ctx, transferred)
            };
            self.ready.push_back(completion);
            return;
        }
        if let Some(idx) = self.inject_slot_index(ctx) {
            let _ = self.release_inject_slot(idx);
            if is_error {
                self.record_cq_error(err);
            }
            return;
        }
        if is_error {
            self.record_cq_error(err);
        }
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
        if let Some(err) = self.pending_cq_error.take() {
            return Err(map_fi_error(err));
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
            } else if let Some(slot) = self.release_slot(idx) {
                self.ready
                    .push_back(Completion::err(slot.user_ctx, map_fi_error(-ret)));
            }
        }
        Ok(())
    }

    fn on_connected_event(&mut self) -> RdmaResult<bool> {
        if !matches!(self.state, EpState::Connecting | EpState::Accepting) {
            return Ok(true);
        }
        let was_accepting = self.state == EpState::Accepting;
        let peer_raw = self.query_getpeer();
        let Some(raw) = peer_raw else {
            if was_accepting {
                // A peer may cancel or time out before the connection request
                // is accepted. The provider can still report FI_CONNECTED for
                // that stale request without peer data; drop it and restore
                // the listener on the same port so queued requests are kept.
                self.restore_listening_with(true)?;
                return Ok(false);
            }
            self.last_error = Some(libc::ENODATA);
            let restore = self.restore_listening();
            return Err(restore.err().unwrap_or(RdmaError::NotConnected));
        };
        let reserved_target = if was_accepting {
            None
        } else {
            self.reserved_target.clone()
        };
        self.state = EpState::Connected;
        self.last_error = None;
        self.release_target_reservation();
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
        let peer_meta = self.domain.lookup_meta(&raw).or(reserved_target);
        self.peer_same_domain = peer_meta.is_some();
        if let Some(peer_meta) = peer_meta {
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

        let _ = self.post_queued_recvs();
        Ok(true)
    }

    fn handle_disconnect(&mut self, err: Option<i32>) -> RdmaResult<()> {
        if matches!(self.state, EpState::Closed | EpState::Disconnected) {
            let state = self.state;
            self.release_target_reservation();
            if state == EpState::Disconnected && !self.c_closed {
                self.close_and_flush()?;
            }
            if let Some(code) = err {
                self.last_error = Some(code);
                return Err(map_fi_error(code));
            }
            return Ok(());
        }
        self.last_error = err;
        self.release_target_reservation();
        self.peer_raw = None;
        self.peer_same_domain = false;
        self.state = EpState::Disconnected;
        let close_result = self.close_and_flush();
        self.mark_disconnected();
        close_result
    }

    fn pump_eq_events(&mut self) -> RdmaResult<()> {
        if self.c_closed {
            return Ok(());
        }
        if self.state == EpState::Connecting {
            let disconnected = {
                let meta = lock(&self.meta);
                meta.state == MetaState::Disconnected || meta.remote_addr.is_none()
            };
            if disconnected {
                let restore = self.restore_listening();
                return Err(restore.err().unwrap_or(RdmaError::NotConnected));
            }
        } else if self.state == EpState::Connected {
            let disconnected = {
                let meta = lock(&self.meta);
                meta.state == MetaState::Disconnected || meta.remote_addr.is_none()
            };
            if disconnected {
                return self.handle_disconnect(None);
            }
        }
        for _ in 0..16 {
            let mut event = ffi::CvfiEqEvent::default();
            let ret = unsafe { ffi::cvfi_ep_poll_eq(self.raw_ptr(), &mut event) };
            if ret < 0 {
                let code = -ret;
                if self.state == EpState::Connecting {
                    self.last_error = Some(code);
                    let restore = self.restore_listening();
                    return Err(restore.err().unwrap_or_else(|| map_fi_error(code)));
                }
                if matches!(self.state, EpState::Closed | EpState::Disconnected) {
                    self.last_error = Some(code);
                    return Err(map_fi_error(code));
                }
                self.handle_disconnect(Some(code))?;
                return Err(map_fi_error(code));
            }
            if ret == 0 {
                break;
            }
            match event.type_ {
                ffi::CVFI_EVENT_CONNREQ_ACCEPTED => {
                    self.state = EpState::Accepting;
                    lock(&self.meta).state = MetaState::Accepting;
                    #[cfg(test)]
                    if self.test_accept_pause.is_some() {
                        self.test_accept_paused = true;
                        break;
                    }
                }
                ffi::CVFI_EVENT_CONNECTED => {
                    if self.on_connected_event()? {
                        break;
                    }
                    continue;
                }
                ffi::CVFI_EVENT_SHUTDOWN => {
                    if self.state == EpState::Connecting {
                        let restore = self.restore_listening();
                        return Err(restore.err().unwrap_or(RdmaError::NotConnected));
                    }
                    return self.handle_disconnect(None);
                }
                ffi::CVFI_EVENT_ERROR => {
                    if self.state == EpState::Listening {
                        continue;
                    }
                    if self.state == EpState::Accepting {
                        self.restore_listening_with(true)?;
                        continue;
                    }
                    if self.state == EpState::Connecting {
                        self.last_error = Some(event.err);
                        let restore = self.restore_listening();
                        return Err(restore.err().unwrap_or_else(|| map_fi_error(event.err)));
                    }
                    return self.handle_disconnect(Some(event.err));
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
                    self.handle_disconnect(None)?;
                    return Err(RdmaError::NotConnected);
                }
                Ok(())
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
        if self.state == EpState::Closed && self.c_closed {
            return;
        }
        let mut closed = self.c_closed;
        if !closed {
            let mut attempts = 0;
            while attempts < CLOSE_RETRY_LIMIT {
                match self.close_and_flush() {
                    Ok(()) => {
                        closed = true;
                        break;
                    }
                    Err(_) => {
                        attempts += 1;
                        if attempts < CLOSE_RETRY_LIMIT {
                            std::thread::sleep(Duration::from_micros(100));
                        }
                    }
                }
            }
        } else {
            self.flush_active_slots();
        }
        self.ready.clear();
        if closed {
            self.state = EpState::Closed;
            self.last_error = None;
            self.peer_raw = None;
            self.peer_same_domain = false;
            self.release_target_reservation();
            self.mark_closed(true);
        } else {
            let slots = std::mem::replace(&mut self.slots, Box::new([]));
            let _ = Box::into_raw(slots);
            let inject_slots = std::mem::replace(&mut self.inject_slots, Box::new([]));
            let _ = Box::into_raw(inject_slots);
            let keep_domain = self.domain.clone();
            std::mem::forget(keep_domain);
            self.state = EpState::Closed;
            self.peer_raw = None;
            self.peer_same_domain = false;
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
            {
                let _reserve = lock(&self.domain.connect_lock);
                {
                    let meta = lock(&self.meta);
                    if meta.state != MetaState::Listening || meta.pending > 0 {
                        return Err(RdmaError::InvalidConfig(
                            "endpoint already has a peer".to_string(),
                        ));
                    }
                }
                let target_meta = self.domain.lookup_meta(&raw_remote);
                if let Some(target) = &target_meta {
                    let mut meta = lock(target);
                    match meta.state {
                        MetaState::Closed | MetaState::Disconnected => {
                            return Err(RdmaError::NotConnected);
                        }
                        MetaState::Listening if meta.pending == 0 => {
                            meta.pending += 1;
                        }
                        _ => {
                            return Err(RdmaError::InvalidConfig(
                                "endpoint already has a peer".to_string(),
                            ));
                        }
                    }
                }
                {
                    let mut meta = lock(&self.meta);
                    meta.state = MetaState::Connecting;
                    meta.remote_addr = Some(remote.clone());
                }
                self.state = EpState::Connecting;
                self.reserved_target = target_meta;
            }
            let ret = unsafe {
                ffi::cvfi_ep_connect(self.raw_ptr(), raw_remote.as_ptr(), raw_remote.len())
            };
            if ret != 0 {
                let code = -ret;
                self.last_error = Some(code);
                let _ = self.restore_listening();
                return Err(map_fi_error(code));
            }
            let mut guard = ConnectGuard::new(self);
            let deadline = Instant::now().checked_add(Duration::from_millis(timeout_ms));
            loop {
                if let Err(err) = guard.ep.pump_eq_events() {
                    guard.disarm();
                    if guard.ep.state == EpState::Connecting {
                        let _ = guard.ep.restore_listening();
                    }
                    return Err(err);
                }
                match guard.ep.state {
                    EpState::Connected => {
                        guard.disarm();
                        return Ok(());
                    }
                    EpState::Disconnected | EpState::Closed => {
                        guard.disarm();
                        let err = guard
                            .ep
                            .last_error
                            .take()
                            .map(map_fi_error)
                            .unwrap_or(RdmaError::NotConnected);
                        return Err(err);
                    }
                    _ => {}
                }
                if timeout_ms == 0 || deadline.is_none_or(|d| Instant::now() >= d) {
                    guard.disarm();
                    let _ = guard.ep.restore_listening();
                    return Err(RdmaError::Timeout);
                }
                tokio::time::sleep(CONNECT_POLL_INTERVAL).await;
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
            let mut guard = AcceptGuard::new(self);
            let deadline = Instant::now().checked_add(Duration::from_millis(timeout_ms));
            loop {
                guard.ep.pump_eq_events()?;
                #[cfg(test)]
                if guard.ep.test_accept_paused {
                    guard.ep.test_accept_paused = false;
                    if let Some(pause) = guard.ep.test_accept_pause.take() {
                        pause.notify_one();
                        std::future::pending::<()>().await;
                    }
                }
                if guard.ep.state == EpState::Connected {
                    let peer_raw = guard
                        .ep
                        .peer_raw
                        .clone()
                        .or_else(|| guard.ep.query_getpeer())
                        .ok_or(RdmaError::NotConnected)?;
                    guard.disarm();
                    return Ok(addr::encode(&peer_raw));
                }
                if matches!(guard.ep.state, EpState::Disconnected | EpState::Closed) {
                    guard.disarm();
                    return Err(guard
                        .ep
                        .last_error
                        .take()
                        .map(map_fi_error)
                        .unwrap_or(RdmaError::NotConnected));
                }
                if timeout_ms == 0 || deadline.is_none_or(|d| Instant::now() >= d) {
                    if guard.ep.state == EpState::Accepting {
                        guard.ep.restore_listening_with(true)?;
                    }
                    guard.disarm();
                    return Err(RdmaError::Timeout);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    }

    fn poll_completions(&mut self, out: &mut Vec<Completion>) -> RdmaResult<usize> {
        let mut first_error = None;
        if self.state == EpState::Disconnected && !self.c_closed {
            if let Err(err) = self.close_and_flush() {
                first_error = Some(err);
            }
        }
        if !self.c_closed {
            if let Err(err) = self.drain_cq_into_ready() {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
            if !matches!(self.state, EpState::Listening | EpState::Accepting) {
                if let Err(err) = self.pump_eq_events() {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }
        let count = self.complete_ready(out);
        match first_error {
            Some(err) => Err(err),
            None => Ok(count),
        }
    }

    fn post_send(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        self.ensure_connected()?;
        let local_info = self.domain.acquire_local(&local, false, "send")?;
        let tx_idx = match self.reserve_tx_index() {
            Ok(idx) => idx,
            Err(err) => {
                self.domain.release_region(local_info.region_id);
                return Err(err);
            }
        };
        self.slots[tx_idx] = OpSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            is_rx: false,
            posted: false,
            user_ctx: ctx,
            expected_len: local.len,
            local_id: local_info.region_id,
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
            self.release_slot(tx_idx);
            return Err(map_fi_error(-ret));
        }
        self.slots[tx_idx].posted = true;
        Ok(())
    }

    fn post_recv(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        if self.state == EpState::Connected {
            self.ensure_connected()?;
        } else if matches!(self.state, EpState::Closed | EpState::Disconnected) {
            return Err(RdmaError::NotConnected);
        }
        let local_info = self.domain.acquire_local(&local, true, "recv")?;
        let rx_idx = match self.reserve_rx_index() {
            Ok(idx) => idx,
            Err(err) => {
                self.domain.release_region(local_info.region_id);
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
            local_id: local_info.region_id,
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
                self.release_slot(rx_idx);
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
        self.ensure_connected()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "write length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let local_info = self.domain.acquire_local(&local, false, "write local")?;
        let remote_info = match self.domain.acquire_remote(
            &remote,
            Access::REMOTE_WRITE,
            "write",
            self.peer_same_domain,
        ) {
            Ok(info) => info,
            Err(err) => {
                self.domain.release_region(local_info.region_id);
                return Err(err);
            }
        };
        let tx_idx = match self.reserve_tx_index() {
            Ok(idx) => idx,
            Err(err) => {
                self.domain.release_region(local_info.region_id);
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
            local_id: local_info.region_id,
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
            self.release_slot(tx_idx);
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
        self.ensure_connected()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "read length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let remote_info = self.domain.acquire_remote(
            &remote,
            Access::REMOTE_READ,
            "read remote",
            self.peer_same_domain,
        )?;
        let local_info = match self.domain.acquire_local(&local, true, "read local") {
            Ok(info) => info,
            Err(err) => {
                if let Some(key) = remote_info.tracked_key {
                    self.domain.release_key(key);
                }
                return Err(err);
            }
        };
        let tx_idx = match self.reserve_tx_index() {
            Ok(idx) => idx,
            Err(err) => {
                self.domain.release_region(local_info.region_id);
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
            local_id: local_info.region_id,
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
            self.release_slot(tx_idx);
            return Err(map_fi_error(-ret));
        }
        self.slots[tx_idx].posted = true;
        Ok(())
    }

    fn post_inject_write(&mut self, buf: &[u8], remote: RemoteRegion) -> RdmaResult<()> {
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
        let remote_info = self.domain.acquire_remote(
            &remote,
            Access::REMOTE_WRITE,
            "inject write",
            self.peer_same_domain,
        )?;
        if buf.is_empty() {
            if let Some(key) = remote_info.tracked_key {
                self.domain.release_key(key);
            }
            return Ok(());
        }
        let tx_idx = match self.reserve_tx_index() {
            Ok(idx) => idx,
            Err(err) => {
                if let Some(key) = remote_info.tracked_key {
                    self.domain.release_key(key);
                }
                return Err(err);
            }
        };
        let slot_ptr = self.inject_ctx_ptr(tx_idx);
        self.inject_slots[tx_idx] = InjectSlot {
            context: ffi::CvfiContext::default(),
            active: true,
            remote_key: remote_info.tracked_key.unwrap_or(0),
            has_remote_key: remote_info.tracked_key.is_some(),
        };
        let ret = unsafe {
            ffi::cvfi_ep_post_inject_write(
                self.raw_ptr(),
                buf.as_ptr(),
                buf.len(),
                remote_info.addr,
                remote_info.key,
                slot_ptr,
            )
        };
        if ret != 0 {
            self.release_inject_slot(tx_idx);
            return Err(map_fi_error(-ret));
        }
        Ok(())
    }

    fn tx_size_left(&self) -> usize {
        self.tx_free.len()
    }

    fn rx_size_left(&self) -> usize {
        self.rx_free.len()
    }

    fn shutdown(&mut self) -> RdmaResult<()> {
        if self.state == EpState::Closed && self.c_closed {
            return Ok(());
        }
        let result = self.close_and_flush();
        if self.c_closed {
            self.state = EpState::Closed;
            self.last_error = None;
            self.peer_raw = None;
            self.peer_same_domain = false;
            self.release_target_reservation();
            self.mark_closed(true);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_rdma::{AlignedBuffer, RdmaEndpoint};

    async fn connect_pair(server: &mut LibfabricEndpoint, client: &mut LibfabricEndpoint) {
        let server_addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let (connect_res, accept_res) =
            tokio::join!(client.connect(&server_addr, 5000), server.accept(5000));
        connect_res.unwrap();
        assert_eq!(accept_res.unwrap(), client_addr);
        assert_eq!(server.remote_addr(), Some(client_addr));
        assert_eq!(client.remote_addr(), Some(server_addr));
    }

    #[tokio::test]
    async fn shutdown_finalizes_endpoint_after_drain_failure() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        server.pending_cq_error = Some(libc::EIO);
        let result = server.shutdown();
        assert!(
            matches!(result, Err(RdmaError::Io(ref err)) if err.raw_os_error() == Some(libc::EIO)),
            "unexpected shutdown result: {result:?}"
        );
        assert!(server.c_closed);
        assert_eq!(server.state, EpState::Closed);
        assert!(server.remote_addr().is_none());
        assert!(client.remote_addr().is_none());

        let mut buf = AlignedBuffer::new(64).unwrap();
        let region = unsafe { domain.register(buf.as_mut_slice(), Access::data_plane()) }.unwrap();
        let slice = RegisteredSlice::new(&region, 0, 4).unwrap();
        assert!(matches!(
            server.post_recv(slice, 1),
            Err(RdmaError::NotConnected)
        ));
        drop(server);
        client.shutdown().unwrap();
        domain.deregister(&region).unwrap();
    }

    #[tokio::test]
    async fn cancelled_accept_pauses_accepting_and_restores_listener() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let pause = Arc::new(tokio::sync::Notify::new());
        server.test_accept_pause = Some(pause.clone());

        let mut connecting = Box::pin(client.connect(&server_addr, 5000));
        let mut accept = Box::pin(server.accept(5000));
        let connect_result = tokio::select! {
            result = &mut accept => panic!("accept unexpectedly completed: {result:?}"),
            _ = pause.notified() => None,
            result = &mut connecting => Some(result),
        };
        if let Some(result) = connect_result {
            result.unwrap();
            tokio::select! {
                result = &mut accept => panic!("accept unexpectedly completed: {result:?}"),
                _ = pause.notified() => {}
            }
        }

        drop(accept);
        assert_eq!(server.state, EpState::Listening);
        assert_eq!(server.local_addr().unwrap(), server_addr);
        drop(connecting);

        let mut next = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut next).await;
        server.shutdown().unwrap();
        next.shutdown().unwrap();
        client.shutdown().unwrap();
    }
}
