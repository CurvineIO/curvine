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

//! Linux `libibverbs.so.1` backend implementing `RdmaBackend`, `RdmaPendingEndpoint`,
//! `RdmaEndpoint`, and `RegisteredMr` over per-rail `CqReactor` + `AsyncChannelFd`.

use crate::config::VerbsConfig;
use crate::ffi::{
    ibv_async_event, ibv_comp_channel, ibv_context, ibv_cq, ibv_device, ibv_device_attr, ibv_gid,
    ibv_mr, ibv_pd, ibv_port_attr, ibv_qp, ibv_qp_attr, ibv_qp_cap, ibv_qp_init_attr, ibv_recv_wr,
    ibv_send_wr, ibv_sge, ibv_wc, VerbsLibrary, IBV_ACCESS_LOCAL_WRITE,
    IBV_ACCESS_RELAXED_ORDERING, IBV_ACCESS_REMOTE_READ, IBV_ACCESS_REMOTE_WRITE, IBV_EVENT_CQ_ERR,
    IBV_EVENT_DEVICE_FATAL, IBV_EVENT_GID_CHANGE, IBV_EVENT_LID_CHANGE, IBV_EVENT_PORT_ERR,
    IBV_EVENT_QP_ACCESS_ERR, IBV_EVENT_QP_FATAL, IBV_EVENT_QP_LAST_WQE_REACHED,
    IBV_EVENT_QP_REQ_ERR, IBV_LINK_LAYER_ETHERNET, IBV_LINK_LAYER_INFINIBAND, IBV_PORT_ACTIVE,
    IBV_QPF_GRH_REQUIRED, IBV_QPS_ERR, IBV_QPS_INIT, IBV_QPS_RTR, IBV_QPS_RTS, IBV_QPT_RC,
    IBV_QP_ACCESS_FLAGS, IBV_QP_AV, IBV_QP_DEST_QPN, IBV_QP_MAX_DEST_RD_ATOMIC,
    IBV_QP_MAX_QP_RD_ATOMIC, IBV_QP_MIN_RNR_TIMER, IBV_QP_PATH_MTU, IBV_QP_PKEY_INDEX, IBV_QP_PORT,
    IBV_QP_RETRY_CNT, IBV_QP_RNR_RETRY, IBV_QP_RQ_PSN, IBV_QP_SQ_PSN, IBV_QP_STATE, IBV_QP_TIMEOUT,
    IBV_SEND_SIGNALED, IBV_WC_RECV, IBV_WC_SUCCESS, IBV_WC_WITH_IMM, IBV_WC_WR_FLUSH_ERR,
    IBV_WR_RDMA_READ, IBV_WR_RDMA_WRITE, IBV_WR_SEND_WITH_IMM,
};
use crate::gid::{
    gid_to_ip, is_efa_device, is_eligible_gid_ip, mtu_enum_to_bytes, port_speed_gbps,
    query_memlock_limit_bytes, query_proc_hugepages, read_sysfs_gid_meta, read_sysfs_numa_node,
    select_roce_v2_gid, GidSlotCandidate, SelectedGid,
};
use curvine_rdma::cq_reactor::unix_fd::{AsyncChannelFd, ChannelDrainState};
use curvine_rdma::topology::same_subnet;
use curvine_rdma::{
    pack_wr_id, unpack_wr_id, BackendKind, BackendProbeReport, CompletionFuture, ControlFuture,
    CqEvent, CqNotifyFuture, CqReactor, CqReactorConfig, CqReactorHandle, CqSource, DrainTrigger,
    EndpointSide, ImmEvent, MemKind, RailInfo, RdmaBackend, RdmaEndpoint, RdmaError,
    RdmaPendingEndpoint, RdmaReadReq, RdmaResult, RdmaWriteReq, RegisteredMr, VerbsHandshakeBlob,
    WaiterTable, VERBS_HANDSHAKE_LEN,
};
use libc::c_int;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::CStr;
use std::net::IpAddr;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar};
use std::task::{Context, Poll, Waker};

const DEFAULT_MAX_ENDPOINTS_PER_RAIL: usize = 4096;
const RECV_WR_SLOT_SENTINEL: u32 = 0x00ff_ffff;
const UNSIGNALED_WR_SLOT_SENTINEL: u32 = 0x00ff_fffe;
const DEFAULT_QP_TIMEOUT: u8 = 14; // 4.096 us * 2^14 ~= 67ms
const DEFAULT_QP_RETRY_CNT: u8 = 7;
// `7` in IB RC means infinite RNR retries; `6` retries cleanly (~ms) and still bounds true RQ starvation.
const DEFAULT_QP_RNR_RETRY: u8 = 6;
// `VerbsHandshakeBlob` is fixed-layout (36B) and does not negotiate responder RD_ATOMIC depth;
// cap both `max_rd_atomic` and `max_dest_rd_atomic` to the conservative floor `1` guaranteed
// by `discover_eligible_ports` (`max_qp_rd_atom > 0 && max_qp_init_rd_atom > 0`).
const MAX_QP_RD_ATOMIC: i32 = 1;

fn classify_verbs_alloc_err(err: std::io::Error, what: &str) -> RdmaError {
    match err.raw_os_error() {
        Some(libc::ENOMEM) | Some(libc::EPERM) => RdmaError::MemlockInsufficient(format!(
            "{what} failed ({err}); memlock_limit={:?}",
            query_memlock_limit_bytes()
        )),
        _ => RdmaError::Io(err),
    }
}

struct SafeDeviceList {
    lib: Arc<VerbsLibrary>,
    ptr: *mut *mut ibv_device,
    len: usize,
}

impl Drop for SafeDeviceList {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            // SAFETY: `self.ptr` came from `ibv_get_device_list`.
            unsafe {
                (self.lib.free_device_list)(self.ptr);
            }
        }
    }
}

impl SafeDeviceList {
    fn open(lib: &Arc<VerbsLibrary>) -> RdmaResult<Self> {
        let mut count: c_int = 0;
        let ptr = unsafe { (lib.get_device_list)(&mut count) };
        if ptr.is_null() || count <= 0 {
            if !ptr.is_null() {
                unsafe { (lib.free_device_list)(ptr) };
            }
            return Err(RdmaError::NoDevice(
                "no InfiniBand/RoCE devices returned by ibv_get_device_list".to_string(),
            ));
        }
        Ok(Self {
            lib: Arc::clone(lib),
            ptr,
            len: count as usize,
        })
    }

    fn devices(&self) -> &[*mut ibv_device] {
        // SAFETY: `self.ptr` holds `self.len` valid `ibv_device` pointers.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

struct SafeContext {
    lib: Arc<VerbsLibrary>,
    ptr: NonNull<ibv_context>,
}

unsafe impl Send for SafeContext {}
unsafe impl Sync for SafeContext {}

impl Drop for SafeContext {
    fn drop(&mut self) {
        unsafe {
            let _ = (self.lib.close_device)(self.ptr.as_ptr());
        }
    }
}

struct SafePd {
    lib: Arc<VerbsLibrary>,
    ptr: NonNull<ibv_pd>,
}

unsafe impl Send for SafePd {}
unsafe impl Sync for SafePd {}

impl Drop for SafePd {
    fn drop(&mut self) {
        unsafe {
            let _ = (self.lib.dealloc_pd)(self.ptr.as_ptr());
        }
    }
}

struct SafeCompChannel {
    lib: Arc<VerbsLibrary>,
    ptr: NonNull<ibv_comp_channel>,
}

unsafe impl Send for SafeCompChannel {}
unsafe impl Sync for SafeCompChannel {}

impl Drop for SafeCompChannel {
    fn drop(&mut self) {
        unsafe {
            let _ = (self.lib.destroy_comp_channel)(self.ptr.as_ptr());
        }
    }
}

struct SafeCq {
    lib: Arc<VerbsLibrary>,
    ptr: NonNull<ibv_cq>,
}

unsafe impl Send for SafeCq {}
unsafe impl Sync for SafeCq {}

impl Drop for SafeCq {
    fn drop(&mut self) {
        unsafe {
            let _ = (self.lib.destroy_cq)(self.ptr.as_ptr());
        }
    }
}

struct SafeQp {
    lib: Arc<VerbsLibrary>,
    ptr: Option<NonNull<ibv_qp>>,
}

unsafe impl Send for SafeQp {}
unsafe impl Sync for SafeQp {}

impl SafeQp {
    fn try_destroy(&mut self) -> Result<(), c_int> {
        let Some(ptr) = self.ptr.take() else {
            return Ok(());
        };
        let rc = unsafe { (self.lib.destroy_qp)(ptr.as_ptr()) };
        if rc == 0 {
            Ok(())
        } else {
            self.ptr = Some(ptr);
            Err(rc)
        }
    }
}

impl Drop for SafeQp {
    fn drop(&mut self) {
        for _ in 0..5 {
            match self.try_destroy() {
                Ok(()) => return,
                Err(libc::EBUSY) => std::thread::yield_now(),
                Err(rc) => {
                    tracing::error!(
                        rc,
                        "ibv_destroy_qp failed during SafeQp drop; retaining ibv_qp handle fail-closed"
                    );
                    let _ = self.ptr.take();
                    return;
                }
            }
        }
        tracing::error!(
            "ibv_destroy_qp remained EBUSY during SafeQp drop; retaining ibv_qp handle fail-closed"
        );
        let _ = self.ptr.take();
    }
}

struct SafeMr {
    lib: Arc<VerbsLibrary>,
    ptr: Mutex<Option<NonNull<ibv_mr>>>,
}

unsafe impl Send for SafeMr {}
unsafe impl Sync for SafeMr {}

impl SafeMr {
    fn new(lib: Arc<VerbsLibrary>, ptr: NonNull<ibv_mr>) -> Self {
        Self {
            lib,
            ptr: Mutex::new(Some(ptr)),
        }
    }

    fn try_deregister(&self) -> RdmaResult<()> {
        let mut guard = self.ptr.lock();
        let Some(ptr) = *guard else {
            return Ok(());
        };
        let mut last_err = None;
        for _ in 0..5 {
            let rc = unsafe { (self.lib.dereg_mr)(ptr.as_ptr()) };
            if rc == 0 {
                *guard = None;
                return Ok(());
            }
            let err = if rc > 0 {
                std::io::Error::from_raw_os_error(rc)
            } else {
                std::io::Error::last_os_error()
            };
            let retry_busy = matches!(err.raw_os_error(), Some(libc::EBUSY));
            last_err = Some(err);
            if retry_busy {
                std::thread::yield_now();
            } else {
                break;
            }
        }
        Err(RdmaError::Io(last_err.unwrap_or_else(|| {
            std::io::Error::other("ibv_dereg_mr failed")
        })))
    }

    fn is_live(&self) -> bool {
        self.ptr.lock().is_some()
    }
}

impl Drop for SafeMr {
    fn drop(&mut self) {
        if let Err(err) = self.try_deregister() {
            tracing::error!(
                error = %err,
                "ibv_dereg_mr failed during SafeMr drop; retaining ibv_mr pointer fail-closed"
            );
            // Retain `ptr` unfreed rather than retrying invalid handles later.
            let _ = self.ptr.lock().take();
        }
    }
}

struct VerbsMr {
    mr: Option<SafeMr>,
    rail: Arc<VerbsRailInner>,
    rail_index: u32,
    addr: u64,
    len: usize,
    lkey: u32,
    rkey: u64,
    mem_kind: MemKind,
}

impl Drop for VerbsMr {
    fn drop(&mut self) {
        if let Some(mr) = self.mr.take() {
            if let Err(err) = mr.try_deregister() {
                tracing::error!(
                    addr = self.addr,
                    len = self.len,
                    error = %err,
                    "ibv_dereg_mr failed during VerbsMr drop; deferring MR to rail cleanup"
                );
                if mr.is_live() {
                    self.rail.deferred_mrs.lock().push(mr);
                }
            }
        }
    }
}

impl RegisteredMr for VerbsMr {
    fn rail_index(&self) -> u32 {
        self.rail_index
    }

    fn addr(&self) -> u64 {
        self.addr
    }

    fn len(&self) -> usize {
        self.len
    }

    fn lkey(&self) -> u32 {
        self.lkey
    }

    fn rkey(&self) -> u64 {
        self.rkey
    }

    fn mem_kind(&self) -> MemKind {
        self.mem_kind
    }

    fn try_deregister(&self) -> RdmaResult<()> {
        match &self.mr {
            Some(mr) => mr.try_deregister(),
            None => Ok(()),
        }
    }
}

/// Lock-free split budget bounding total in-flight WQEs + pending CQEs against hardware CQ
/// capacity while isolating receive pre-post limits so active sends using their reserved headroom
/// never block concurrent receive replenishment.
struct CqBudget {
    capacity: usize,
    #[cfg(test)]
    send_headroom: usize,
    max_recv_budget: usize,
    /// Packed `(send_in_flight << 32) | recv_in_flight`.
    counts: AtomicU64,
}

impl CqBudget {
    fn pack(send: usize, recv: usize) -> u64 {
        ((send as u64) << 32) | (recv as u64 & 0xffff_ffff)
    }

    fn unpack(val: u64) -> (usize, usize) {
        (
            ((val >> 32) & 0xffff_ffff) as usize,
            (val & 0xffff_ffff) as usize,
        )
    }

    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1).min(u32::MAX as usize);
        let send_headroom = match cap {
            0..=2 => cap,
            3 => 2,
            _ => (cap / 4).max(2).min(cap - 1),
        };
        let max_recv_budget = cap.saturating_sub(send_headroom);
        Self {
            capacity: cap,
            #[cfg(test)]
            send_headroom,
            max_recv_budget,
            counts: AtomicU64::new(0),
        }
    }

    fn in_flight(&self) -> usize {
        let (s, r) = Self::unpack(self.counts.load(Ordering::Acquire));
        s.saturating_add(r)
    }

    fn try_reserve(&self, count: usize) -> RdmaResult<()> {
        if count == 0 {
            return Ok(());
        }
        let mut cur = self.counts.load(Ordering::Acquire);
        loop {
            let (s, r) = Self::unpack(cur);
            if s.saturating_add(r).saturating_add(count) > self.capacity {
                return Err(RdmaError::PoolExhausted);
            }
            let next = Self::pack(s + count, r);
            match self
                .counts
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn try_reserve_recv(&self, count: usize) -> RdmaResult<()> {
        if count == 0 {
            return Ok(());
        }
        let mut cur = self.counts.load(Ordering::Acquire);
        loop {
            let (s, r) = Self::unpack(cur);
            if r.saturating_add(count) > self.max_recv_budget
                || s.saturating_add(r).saturating_add(count) > self.capacity
            {
                return Err(RdmaError::PoolExhausted);
            }
            let next = Self::pack(s, r + count);
            match self
                .counts
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn release_send(&self, count: usize) {
        self.release_split(count, 0);
    }

    fn release_recv(&self, count: usize) {
        self.release_split(0, count);
    }

    fn release_split(&self, send_count: usize, recv_count: usize) {
        if send_count == 0 && recv_count == 0 {
            return;
        }
        let mut cur = self.counts.load(Ordering::Acquire);
        loop {
            let (s, r) = Self::unpack(cur);
            debug_assert!(s >= send_count && r >= recv_count);
            let next = Self::pack(s.saturating_sub(send_count), r.saturating_sub(recv_count));
            match self
                .counts
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

enum SlotState {
    Free,
    Reserved {
        gen: u16,
        qp_num: Option<u32>,
        async_fatal: Option<String>,
    },
    Active {
        gen: u16,
        qp_num: u32,
        ep: Arc<VerbsEndpointState>,
    },
    /// Non-reusable tombstone retaining neither `Arc<VerbsEndpointState>` (so `VerbsRailInner`
    /// never forms an ownership cycle) nor free-list eligibility while a live QP persists.
    Retired {
        gen: u16,
    },
}

struct SlotEntry {
    next_gen: u16,
    state: SlotState,
}

struct EndpointRegistry {
    slots: Vec<SlotEntry>,
    qp_to_slot: HashMap<u32, (u32, u16)>,
    free_indices: VecDeque<u32>,
}

impl EndpointRegistry {
    fn new(max_endpoints: usize) -> Self {
        let mut slots = Vec::with_capacity(max_endpoints);
        let mut free_indices = VecDeque::with_capacity(max_endpoints);
        for idx in 0..max_endpoints {
            slots.push(SlotEntry {
                next_gen: 1,
                state: SlotState::Free,
            });
            free_indices.push_back(idx as u32);
        }
        Self {
            slots,
            qp_to_slot: HashMap::new(),
            free_indices,
        }
    }

    fn reserve(&mut self) -> RdmaResult<(u32, u16)> {
        while let Some(idx) = self.free_indices.pop_front() {
            let entry = &mut self.slots[idx as usize];
            if entry.next_gen == 0 || !matches!(entry.state, SlotState::Free) {
                continue;
            }
            let gen = entry.next_gen;
            entry.next_gen = gen.wrapping_add(1);
            entry.state = SlotState::Reserved {
                gen,
                qp_num: None,
                async_fatal: None,
            };
            return Ok((idx, gen));
        }
        Err(RdmaError::PoolExhausted)
    }

    fn attach_pending_qp(&mut self, endpoint_idx: u32, generation_tag: u16, qp_num: u32) {
        if let Some(slot) = self.slots.get_mut(endpoint_idx as usize) {
            if let SlotState::Reserved {
                gen,
                qp_num: slot_qpn,
                ..
            } = &mut slot.state
            {
                if *gen == generation_tag {
                    *slot_qpn = Some(qp_num);
                    self.qp_to_slot
                        .insert(qp_num, (endpoint_idx, generation_tag));
                }
            }
        }
    }

    fn record_async_qp_fatal(
        &mut self,
        qp_num: u32,
        reason: &str,
    ) -> Option<Arc<VerbsEndpointState>> {
        let &(ep_idx, gen) = self.qp_to_slot.get(&qp_num)?;
        let slot = self.slots.get_mut(ep_idx as usize)?;
        match &mut slot.state {
            SlotState::Active {
                gen: slot_gen, ep, ..
            } if *slot_gen == gen => Some(Arc::clone(ep)),
            SlotState::Reserved {
                gen: slot_gen,
                async_fatal,
                ..
            } if *slot_gen == gen => {
                if async_fatal.is_none() {
                    *async_fatal = Some(reason.to_string());
                }
                None
            }
            _ => None,
        }
    }

    fn install(
        &mut self,
        endpoint_idx: u32,
        generation_tag: u16,
        ep: Arc<VerbsEndpointState>,
    ) -> RdmaResult<()> {
        let Some(slot) = self.slots.get_mut(endpoint_idx as usize) else {
            return Err(RdmaError::QpFatal(
                "endpoint registry slot missing".to_string(),
            ));
        };
        if let SlotState::Reserved {
            gen, async_fatal, ..
        } = &mut slot.state
        {
            if *gen == generation_tag {
                if let Some(reason) = async_fatal.take() {
                    return Err(RdmaError::QpFatal(reason));
                }
                let qp_num = ep.qp_num;
                self.qp_to_slot
                    .insert(qp_num, (endpoint_idx, generation_tag));
                slot.state = SlotState::Active {
                    gen: generation_tag,
                    qp_num,
                    ep,
                };
                return Ok(());
            }
        }
        Err(RdmaError::QpFatal(
            "endpoint slot reservation no longer active".to_string(),
        ))
    }

    fn remove_if_matches(
        &mut self,
        endpoint_idx: u32,
        generation_tag: u16,
    ) -> Option<Arc<VerbsEndpointState>> {
        let slot = self.slots.get_mut(endpoint_idx as usize)?;
        match std::mem::replace(&mut slot.state, SlotState::Free) {
            SlotState::Reserved { gen, qp_num, .. } if gen == generation_tag => {
                if let Some(qpn) = qp_num {
                    if self.qp_to_slot.get(&qpn) == Some(&(endpoint_idx, generation_tag)) {
                        self.qp_to_slot.remove(&qpn);
                    }
                }
                if slot.next_gen != 0 {
                    self.free_indices.push_back(endpoint_idx);
                }
                None
            }
            SlotState::Active { gen, qp_num, ep } if gen == generation_tag => {
                if self.qp_to_slot.get(&qp_num) == Some(&(endpoint_idx, generation_tag)) {
                    self.qp_to_slot.remove(&qp_num);
                }
                if slot.next_gen != 0 {
                    self.free_indices.push_back(endpoint_idx);
                }
                Some(ep)
            }
            SlotState::Retired { gen } if gen == generation_tag => {
                if slot.next_gen != 0 {
                    self.free_indices.push_back(endpoint_idx);
                }
                None
            }
            other => {
                // Generation mismatch or already `Free`: restore state and never double-push!
                slot.state = other;
                None
            }
        }
    }

    fn retire_to_tombstone_if_matches(&mut self, endpoint_idx: u32, generation_tag: u16) {
        let Some(slot) = self.slots.get_mut(endpoint_idx as usize) else {
            return;
        };
        match &slot.state {
            SlotState::Reserved { gen, qp_num, .. } if *gen == generation_tag => {
                if let Some(qpn) = qp_num {
                    if self.qp_to_slot.get(qpn) == Some(&(endpoint_idx, generation_tag)) {
                        self.qp_to_slot.remove(qpn);
                    }
                }
                slot.state = SlotState::Retired {
                    gen: generation_tag,
                };
            }
            SlotState::Active { gen, qp_num, .. } if *gen == generation_tag => {
                if self.qp_to_slot.get(qp_num) == Some(&(endpoint_idx, generation_tag)) {
                    self.qp_to_slot.remove(qp_num);
                }
                slot.state = SlotState::Retired {
                    gen: generation_tag,
                };
            }
            _ => {}
        }
    }

    fn reclaim_retired_if_matches(&mut self, endpoint_idx: u32, generation_tag: u16) -> bool {
        let Some(slot) = self.slots.get_mut(endpoint_idx as usize) else {
            return false;
        };
        if matches!(slot.state, SlotState::Retired { gen } if gen == generation_tag) {
            slot.state = SlotState::Free;
            if slot.next_gen != 0 {
                self.free_indices.push_back(endpoint_idx);
            }
            true
        } else {
            false
        }
    }

    fn remove_qp_mapping_if_matches(
        &mut self,
        qp_num: u32,
        endpoint_idx: u32,
        generation_tag: u16,
    ) {
        if self.qp_to_slot.get(&qp_num) == Some(&(endpoint_idx, generation_tag)) {
            self.qp_to_slot.remove(&qp_num);
        }
    }

    fn lookup_by_qp_num(&self, qp_num: u32) -> Option<Arc<VerbsEndpointState>> {
        let &(ep_idx, gen) = self.qp_to_slot.get(&qp_num)?;
        let slot = self.slots.get(ep_idx as usize)?;
        match &slot.state {
            SlotState::Active {
                gen: slot_gen, ep, ..
            } if *slot_gen == gen => Some(Arc::clone(ep)),
            _ => None,
        }
    }

    #[cfg(test)]
    fn is_slot_active_or_reserved(&self, endpoint_idx: u32, generation_tag: u16) -> bool {
        let Some(slot) = self.slots.get(endpoint_idx as usize) else {
            return false;
        };
        match &slot.state {
            SlotState::Reserved { gen, .. } | SlotState::Active { gen, .. } => {
                *gen == generation_tag
            }
            SlotState::Free | SlotState::Retired { .. } => false,
        }
    }

    #[cfg(test)]
    fn ep_qp_destroyed_flag(
        &self,
        endpoint_idx: u32,
        generation_tag: u16,
    ) -> Option<Arc<AtomicBool>> {
        let slot = self.slots.get(endpoint_idx as usize)?;
        match &slot.state {
            SlotState::Active { gen, ep, .. } if *gen == generation_tag => {
                Some(Arc::clone(&ep.qp_destroyed))
            }
            _ => None,
        }
    }

    fn drain_all(&mut self) -> Vec<Arc<VerbsEndpointState>> {
        let mut drained = Vec::new();
        self.qp_to_slot.clear();
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if matches!(slot.state, SlotState::Active { .. }) {
                if let SlotState::Active { ep, .. } =
                    std::mem::replace(&mut slot.state, SlotState::Free)
                {
                    drained.push(ep);
                    if slot.next_gen != 0 {
                        self.free_indices.push_back(idx as u32);
                    }
                }
            }
        }
        drained
    }
}

/// Shared lifetime anchor for kernel/libibverbs rail objects used by both `VerbsRailInner` and
/// `VerbsCqSource`. Holding an `Arc<VerbsDeviceCore>` inside `VerbsCqSource` guarantees that `cq`,
/// `comp_channel`, `pd`, `ctx`, and `lib` remain valid for the entire duration of `CqReactor::run`,
/// even if `VerbsRailInner::drop` runs on the CQ thread before reactor shutdown finishes.
struct VerbsDeviceCore {
    // Field drop order matters: destroy CQ -> CompChannel -> PD -> Context -> close VerbsLibrary.
    cq: SafeCq,
    comp_channel: SafeCompChannel,
    pd: SafePd,
    _ctx: SafeContext,
    lib: Arc<VerbsLibrary>,
    /// Odd while `VerbsCqSource::poll_batch` is inspecting an `ibv_wc` batch; even otherwise.
    /// Teardown waits for an active odd epoch to finish before destroying a QP so stale CQEs can
    /// never collide with a newly activated endpoint reusing the same QPN and registry index.
    poll_epoch: AtomicU64,
}

thread_local! {
    static IN_VERBS_CQ_POLL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct PollEpochGuard<'a> {
    epoch: &'a AtomicU64,
    prev_in_poll: bool,
}
impl<'a> PollEpochGuard<'a> {
    fn enter(epoch: &'a AtomicU64) -> Self {
        let prev_in_poll = IN_VERBS_CQ_POLL.with(|flag| flag.replace(true));
        epoch.fetch_add(1, Ordering::AcqRel);
        Self {
            epoch,
            prev_in_poll,
        }
    }
}
impl Drop for PollEpochGuard<'_> {
    fn drop(&mut self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        IN_VERBS_CQ_POLL.with(|flag| flag.set(self.prev_in_poll));
    }
}

#[derive(Default)]
struct TeardownQueueState {
    shutdown: bool,
    pending: VecDeque<(Arc<VerbsEndpointState>, u8)>,
    delayed: Vec<(std::sync::Weak<VerbsEndpointState>, std::time::Instant, u8)>,
    deferred_qp_retry: Option<(std::sync::Weak<VerbsRailInner>, std::time::Instant, u8)>,
}

struct TeardownQueue {
    state: std::sync::Mutex<TeardownQueueState>,
    cv: Condvar,
}

impl TeardownQueue {
    fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(TeardownQueueState::default()),
            cv: Condvar::new(),
        }
    }

    fn enqueue(&self, ep: Arc<VerbsEndpointState>, retry_attempt: u8) {
        let mut st = self.state.lock().unwrap();
        if !st.shutdown {
            st.pending.push_back((ep, retry_attempt));
            self.cv.notify_one();
        }
    }

    fn enqueue_delayed(
        &self,
        ep: std::sync::Weak<VerbsEndpointState>,
        delay: std::time::Duration,
        retry_attempt: u8,
    ) {
        let mut st = self.state.lock().unwrap();
        if !st.shutdown {
            st.delayed
                .push((ep, std::time::Instant::now() + delay, retry_attempt));
            self.cv.notify_one();
        }
    }

    fn schedule_deferred_qp_retry(
        &self,
        rail: std::sync::Weak<VerbsRailInner>,
        delay: std::time::Duration,
        attempt: u8,
    ) {
        let mut st = self.state.lock().unwrap();
        if st.shutdown {
            return;
        }
        let target = std::time::Instant::now() + delay;
        match &mut st.deferred_qp_retry {
            Some((existing_rail, existing_at, existing_attempt)) => {
                if target < *existing_at {
                    *existing_rail = rail;
                    *existing_at = target;
                    *existing_attempt = attempt;
                }
            }
            slot @ None => {
                *slot = Some((rail, target, attempt));
            }
        }
        self.cv.notify_one();
    }

    fn shutdown(&self) {
        let mut st = self.state.lock().unwrap();
        st.shutdown = true;
        st.delayed.clear();
        st.deferred_qp_retry = None;
        self.cv.notify_all();
    }
}

/// Drops detached `Arc<VerbsEndpointState>` off the CQ reactor thread so `VerbsRailInner::drop`
/// never attempts to self-join the CQ thread or destroy `SafeCq` from inside `poll_batch`.
fn defer_drop_endpoint_off_cq(ep: Arc<VerbsEndpointState>) {
    let _ = std::thread::Builder::new()
        .name("curvine-verbs-ep-drop".to_string())
        .spawn(move || {
            drop(ep);
        });
}

struct VerbsCqSource {
    core: Arc<VerbsDeviceCore>,
    async_fd: AsyncChannelFd,
    registry: Arc<Mutex<EndpointRegistry>>,
    cq_budget: Arc<CqBudget>,
    unacked_events: AtomicU32,
}

unsafe impl Send for VerbsCqSource {}
unsafe impl Sync for VerbsCqSource {}

impl VerbsCqSource {
    fn ack_pending(&self) {
        let count = self.unacked_events.swap(0, Ordering::AcqRel);
        if count > 0 {
            // SAFETY: `self.core.cq` is live while `VerbsCqSource` holds `Arc<VerbsDeviceCore>`.
            unsafe {
                (self.core.lib.ack_cq_events)(self.core.cq.ptr.as_ptr(), count);
            }
        }
    }

    fn drain_comp_channel_nonblock(&self) -> RdmaResult<ChannelDrainState> {
        let mut drained_any = false;
        loop {
            let mut ev_cq: *mut ibv_cq = std::ptr::null_mut();
            let mut cq_ctx: *mut libc::c_void = std::ptr::null_mut();
            let rc = unsafe {
                (self.core.lib.get_cq_event)(
                    self.core.comp_channel.ptr.as_ptr(),
                    &mut ev_cq,
                    &mut cq_ctx,
                )
            };
            if rc == 0 {
                drained_any = true;
                self.unacked_events.fetch_add(1, Ordering::AcqRel);
                continue;
            }
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(e) if e == libc::EAGAIN || e == libc::EWOULDBLOCK => {
                    self.ack_pending();
                    return Ok(if drained_any {
                        ChannelDrainState::Drained
                    } else {
                        ChannelDrainState::StaleReady
                    });
                }
                _ => {
                    self.ack_pending();
                    return Err(RdmaError::Io(err));
                }
            }
        }
    }

    fn release_if_dropped_and_settled(&self, ep: Arc<VerbsEndpointState>) {
        if !ep.handle_dropped.load(Ordering::Acquire) {
            return;
        }
        let settled = ep.submit_lock.lock().qp_quiesced;
        if settled {
            let ep_idx = ep.endpoint_idx;
            let gen_tag = ep.generation_tag;
            // Drop the caller's stack reference BEFORE handing the registry's `Arc` off-thread so
            // `curvine-verbs-cq-N` cannot race with `curvine-verbs-ep-drop` to drop the last ref.
            drop(ep);
            if let Some(removed) = self.registry.lock().remove_if_matches(ep_idx, gen_tag) {
                defer_drop_endpoint_off_cq(removed);
            }
        }
    }
}

impl Drop for VerbsCqSource {
    fn drop(&mut self) {
        self.ack_pending();
    }
}

impl CqSource for VerbsCqSource {
    fn poll_batch(&self, out: &mut Vec<CqEvent>, max_batch: usize) -> RdmaResult<usize> {
        let _epoch_guard = PollEpochGuard::enter(&self.core.poll_epoch);
        let mut harvested = 0usize;
        let max_batch = max_batch.max(1);
        let mut wcs = [ibv_wc::default(); 64];

        // Bound polling by ALL harvested completions (`max_batch`) so continuous send/read/flush
        // traffic yields cooperatively, obeys reactor shutdown checks, and reports real activity.
        while harvested < max_batch {
            let want = (max_batch - harvested).clamp(1, 64);
            let rc = unsafe {
                self.core
                    .lib
                    .poll_cq(self.core.cq.ptr.as_ptr(), want as c_int, wcs.as_mut_ptr())
            };
            if rc < 0 {
                return Err(RdmaError::QpFatal(format!(
                    "ibv_poll_cq failed with rc={rc}"
                )));
            }
            let n = rc as usize;
            if n == 0 {
                break;
            }
            for wc in &wcs[..n] {
                harvested += 1;
                let (wc_gen, wc_ep_idx, waiter_slot) = unpack_wr_id(wc.wr_id);
                let ep_opt = self.registry.lock().lookup_by_qp_num(wc.qp_num);
                let Some(ep) = ep_opt else {
                    out.push(CqEvent::WorkCompletion {
                        wr_id: u64::MAX,
                        result: Ok(()),
                    });
                    continue;
                };

                // Reject stale CQEs harvested right before QP teardown/number-reuse so they never
                // mutate a newly activated endpoint sharing `qp_num`.
                let is_sentinel = waiter_slot == RECV_WR_SLOT_SENTINEL
                    || waiter_slot == UNSIGNALED_WR_SLOT_SENTINEL;
                if wc_ep_idx != ep.endpoint_idx || (is_sentinel && wc_gen != ep.generation_tag) {
                    tracing::debug!(
                        qp_num = wc.qp_num,
                        wc_ep_idx,
                        wc_gen,
                        ep_idx = ep.endpoint_idx,
                        ep_gen = ep.generation_tag,
                        waiter_slot,
                        "dropping stale CQE for retired endpoint / reused QP number"
                    );
                    out.push(CqEvent::WorkCompletion {
                        wr_id: u64::MAX,
                        result: Ok(()),
                    });
                    continue;
                }

                // On non-SUCCESS WC, libibverbs only guarantees `wr_id`, `status`, `qp_num`, and
                // `vendor_err` (`opcode` may be undefined); rely on `waiter_slot` sentinels only.
                if wc.status != IBV_WC_SUCCESS {
                    match waiter_slot {
                        RECV_WR_SLOT_SENTINEL => {
                            ep.on_recv_cqe(wc.status);
                            self.release_if_dropped_and_settled(ep);
                        }
                        UNSIGNALED_WR_SLOT_SENTINEL => {
                            ep.on_unsignaled_cqe_error(format!(
                                "unsignaled RDMA WR failed on qp_num={}: status={} vendor_err=0x{:x}",
                                wc.qp_num,
                                self.core.lib.format_wc_status(wc.status),
                                wc.vendor_err
                            ));
                            self.release_if_dropped_and_settled(ep);
                        }
                        _ => {
                            let msg = format!(
                                "verbs WC error on qp_num={}: status={} vendor_err=0x{:x}",
                                wc.qp_num,
                                self.core.lib.format_wc_status(wc.status),
                                wc.vendor_err
                            );
                            ep.on_send_cqe_harvested(wc.wr_id, Err(RdmaError::QpFatal(msg)));
                            self.release_if_dropped_and_settled(ep);
                        }
                    }
                    out.push(CqEvent::WorkCompletion {
                        wr_id: u64::MAX,
                        result: Ok(()),
                    });
                    continue;
                }

                // `wc.status == IBV_WC_SUCCESS`: `wc.opcode` and `wc.wc_flags` are guaranteed valid.
                if (wc.opcode & IBV_WC_RECV) != 0 || waiter_slot == RECV_WR_SLOT_SENTINEL {
                    ep.on_recv_cqe(IBV_WC_SUCCESS);
                    if (wc.wc_flags & IBV_WC_WITH_IMM) != 0 {
                        // Deliver immediate-data fences synchronously in exact hardware CQ order so
                        // a later error CQE on the same QP cannot overtake an earlier RECV_WITH_IMM
                        // in `RecvImmMailbox` before batch dispatch runs.
                        ep.deliver_imm(ImmEvent {
                            seq_id: u32::from_be(wc.imm_data),
                        });
                    }
                    out.push(CqEvent::WorkCompletion {
                        wr_id: u64::MAX,
                        result: Ok(()),
                    });
                    self.release_if_dropped_and_settled(ep);
                    continue;
                }

                if waiter_slot == UNSIGNALED_WR_SLOT_SENTINEL {
                    ep.on_unsignaled_cqe_error("unexpected unsignaled WR CQE".to_string());
                    self.release_if_dropped_and_settled(ep);
                    out.push(CqEvent::WorkCompletion {
                        wr_id: u64::MAX,
                        result: Ok(()),
                    });
                    continue;
                }

                ep.on_send_cqe_harvested(wc.wr_id, Ok(()));
                self.release_if_dropped_and_settled(ep);
                out.push(CqEvent::WorkCompletion {
                    wr_id: u64::MAX,
                    result: Ok(()),
                });
            }
            if n < want {
                break;
            }
        }

        Ok(harvested)
    }

    fn in_flight_count(&self) -> usize {
        self.cq_budget.in_flight()
    }

    fn arm_notification(&self) -> RdmaResult<()> {
        let rc = unsafe { self.core.lib.req_notify_cq(self.core.cq.ptr.as_ptr(), 0) };
        if rc != 0 {
            return Err(RdmaError::QpFatal(format!(
                "ibv_req_notify_cq failed with rc={rc}"
            )));
        }
        Ok(())
    }

    fn wait_notified(&self) -> CqNotifyFuture<'_> {
        Box::pin(async move {
            self.async_fd
                .wait_and_drain(|| self.drain_comp_channel_nonblock())
                .await
        })
    }

    fn try_ack_notification(&self) -> RdmaResult<()> {
        let _ = self.drain_comp_channel_nonblock()?;
        Ok(())
    }
}

struct DiscoveredPort {
    dev: *mut ibv_device,
    dev_name: String,
    dev_attr: ibv_device_attr,
    port_num: u8,
    port_attr: ibv_port_attr,
    selected_gid: SelectedGid,
    numa_node: Option<i32>,
}

impl DiscoveredPort {
    fn to_rail_info(&self, rail_index: u32) -> RailInfo {
        let active_mtu_enum = (self.port_attr.active_mtu as u8).clamp(1, 5);
        RailInfo {
            rail_index,
            device_name: self.dev_name.clone(),
            port_num: self.port_num,
            gid_index: self.selected_gid.gid_index,
            gid: self.selected_gid.gid,
            lid: if self.selected_gid.roce_v2 {
                0
            } else {
                self.port_attr.lid
            },
            active_mtu_bytes: mtu_enum_to_bytes(active_mtu_enum),
            active_mtu_enum,
            active_speed_gbps: port_speed_gbps(
                self.port_attr.active_width,
                self.port_attr.active_speed,
            ),
            max_mr_size: self.dev_attr.max_mr_size,
            numa_node: self.numa_node,
            local_ip: self.selected_gid.local_ip,
            roce_v2: self.selected_gid.roce_v2,
        }
    }
}

/// Shared port discovery invoked identically by both `VerbsBackend::new` and `probe_environment`,
/// guaranteeing identical multi-port and multi-device rail enumeration and indices.
fn discover_eligible_ports(
    lib: &Arc<VerbsLibrary>,
    dev_list: &SafeDeviceList,
    config: &VerbsConfig,
    sysfs_root: &Path,
) -> Vec<DiscoveredPort> {
    let mut ports = Vec::new();
    for &dev in dev_list.devices() {
        if dev.is_null() {
            continue;
        }
        let name_ptr = unsafe { (lib.get_device_name)(dev) };
        if name_ptr.is_null() {
            continue;
        }
        let dev_name = unsafe { CStr::from_ptr(name_ptr) }
            .to_string_lossy()
            .into_owned();
        if config.exclude_efa && is_efa_device(&dev_name) {
            tracing::debug!(device = %dev_name, "skipping EFA device on verbs backend");
            continue;
        }
        let ctx_raw = unsafe { (lib.open_device)(dev) };
        let Some(ctx_ptr) = NonNull::new(ctx_raw) else {
            continue;
        };
        let _ctx = SafeContext {
            lib: Arc::clone(lib),
            ptr: ctx_ptr,
        };
        let mut dev_attr: ibv_device_attr = unsafe { std::mem::zeroed() };
        if unsafe { (lib.query_device)(ctx_ptr.as_ptr(), &mut dev_attr) } != 0 {
            continue;
        }
        if dev_attr.max_qp_rd_atom <= 0 || dev_attr.max_qp_init_rd_atom <= 0 {
            tracing::debug!(
                device = %dev_name,
                max_qp_rd_atom = dev_attr.max_qp_rd_atom,
                max_qp_init_rd_atom = dev_attr.max_qp_init_rd_atom,
                "skipping HCA without RC RDMA_READ responder/initiator capability"
            );
            continue;
        }
        let numa_node = read_sysfs_numa_node(sysfs_root, &dev_name);

        for port_num in 1..=dev_attr.phys_port_cnt {
            let mut port_attr = ibv_port_attr::default();
            if unsafe { (lib.query_port)(ctx_ptr.as_ptr(), port_num, &mut port_attr) } != 0
                || port_attr.state != IBV_PORT_ACTIVE
            {
                continue;
            }
            if port_attr.link_layer == IBV_LINK_LAYER_INFINIBAND {
                let mut gid = ibv_gid::default();
                if unsafe { (lib.query_gid)(ctx_ptr.as_ptr(), port_num, 0, &mut gid) } != 0 {
                    continue;
                }
                ports.push(DiscoveredPort {
                    dev,
                    dev_name: dev_name.clone(),
                    dev_attr,
                    port_num,
                    port_attr,
                    selected_gid: SelectedGid {
                        gid_index: 0,
                        gid: gid.raw,
                        // Native IB GIDs carry fabric subnet prefixes, not IPv6 addresses.
                        local_ip: None,
                        roce_v2: false,
                        netdev: None,
                    },
                    numa_node,
                });
            } else if port_attr.link_layer == IBV_LINK_LAYER_ETHERNET {
                let gid_len = (port_attr.gid_tbl_len.max(0) as usize).min(256);
                let mut cands = Vec::new();
                for idx in 0..gid_len {
                    let mut gid = ibv_gid::default();
                    if unsafe {
                        (lib.query_gid)(ctx_ptr.as_ptr(), port_num, idx as c_int, &mut gid)
                    } != 0
                        || gid.raw == [0u8; 16]
                    {
                        continue;
                    }
                    if let Some((gid_type, netdev)) =
                        read_sysfs_gid_meta(sysfs_root, &dev_name, port_num, idx as u8)
                    {
                        cands.push(GidSlotCandidate {
                            gid_index: idx as u8,
                            gid: gid.raw,
                            gid_type,
                            netdev,
                        });
                    }
                }
                if let Some(sel) = select_roce_v2_gid(&cands, config.preferred_local_ip) {
                    ports.push(DiscoveredPort {
                        dev,
                        dev_name: dev_name.clone(),
                        dev_attr,
                        port_num,
                        port_attr,
                        selected_gid: sel,
                        numa_node,
                    });
                }
            }
        }
    }
    ports
}

struct DeferredQpEntry {
    qp: SafeQp,
    slot: Option<(u32, u16)>,
    send_creds: usize,
    recv_creds: usize,
    qp_destroyed: Option<Arc<AtomicBool>>,
    retriable: bool,
}

struct VerbsRailInner {
    // Field drop order matters: reactor shutdown + teardown shutdown join BEFORE dropping `core`!
    reactor_handle: CqReactorHandle,
    reactor_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    teardown_queue: Arc<TeardownQueue>,
    teardown_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    registry: Arc<Mutex<EndpointRegistry>>,
    cq_budget: Arc<CqBudget>,
    deferred_mrs: Mutex<Vec<SafeMr>>,
    deferred_qps: Mutex<Vec<DeferredQpEntry>>,
    core: Arc<VerbsDeviceCore>,
    rail_info: RailInfo,
    grh_required: bool,
    dev_attr: ibv_device_attr,
    config: VerbsConfig,
    rail_failed: AtomicBool,
    address_stale: AtomicBool,
    rail_failure_reason: Mutex<Option<String>>,
    next_endpoint_id: AtomicU64,
}

impl Drop for VerbsRailInner {
    fn drop(&mut self) {
        self.reactor_handle.shutdown();
        if let Some(handle) = self.reactor_thread.lock().take() {
            if std::thread::current().id() != handle.thread().id() {
                let _ = handle.join();
            }
        }
        self.teardown_queue.shutdown();
        if let Some(handle) = self.teardown_thread.lock().take() {
            if std::thread::current().id() != handle.thread().id() {
                let _ = handle.join();
            }
        }
        let mut still_pinned_mrs = Vec::new();
        for mr in self.deferred_mrs.lock().drain(..) {
            if let Err(err) = mr.try_deregister() {
                tracing::error!(
                    error = %err,
                    "deferred ibv_dereg_mr failed during VerbsRailInner drop; leaking PD/MR fail-closed"
                );
                still_pinned_mrs.push(mr);
            }
        }
        let mut still_live_qps = Vec::new();
        for mut entry in self.deferred_qps.lock().drain(..) {
            let mut destroyed = false;
            let mut last_rc = 0;
            for _ in 0..5 {
                match entry.qp.try_destroy() {
                    Ok(()) => {
                        destroyed = true;
                        break;
                    }
                    Err(rc) => {
                        last_rc = rc;
                        if rc == libc::EBUSY {
                            std::thread::yield_now();
                        } else {
                            break;
                        }
                    }
                }
            }
            if !destroyed {
                tracing::error!(
                    rc = last_rc,
                    "deferred ibv_destroy_qp failed during VerbsRailInner drop; leaking CQ/PD/QP fail-closed"
                );
                still_live_qps.push(entry.qp);
            }
        }
        if !still_pinned_mrs.is_empty() || !still_live_qps.is_empty() {
            // Retain PD/CQ/context alongside underegistered MRs or live QPs so kernel resources
            // are never torn down out from under live HCA state.
            std::mem::forget((still_pinned_mrs, still_live_qps, Arc::clone(&self.core)));
        }
    }
}

fn effective_cq_budget_cap(
    actual_cq_cap: usize,
    configured_max_cq_entries: usize,
) -> RdmaResult<usize> {
    if actual_cq_cap < 3 {
        return Err(RdmaError::NoDevice(format!(
            "HCA CQ capacity {actual_cq_cap} is below minimum 3 (1 recv + 2 chained send)"
        )));
    }
    let effective = actual_cq_cap.min(configured_max_cq_entries);
    if effective < 3 {
        return Err(RdmaError::InvalidToken(format!(
            "configured max_cq_entries={configured_max_cq_entries} is below minimum 3"
        )));
    }
    Ok(effective)
}

fn effective_qp_depths(
    actual_send: u32,
    actual_recv: u32,
    configured_send: u32,
    configured_recv: u32,
) -> RdmaResult<(usize, usize)> {
    if actual_send < 2 || actual_recv == 0 {
        return Err(RdmaError::NoDevice(format!(
            "provider returned unusable QP depths max_send_wr={actual_send} max_recv_wr={actual_recv}"
        )));
    }
    Ok((
        (actual_send as usize).min(configured_send as usize),
        (actual_recv as usize).min(configured_recv as usize),
    ))
}

#[derive(Clone)]
struct CachedPortAddr {
    dev_name: String,
    port_num: u8,
    roce_v2: bool,
    lid: u16,
    gid_index: u8,
    gid: [u8; 16],
    netdev: Option<String>,
}

fn revalidate_port_address_unchanged(
    lib: &VerbsLibrary,
    ctx: &SafeContext,
    sysfs_root: &Path,
    expected: &CachedPortAddr,
) -> bool {
    let mut port_attr = ibv_port_attr::default();
    let rc_port = unsafe { (lib.query_port)(ctx.ptr.as_ptr(), expected.port_num, &mut port_attr) };
    if rc_port != 0 || port_attr.state != IBV_PORT_ACTIVE {
        return false;
    }
    if expected.roce_v2 {
        if port_attr.link_layer != IBV_LINK_LAYER_ETHERNET {
            return false;
        }
        let Some((gid_type, netdev)) = read_sysfs_gid_meta(
            sysfs_root,
            &expected.dev_name,
            expected.port_num,
            expected.gid_index,
        ) else {
            return false;
        };
        if gid_type != "RoCE v2" {
            return false;
        }
        if let Some(expected_netdev) = expected.netdev.as_deref() {
            if netdev.as_deref() != Some(expected_netdev) {
                return false;
            }
        }
    } else if port_attr.link_layer != IBV_LINK_LAYER_INFINIBAND
        || port_attr.lid == 0
        || port_attr.lid != expected.lid
    {
        return false;
    }
    let mut gid = ibv_gid::default();
    let rc_gid = unsafe {
        (lib.query_gid)(
            ctx.ptr.as_ptr(),
            expected.port_num,
            expected.gid_index as c_int,
            &mut gid,
        )
    };
    rc_gid == 0 && gid.raw == expected.gid
}

impl VerbsRailInner {
    fn retire_or_defer_qp_entry(
        self: &Arc<Self>,
        mut qp: SafeQp,
        slot: Option<(u32, u16)>,
        send_creds: usize,
        recv_creds: usize,
        qp_destroyed: Option<Arc<AtomicBool>>,
    ) -> bool {
        let mut last_rc = 0;
        for _ in 0..5 {
            match qp.try_destroy() {
                Ok(()) => return true,
                Err(rc) => {
                    last_rc = rc;
                    if rc == libc::EBUSY {
                        std::thread::yield_now();
                    } else {
                        break;
                    }
                }
            }
        }
        let retriable = last_rc == libc::EBUSY;
        tracing::error!(
            rc = last_rc,
            retriable,
            "ibv_destroy_qp failed on pending/aborting QP; retaining QP on rail deferred cleanup"
        );
        self.deferred_qps.lock().push(DeferredQpEntry {
            qp,
            slot,
            send_creds,
            recv_creds,
            qp_destroyed,
            retriable,
        });
        if retriable {
            self.teardown_queue.schedule_deferred_qp_retry(
                Arc::downgrade(self),
                std::time::Duration::from_millis(20),
                0,
            );
        }
        false
    }

    fn process_deferred_qps_retry(self: &Arc<Self>, attempt: u8) {
        let pending = std::mem::take(&mut *self.deferred_qps.lock());
        if pending.is_empty() {
            return;
        }
        let mut remaining = Vec::new();
        let mut any_destroyed = false;
        let mut any_retriable = false;
        let mut released = Vec::new();
        for mut entry in pending {
            if !entry.retriable {
                remaining.push(entry);
                continue;
            }
            match entry.qp.try_destroy() {
                Ok(()) => {
                    any_destroyed = true;
                    released.push((
                        entry.slot,
                        entry.send_creds,
                        entry.recv_creds,
                        entry.qp_destroyed,
                    ));
                }
                Err(rc) => {
                    if rc == libc::EBUSY {
                        any_retriable = true;
                    } else {
                        entry.retriable = false;
                    }
                    remaining.push(entry);
                }
            }
        }
        if !remaining.is_empty() {
            self.deferred_qps.lock().extend(remaining);
        }
        if any_destroyed {
            let post_snap = self.core.poll_epoch.load(Ordering::Acquire);
            if (post_snap & 1) == 1 {
                while self.core.poll_epoch.load(Ordering::Acquire) == post_snap {
                    std::thread::yield_now();
                }
            }
            for (slot, send_creds, recv_creds, qp_destroyed) in released {
                if let Some(flag) = qp_destroyed {
                    flag.store(true, Ordering::Release);
                }
                if send_creds > 0 || recv_creds > 0 {
                    self.cq_budget.release_split(send_creds, recv_creds);
                }
                if let Some((idx, gen)) = slot {
                    let _ = self.registry.lock().remove_if_matches(idx, gen);
                }
            }
        }
        if any_retriable {
            let shift = attempt.min(3);
            let delay_ms = (20u64 << shift).min(100);
            self.teardown_queue.schedule_deferred_qp_retry(
                Arc::downgrade(self),
                std::time::Duration::from_millis(delay_ms),
                attempt.saturating_add(1),
            );
        }
    }

    fn enqueue_teardown(&self, ep: Arc<VerbsEndpointState>, retry_attempt: u8) {
        self.teardown_queue.enqueue(ep, retry_attempt);
    }

    fn fail_all_active_endpoints(&self, reason: &str) {
        self.rail_failed.store(true, Ordering::Release);
        {
            let mut msg = self.rail_failure_reason.lock();
            if msg.is_none() {
                *msg = Some(reason.to_string());
            }
        }
        let endpoints = self.registry.lock().drain_all();
        for ep in endpoints {
            ep.fail_on_reactor_exit(reason);
            if ep.handle_dropped.load(Ordering::Acquire) {
                defer_drop_endpoint_off_cq(ep);
            }
        }
    }

    fn new(
        lib: Arc<VerbsLibrary>,
        discovered: &DiscoveredPort,
        rail_index: u32,
        config: VerbsConfig,
    ) -> RdmaResult<Arc<Self>> {
        if discovered.dev_attr.max_qp_rd_atom <= 0 || discovered.dev_attr.max_qp_init_rd_atom <= 0 {
            return Err(RdmaError::NoDevice(format!(
                "device {} lacks RC RDMA_READ support (max_qp_rd_atom={}, max_qp_init_rd_atom={})",
                discovered.dev_name,
                discovered.dev_attr.max_qp_rd_atom,
                discovered.dev_attr.max_qp_init_rd_atom
            )));
        }

        let ctx_raw = unsafe { (lib.open_device)(discovered.dev) };
        let ctx_ptr = NonNull::new(ctx_raw).ok_or_else(|| {
            RdmaError::NoDevice(format!("ibv_open_device failed on {}", discovered.dev_name))
        })?;
        let ctx = SafeContext {
            lib: Arc::clone(&lib),
            ptr: ctx_ptr,
        };
        let cached_port_addr = CachedPortAddr {
            dev_name: discovered.dev_name.clone(),
            port_num: discovered.port_num,
            roce_v2: discovered.selected_gid.roce_v2,
            lid: if discovered.selected_gid.roce_v2 {
                0
            } else {
                discovered.port_attr.lid
            },
            gid_index: discovered.selected_gid.gid_index,
            gid: discovered.selected_gid.gid,
            netdev: discovered.selected_gid.netdev.clone(),
        };
        if !revalidate_port_address_unchanged(
            &lib,
            &ctx,
            Path::new("/sys/class/infiniband"),
            &cached_port_addr,
        ) {
            return Err(RdmaError::NoDevice(format!(
                "port {}:{} GID/LID or state changed between discovery and context open",
                discovered.dev_name, discovered.port_num
            )));
        }

        let pd_raw = unsafe { (lib.alloc_pd)(ctx.ptr.as_ptr()) };
        let pd_ptr = NonNull::new(pd_raw).ok_or_else(|| {
            RdmaError::NoDevice(format!("ibv_alloc_pd failed on {}", discovered.dev_name))
        })?;
        let pd = SafePd {
            lib: Arc::clone(&lib),
            ptr: pd_ptr,
        };

        let ch_raw = unsafe { (lib.create_comp_channel)(ctx.ptr.as_ptr()) };
        let ch_ptr =
            NonNull::new(ch_raw).ok_or_else(|| RdmaError::Io(std::io::Error::last_os_error()))?;
        let comp_channel = SafeCompChannel {
            lib: Arc::clone(&lib),
            ptr: ch_ptr,
        };

        let requested_cqe = (config
            .max_cq_entries
            .min(discovered.dev_attr.max_cqe.max(1) as usize)) as c_int;
        let cq_raw = unsafe {
            (lib.create_cq)(
                ctx.ptr.as_ptr(),
                requested_cqe,
                std::ptr::null_mut(),
                comp_channel.ptr.as_ptr(),
                0,
            )
        };
        let cq_ptr = NonNull::new(cq_raw).ok_or_else(|| {
            classify_verbs_alloc_err(std::io::Error::last_os_error(), "ibv_create_cq")
        })?;
        let cq = SafeCq {
            lib: Arc::clone(&lib),
            ptr: cq_ptr,
        };
        let actual_cq_cap = unsafe { (*cq.ptr.as_ptr()).cqe.max(0) as usize };
        let effective_cq_cap = effective_cq_budget_cap(actual_cq_cap, config.max_cq_entries)?;
        let ch_fd = unsafe { (*comp_channel.ptr.as_ptr()).fd };
        let async_ev_fd = unsafe { (*ctx.ptr.as_ptr()).async_fd };
        let core = Arc::new(VerbsDeviceCore {
            cq,
            comp_channel,
            pd,
            _ctx: ctx,
            lib: Arc::clone(&lib),
            poll_epoch: AtomicU64::new(0),
        });
        let cq_budget = Arc::new(CqBudget::new(effective_cq_cap));
        let registry = Arc::new(Mutex::new(EndpointRegistry::new(
            DEFAULT_MAX_ENDPOINTS_PER_RAIL,
        )));

        let reactor = CqReactor::new(CqReactorConfig {
            poll_mode: config.cq_poll_mode,
            spin_grace_us: config.spin_grace_us,
            ..CqReactorConfig::default()
        })?;
        let reactor_handle = reactor.handle();

        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<RdmaResult<()>>(1);
        let rail_info = discovered.to_rail_info(rail_index);

        let teardown_queue = Arc::new(TeardownQueue::new());
        let rail = Arc::new(Self {
            reactor_handle: reactor_handle.clone(),
            reactor_thread: Mutex::new(None),
            teardown_queue: Arc::clone(&teardown_queue),
            teardown_thread: Mutex::new(None),
            registry: Arc::clone(&registry),
            cq_budget: Arc::clone(&cq_budget),
            deferred_mrs: Mutex::new(Vec::new()),
            deferred_qps: Mutex::new(Vec::new()),
            core: Arc::clone(&core),
            rail_info,
            grh_required: (discovered.port_attr.flags & IBV_QPF_GRH_REQUIRED) != 0,
            dev_attr: discovered.dev_attr,
            config,
            rail_failed: AtomicBool::new(false),
            address_stale: AtomicBool::new(false),
            rail_failure_reason: Mutex::new(None),
            next_endpoint_id: AtomicU64::new(1),
        });

        let reg_thread = Arc::clone(&registry);
        let budget_thread = Arc::clone(&cq_budget);
        let rail_weak = Arc::downgrade(&rail);
        let reactor_handle_thread = reactor_handle.clone();
        let port_num_for_async = discovered.port_num;

        let reactor_thread = std::thread::Builder::new()
            .name(format!("curvine-verbs-cq-{rail_index}"))
            .spawn(move || {
                struct ReactorExitGuard {
                    rail_weak: std::sync::Weak<VerbsRailInner>,
                    disarmed: bool,
                }
                impl ReactorExitGuard {
                    fn disarm(&mut self) {
                        self.disarmed = true;
                    }
                }
                impl Drop for ReactorExitGuard {
                    fn drop(&mut self) {
                        if !self.disarmed {
                            if let Some(r) = self.rail_weak.upgrade() {
                                r.fail_all_active_endpoints(
                                    "CQ reactor thread unwound unexpectedly",
                                );
                            }
                        }
                    }
                }
                let mut exit_guard = ReactorExitGuard {
                    rail_weak: rail_weak.clone(),
                    disarmed: false,
                };

                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_io()
                    .enable_time()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        exit_guard.disarm();
                        let _ = ready_tx.send(Err(RdmaError::Io(e)));
                        return;
                    }
                };
                rt.block_on(async move {
                    let async_fd = match unsafe { AsyncChannelFd::from_borrowed_raw_fd(ch_fd) } {
                        Ok(fd) => fd,
                        Err(e) => {
                            exit_guard.disarm();
                            let _ = ready_tx.send(Err(e));
                            return;
                        }
                    };
                    let async_event_ch =
                        match unsafe { AsyncChannelFd::from_borrowed_raw_fd(async_ev_fd) } {
                            Ok(fd) => fd,
                            Err(e) => {
                                exit_guard.disarm();
                                let _ = ready_tx.send(Err(e));
                                return;
                            }
                        };

                    let core_async = Arc::clone(&core);
                    let reg_async = Arc::clone(&reg_thread);
                    let rail_async = rail_weak.clone();
                    let handle_async = reactor_handle_thread.clone();
                    let local_port_num = port_num_for_async;
                    let async_ev_task = tokio::spawn(async move {
                        const MAX_ASYNC_EVENTS_PER_BATCH: usize = 16;
                        loop {
                            let res = async_event_ch
                                .wait_and_drain(|| {
                                    let mut processed = 0usize;
                                    loop {
                                        if processed >= MAX_ASYNC_EVENTS_PER_BATCH {
                                            return Ok(ChannelDrainState::More);
                                        }
                                        let mut ev: ibv_async_event = unsafe { std::mem::zeroed() };
                                        let rc = unsafe {
                                            (core_async.lib.get_async_event)(
                                                core_async._ctx.ptr.as_ptr(),
                                                &mut ev,
                                            )
                                        };
                                        if rc < 0 {
                                            let err = std::io::Error::last_os_error();
                                            match err.raw_os_error() {
                                                Some(libc::EINTR) => continue,
                                                Some(e)
                                                    if e == libc::EAGAIN
                                                        || e == libc::EWOULDBLOCK =>
                                                {
                                                    return Ok(ChannelDrainState::Drained);
                                                }
                                                _ => return Err(RdmaError::Io(err)),
                                            }
                                        }
                                        processed += 1;
                                        let ev_type = ev.event_type;
                                        match ev_type {
                                            IBV_EVENT_QP_FATAL
                                            | IBV_EVENT_QP_REQ_ERR
                                            | IBV_EVENT_QP_ACCESS_ERR
                                            | IBV_EVENT_QP_LAST_WQE_REACHED => {
                                                // Record on Reserved or resolve Active endpoint BEFORE
                                                // `ibv_ack_async_event` so `qp_num` cannot be reused
                                                // or miss activation-window fatal events.
                                                let qp_ptr = unsafe { ev.element.qp };
                                                let qpn_opt = (!qp_ptr.is_null())
                                                    .then(|| unsafe { (*qp_ptr).qp_num });
                                                let reason = format!(
                                                    "async verbs QP event {ev_type} on qp_num={}",
                                                    qpn_opt.unwrap_or(0)
                                                );
                                                let ep_opt = qpn_opt.and_then(|qpn| {
                                                    reg_async
                                                        .lock()
                                                        .record_async_qp_fatal(qpn, &reason)
                                                });
                                                unsafe {
                                                    (core_async.lib.ack_async_event)(&mut ev);
                                                }
                                                if let Some(ep) = ep_opt {
                                                    ep.trigger_drain_with_error(reason);
                                                }
                                            }
                                            IBV_EVENT_PORT_ERR => {
                                                let ev_port = unsafe { ev.element.port_num } as u8;
                                                unsafe {
                                                    (core_async.lib.ack_async_event)(&mut ev);
                                                }
                                                if ev_port == local_port_num {
                                                    return Err(RdmaError::QpFatal(format!(
                                                        "async verbs port {ev_port} error event {ev_type}"
                                                    )));
                                                }
                                            }
                                            IBV_EVENT_LID_CHANGE | IBV_EVENT_GID_CHANGE => {
                                                let ev_port = unsafe { ev.element.port_num } as u8;
                                                unsafe {
                                                    (core_async.lib.ack_async_event)(&mut ev);
                                                }
                                                if ev_port == local_port_num
                                                    && !revalidate_port_address_unchanged(
                                                        &core_async.lib,
                                                        &core_async._ctx,
                                                        Path::new("/sys/class/infiniband"),
                                                        &cached_port_addr,
                                                    )
                                                {
                                                    tracing::warn!(
                                                        port_num = local_port_num,
                                                        ev_type,
                                                        "verbs port GID/LID/RoCE-type changed or port became inactive; invalidating cached rail address"
                                                    );
                                                    if let Some(r) = rail_async.upgrade() {
                                                        r.address_stale.store(true, Ordering::Release);
                                                    }
                                                    // Synchronize invalidation visibility with concurrent `activate_blocking` `registry.lock()` checks.
                                                    drop(reg_async.lock());
                                                }
                                            }
                                            IBV_EVENT_CQ_ERR | IBV_EVENT_DEVICE_FATAL => {
                                                unsafe {
                                                    (core_async.lib.ack_async_event)(&mut ev);
                                                }
                                                return Err(RdmaError::QpFatal(format!(
                                                    "async verbs device/CQ fatal event {ev_type}"
                                                )));
                                            }
                                            _ => unsafe {
                                                (core_async.lib.ack_async_event)(&mut ev);
                                            },
                                        }
                                    }
                                })
                                .await;
                            if let Err(err) = res {
                                if let Some(r) = rail_async.upgrade() {
                                    r.rail_failed.store(true, Ordering::Release);
                                    let mut msg = r.rail_failure_reason.lock();
                                    if msg.is_none() {
                                        *msg = Some(format!("async verbs event failure: {err}"));
                                    }
                                }
                                handle_async.shutdown();
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    });

                    let src = Arc::new(VerbsCqSource {
                        core,
                        async_fd,
                        registry: reg_thread,
                        cq_budget: budget_thread,
                        unacked_events: AtomicU32::new(0),
                    });
                    let _ = ready_tx.send(Ok(()));
                    let run_res = reactor.run(src, |_events| {}).await;
                    async_ev_task.abort();
                    let _ = async_ev_task.await;
                    if let Err(err) = run_res {
                        if let Some(r) = rail_weak.upgrade() {
                            r.fail_all_active_endpoints(&format!("CQ reactor failed: {err}"));
                        }
                    } else if let Some(r) = rail_weak.upgrade() {
                        r.fail_all_active_endpoints("CQ reactor stopped");
                    }
                    exit_guard.disarm();
                });
            })
            .map_err(RdmaError::Io)?;

        match ready_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                reactor_handle.shutdown();
                let _ = reactor_thread.join();
                return Err(e);
            }
            Err(_) => {
                reactor_handle.shutdown();
                let _ = reactor_thread.join();
                return Err(RdmaError::QpFatal(
                    "verbs CQ reactor thread exited during initialization".to_string(),
                ));
            }
        }

        let td_queue = Arc::clone(&teardown_queue);
        let teardown_thread = std::thread::Builder::new()
            .name(format!("curvine-verbs-td-{rail_index}"))
            .spawn(move || {
                enum TeardownWork {
                    Endpoint(Arc<VerbsEndpointState>, u8),
                    DeferredQps(Arc<VerbsRailInner>, u8),
                }
                loop {
                    // Hold ONLY `Arc<TeardownQueue>` while idle or sleeping on backoff so
                    // `VerbsRailInner::drop` runs immediately once external handles drop!
                    let item = {
                        let mut st = td_queue.state.lock().unwrap();
                        loop {
                            if let Some((ep, attempt)) = st.pending.pop_front() {
                                break Some(TeardownWork::Endpoint(ep, attempt));
                            }
                            if st.shutdown {
                                break None;
                            }
                            let now = std::time::Instant::now();
                            st.delayed.retain(|(weak, _, _)| weak.strong_count() > 0);
                            if let Some(ready_idx) =
                                st.delayed.iter().position(|(_, at, _)| *at <= now)
                            {
                                let (weak, _, attempt) = st.delayed.swap_remove(ready_idx);
                                if let Some(ep) = weak.upgrade() {
                                    break Some(TeardownWork::Endpoint(ep, attempt));
                                }
                                continue;
                            }
                            if st
                                .deferred_qp_retry
                                .as_ref()
                                .is_some_and(|(_, at, _)| *at <= now)
                            {
                                if let Some((weak, _, attempt)) = st.deferred_qp_retry.take() {
                                    if let Some(rail) = weak.upgrade() {
                                        break Some(TeardownWork::DeferredQps(rail, attempt));
                                    }
                                }
                                continue;
                            }
                            let next_delayed = st.delayed.iter().map(|(_, at, _)| *at).min();
                            let next_deferred = st.deferred_qp_retry.as_ref().map(|(_, at, _)| *at);
                            let next_at = match (next_delayed, next_deferred) {
                                (Some(a), Some(b)) => Some(a.min(b)),
                                (a, b) => a.or(b),
                            };
                            if let Some(at) = next_at {
                                let wait_dur = at.saturating_duration_since(now);
                                let (next_st, _) = td_queue.cv.wait_timeout(st, wait_dur).unwrap();
                                st = next_st;
                            } else {
                                st = td_queue.cv.wait(st).unwrap();
                            }
                        }
                    };
                    let Some(work) = item else {
                        return;
                    };
                    // Isolate panics (for example from custom drain Wakers) and drop payloads safely
                    // so this rail's sole teardown worker can never die and strand sibling resources.
                    if let Err(payload) =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match work {
                            TeardownWork::Endpoint(ep, retry_attempt) => {
                                VerbsEndpointState::process_teardown_task(&ep, retry_attempt);
                            }
                            TeardownWork::DeferredQps(rail, attempt) => {
                                rail.process_deferred_qps_retry(attempt);
                            }
                        }))
                    {
                        curvine_rdma::drop_panic_payload_safely(payload);
                    }
                }
            })
            .map_err(RdmaError::Io)?;

        *rail.reactor_thread.lock() = Some(reactor_thread);
        *rail.teardown_thread.lock() = Some(teardown_thread);
        Ok(rail)
    }
}

/// Real Linux `libibverbs.so.1` implementation of [`RdmaBackend`].
pub struct VerbsBackend {
    rails_inner: Vec<Arc<VerbsRailInner>>,
    rail_infos: Vec<RailInfo>,
}

impl VerbsBackend {
    /// Discovers all eligible active HCA ports via `dlopen("libibverbs.so.1")` and starts per-rail CQ reactors.
    pub fn new(config: VerbsConfig) -> RdmaResult<Self> {
        if config.ipv4_prefix_len > 32 || config.ipv6_prefix_len > 128 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid subnet prefix lengths ipv4={} ipv6={}",
                config.ipv4_prefix_len, config.ipv6_prefix_len
            )));
        }
        if config.max_cq_entries < 3 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid verbs max_cq_entries={} (must be >= 3)",
                config.max_cq_entries
            )));
        }
        if config.max_send_wr < 2 || config.max_recv_wr == 0 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid verbs WR queue depths max_send_wr={} max_recv_wr={} (require >= 2 sends and >= 1 recv)",
                config.max_send_wr, config.max_recv_wr
            )));
        }
        if config.min_rnr_timer > 31 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid verbs min_rnr_timer={} (must be 0..=31)",
                config.min_rnr_timer
            )));
        }
        let lib = Arc::new(VerbsLibrary::load()?);
        let dev_list = SafeDeviceList::open(&lib)?;
        let sysfs_root = Path::new("/sys/class/infiniband");
        let ports = discover_eligible_ports(&lib, &dev_list, &config, sysfs_root);
        if ports.is_empty() {
            return Err(RdmaError::NoDevice(
                "no active RoCEv2 or InfiniBand RDMA port available via libibverbs".to_string(),
            ));
        }

        let mut rails_inner = Vec::with_capacity(ports.len());
        let mut rail_infos = Vec::with_capacity(ports.len());
        for (idx, discovered) in ports.iter().enumerate() {
            let rail =
                VerbsRailInner::new(Arc::clone(&lib), discovered, idx as u32, config.clone())?;
            rail_infos.push(rail.rail_info.clone());
            rails_inner.push(rail);
        }

        Ok(Self {
            rails_inner,
            rail_infos,
        })
    }

    /// Probes host `libibverbs`, HCA rails, `RLIMIT_MEMLOCK`, and static hugepages using the
    /// exact same discovery logic as [`Self::new`].
    pub fn probe_environment(config: &VerbsConfig) -> RdmaResult<BackendProbeReport> {
        let lib = match VerbsLibrary::load() {
            Ok(l) => Arc::new(l),
            Err(err) => {
                tracing::debug!("probe libibverbs load failed: {err}");
                let (hugepages_total, hugepages_free) =
                    query_proc_hugepages(Path::new("/proc/meminfo"));
                return Ok(BackendProbeReport {
                    kind: BackendKind::Verbs,
                    library_loaded: false,
                    memlock_limit_bytes: query_memlock_limit_bytes(),
                    hugepages_total,
                    hugepages_free,
                    rails: Vec::new(),
                });
            }
        };
        let mut rails = Vec::new();
        if let Ok(dev_list) = SafeDeviceList::open(&lib) {
            let sysfs_root = Path::new("/sys/class/infiniband");
            let ports = discover_eligible_ports(&lib, &dev_list, config, sysfs_root);
            for (idx, port) in ports.iter().enumerate() {
                rails.push(port.to_rail_info(idx as u32));
            }
        }
        let (hugepages_total, hugepages_free) = query_proc_hugepages(Path::new("/proc/meminfo"));
        Ok(BackendProbeReport {
            kind: BackendKind::Verbs,
            library_loaded: true,
            memlock_limit_bytes: query_memlock_limit_bytes(),
            hugepages_total,
            hugepages_free,
            rails,
        })
    }

    fn rail(&self, rail_index: u32) -> RdmaResult<&Arc<VerbsRailInner>> {
        self.rails_inner.get(rail_index as usize).ok_or_else(|| {
            RdmaError::InvalidToken(format!("unknown verbs rail_index {rail_index}"))
        })
    }
}

impl RdmaBackend for VerbsBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Verbs
    }

    fn name(&self) -> &str {
        "verbs"
    }

    fn rails(&self) -> &[RailInfo] {
        &self.rail_infos
    }

    fn probe(&self) -> RdmaResult<BackendProbeReport> {
        let (hugepages_total, hugepages_free) = query_proc_hugepages(Path::new("/proc/meminfo"));
        Ok(BackendProbeReport {
            kind: BackendKind::Verbs,
            library_loaded: true,
            memlock_limit_bytes: query_memlock_limit_bytes(),
            hugepages_total,
            hugepages_free,
            rails: self.rail_infos.clone(),
        })
    }

    fn cq_stats(&self) -> Option<curvine_rdma::CqReactorStats> {
        let mut iter = self.rails_inner.iter();
        let mut total = iter.next()?.reactor_handle.stats();
        for rail in iter {
            let s = rail.reactor_handle.stats();
            total.current_phase = s.current_phase;
            total.poll_ns = total.poll_ns.saturating_add(s.poll_ns);
            total.spin_ns = total.spin_ns.saturating_add(s.spin_ns);
            total.sleep_ns = total.sleep_ns.saturating_add(s.sleep_ns);
            total.cqe_total = total.cqe_total.saturating_add(s.cqe_total);
            total.batches_total = total.batches_total.saturating_add(s.batches_total);
            total.arm_total = total.arm_total.saturating_add(s.arm_total);
            total.race_caught_recheck_total = total
                .race_caught_recheck_total
                .saturating_add(s.race_caught_recheck_total);
            total.wakeups_total = total.wakeups_total.saturating_add(s.wakeups_total);
            total.errors_total = total.errors_total.saturating_add(s.errors_total);
        }
        Some(total)
    }

    unsafe fn register_mr(
        &self,
        rail_index: u32,
        addr: *mut u8,
        len: usize,
        mem_kind: MemKind,
    ) -> RdmaResult<Arc<dyn RegisteredMr>> {
        if addr.is_null() || len == 0 {
            return Err(RdmaError::InvalidToken(
                "register_mr requires non-null addr and len > 0".to_string(),
            ));
        }
        if !matches!(mem_kind, MemKind::HostPinned | MemKind::HostShm { .. }) {
            return Err(RdmaError::InvalidToken(
                "verbs backend does not support DeviceDmabuf MRs yet".to_string(),
            ));
        }
        let rail = self.rail(rail_index)?;
        let base_access = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;
        let ro_access = base_access | IBV_ACCESS_RELAXED_ORDERING;

        let try_reg = |access: c_int| -> *mut ibv_mr {
            if let Some(iova2) = rail.core.lib.reg_mr_iova2 {
                unsafe {
                    iova2(
                        rail.core.pd.ptr.as_ptr(),
                        addr as *mut libc::c_void,
                        len,
                        addr as u64,
                        access as u32,
                    )
                }
            } else {
                unsafe {
                    (rail.core.lib.reg_mr)(
                        rail.core.pd.ptr.as_ptr(),
                        addr as *mut libc::c_void,
                        len,
                        access,
                    )
                }
            }
        };

        let mut mr_raw = try_reg(ro_access);
        if mr_raw.is_null() {
            let err_first = std::io::Error::last_os_error();
            if matches!(
                err_first.raw_os_error(),
                Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
            ) {
                mr_raw = try_reg(base_access);
            }
        }

        let Some(mr_ptr) = NonNull::new(mr_raw) else {
            return Err(classify_verbs_alloc_err(
                std::io::Error::last_os_error(),
                &format!("ibv_reg_mr ({len}B)"),
            ));
        };

        let mr_val = unsafe { &*mr_ptr.as_ptr() };
        Ok(Arc::new(VerbsMr {
            mr: Some(SafeMr::new(Arc::clone(&rail.core.lib), mr_ptr)),
            rail: Arc::clone(rail),
            rail_index,
            addr: addr as u64,
            len,
            lkey: mr_val.lkey,
            rkey: u64::from(mr_val.rkey),
            mem_kind,
        }))
    }

    fn prepare_endpoint(
        &self,
        rail_index: u32,
        side: EndpointSide,
    ) -> RdmaResult<Box<dyn RdmaPendingEndpoint>> {
        let rail = self.rail(rail_index)?;
        if rail.rail_failed.load(Ordering::Acquire) {
            return Err(RdmaError::NoDevice(
                rail.rail_failure_reason
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "CQ reactor stopped".to_string()),
            ));
        }
        if rail.address_stale.load(Ordering::Acquire) {
            return Err(RdmaError::NoDevice(
                "cached rail GID/LID invalidated by verbs event; rediscovery required".to_string(),
            ));
        }

        let (endpoint_idx, generation_tag) = rail.registry.lock().reserve()?;
        struct SlotReservation {
            rail: Arc<VerbsRailInner>,
            endpoint_idx: u32,
            generation_tag: u16,
            armed: bool,
        }
        impl Drop for SlotReservation {
            fn drop(&mut self) {
                if self.armed {
                    let _ = self
                        .rail
                        .registry
                        .lock()
                        .remove_if_matches(self.endpoint_idx, self.generation_tag);
                }
            }
        }
        let slot_res = SlotReservation {
            rail: Arc::clone(rail),
            endpoint_idx,
            generation_tag,
            armed: true,
        };

        let max_send_wr = rail
            .config
            .max_send_wr
            .min(rail.dev_attr.max_qp_wr.max(0) as u32);
        let max_recv_wr = rail
            .config
            .max_recv_wr
            .min(rail.dev_attr.max_qp_wr.max(0) as u32);
        if max_send_wr < 2 || max_recv_wr == 0 {
            return Err(RdmaError::NoDevice(format!(
                "QP WR limits insufficient for chained RDMA (max_send_wr={max_send_wr}, max_recv_wr={max_recv_wr})"
            )));
        }

        let mut init_attr = ibv_qp_init_attr {
            qp_context: std::ptr::null_mut(),
            send_cq: rail.core.cq.ptr.as_ptr(),
            recv_cq: rail.core.cq.ptr.as_ptr(),
            srq: std::ptr::null_mut(),
            cap: ibv_qp_cap {
                max_send_wr,
                max_recv_wr,
                max_send_sge: 1,
                max_recv_sge: 1,
                max_inline_data: 0,
            },
            qp_type: IBV_QPT_RC,
            sq_sig_all: 0,
            _tail_pad: 0,
        };

        let qp_raw =
            unsafe { (rail.core.lib.create_qp)(rail.core.pd.ptr.as_ptr(), &mut init_attr) };
        let qp_ptr = NonNull::new(qp_raw).ok_or_else(|| {
            classify_verbs_alloc_err(std::io::Error::last_os_error(), "ibv_create_qp")
        })?;
        let qp = SafeQp {
            lib: Arc::clone(&rail.core.lib),
            ptr: Some(qp_ptr),
        };
        struct PendingQpGuard {
            qp: Option<SafeQp>,
            slot_res: SlotReservation,
        }
        impl Drop for PendingQpGuard {
            fn drop(&mut self) {
                if let Some(qp) = self.qp.take() {
                    let slot = (self.slot_res.endpoint_idx, self.slot_res.generation_tag);
                    if !self
                        .slot_res
                        .rail
                        .retire_or_defer_qp_entry(qp, Some(slot), 0, 0, None)
                    {
                        self.slot_res.armed = false;
                        self.slot_res
                            .rail
                            .registry
                            .lock()
                            .retire_to_tombstone_if_matches(slot.0, slot.1);
                    }
                }
            }
        }
        let mut qp_guard = PendingQpGuard {
            qp: Some(qp),
            slot_res,
        };
        let (effective_send_wr, effective_recv_wr) = effective_qp_depths(
            init_attr.cap.max_send_wr,
            init_attr.cap.max_recv_wr,
            rail.config.max_send_wr,
            rail.config.max_recv_wr,
        )?;

        let qp_raw_ptr = qp_guard
            .qp
            .as_ref()
            .and_then(|q| q.ptr)
            .expect("live qp")
            .as_ptr();
        let mut init_qp_attr = ibv_qp_attr {
            qp_state: IBV_QPS_INIT as u32,
            pkey_index: 0,
            port_num: rail.rail_info.port_num,
            qp_access_flags: IBV_ACCESS_LOCAL_WRITE
                | IBV_ACCESS_REMOTE_WRITE
                | IBV_ACCESS_REMOTE_READ,
            ..Default::default()
        };
        let mask = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
        let rc = unsafe { (rail.core.lib.modify_qp)(qp_raw_ptr, &mut init_qp_attr, mask) };
        if rc != 0 {
            return Err(RdmaError::NoDevice(format!(
                "ibv_modify_qp(RESET->INIT) failed with rc={rc} (errno={})",
                std::io::Error::last_os_error()
            )));
        }

        let qp_num = unsafe { (*qp_raw_ptr).qp_num };
        rail.registry
            .lock()
            .attach_pending_qp(endpoint_idx, generation_tag, qp_num);
        let initial_psn = fastrand::u32(0..=0x00ff_ffff);
        let local_blob = VerbsHandshakeBlob::new(
            rail.rail_info.active_mtu_enum,
            rail.rail_info.lid,
            qp_num,
            initial_psn,
            rail.rail_info.gid,
            rail.config.min_rnr_timer,
            rail.config.traffic_class,
        )?;
        let local_bytes = local_blob.encode()?;

        qp_guard.slot_res.armed = false;
        let qp = qp_guard.qp.take();
        Ok(Box::new(VerbsPendingEndpoint {
            qp,
            rail: Arc::clone(rail),
            side,
            endpoint_idx,
            generation_tag,
            max_send_wr: effective_send_wr,
            max_recv_wr: effective_recv_wr,
            local_blob,
            local_bytes,
            completed: false,
        }))
    }
}

struct VerbsPendingEndpoint {
    // Drop QP BEFORE releasing `rail` so `ibv_destroy_qp` executes on a live context/PD/CQ.
    qp: Option<SafeQp>,
    rail: Arc<VerbsRailInner>,
    side: EndpointSide,
    endpoint_idx: u32,
    generation_tag: u16,
    max_send_wr: usize,
    max_recv_wr: usize,
    local_blob: VerbsHandshakeBlob,
    local_bytes: [u8; VERBS_HANDSHAKE_LEN],
    completed: bool,
}

impl Drop for VerbsPendingEndpoint {
    fn drop(&mut self) {
        let qp_destroyed = self.qp.take().is_none_or(|qp| {
            self.rail.retire_or_defer_qp_entry(
                qp,
                Some((self.endpoint_idx, self.generation_tag)),
                0,
                0,
                None,
            )
        });
        if !self.completed {
            let mut reg = self.rail.registry.lock();
            if qp_destroyed {
                let _ = reg.remove_if_matches(self.endpoint_idx, self.generation_tag);
            } else {
                reg.retire_to_tombstone_if_matches(self.endpoint_idx, self.generation_tag);
            }
        }
    }
}

impl RdmaPendingEndpoint for VerbsPendingEndpoint {
    fn rail_index(&self) -> u32 {
        self.rail.rail_info.rail_index
    }

    fn local_handshake(&self) -> &[u8] {
        &self.local_bytes
    }

    fn activate(
        mut self: Box<Self>,
        peer_handshake: &[u8],
    ) -> ControlFuture<'static, RdmaResult<Arc<dyn RdmaEndpoint>>> {
        let peer_bytes = peer_handshake.to_vec();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || self.activate_blocking(&peer_bytes))
                .await
                .map_err(|e| {
                    RdmaError::Io(std::io::Error::other(format!(
                        "verbs QP activation task failed: {e}"
                    )))
                })?
        })
    }
}

impl VerbsPendingEndpoint {
    fn activate_blocking(&mut self, peer_handshake: &[u8]) -> RdmaResult<Arc<dyn RdmaEndpoint>> {
        let _ = self.side;
        if self.rail.rail_failed.load(Ordering::Acquire) {
            return Err(RdmaError::QpFatal(
                self.rail
                    .rail_failure_reason
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "CQ reactor stopped".to_string()),
            ));
        }
        if self.rail.address_stale.load(Ordering::Acquire) {
            return Err(RdmaError::HandshakeRejected(
                "cached rail GID/LID changed during handshake; rediscovery required".to_string(),
            ));
        }
        let peer_blob = VerbsHandshakeBlob::decode(peer_handshake)?;
        validate_peer_handshake(
            &self.rail.rail_info,
            self.rail.grh_required,
            &peer_blob,
            &self.rail.config,
        )?;

        if self.rail.dev_attr.max_qp_rd_atom <= 0 || self.rail.dev_attr.max_qp_init_rd_atom <= 0 {
            return Err(RdmaError::NoDevice(
                "HCA reports zero RDMA atomic/read depth".to_string(),
            ));
        }
        let max_dest_rd_atomic = self.rail.dev_attr.max_qp_rd_atom.min(MAX_QP_RD_ATOMIC) as u8;
        let max_rd_atomic = self.rail.dev_attr.max_qp_init_rd_atom.min(MAX_QP_RD_ATOMIC) as u8;

        let qp_raw = self
            .qp
            .as_ref()
            .and_then(|q| q.ptr)
            .expect("pending qp live")
            .as_ptr();
        let qp_num = unsafe { (*qp_raw).qp_num };
        let effective_mtu = self.local_blob.negotiate_mtu(&peer_blob);

        // INIT -> RTR
        let mut rtr_attr = ibv_qp_attr {
            qp_state: IBV_QPS_RTR as u32,
            path_mtu: u32::from(effective_mtu),
            dest_qp_num: peer_blob.qp_num,
            rq_psn: peer_blob.initial_psn,
            max_dest_rd_atomic,
            min_rnr_timer: self.rail.config.min_rnr_timer,
            ..Default::default()
        };
        rtr_attr.ah_attr.port_num = self.rail.rail_info.port_num;
        rtr_attr.ah_attr.dlid = peer_blob.lid;
        if should_enable_grh(
            self.rail.rail_info.roce_v2,
            self.rail.grh_required,
            peer_blob.lid,
        ) {
            rtr_attr.ah_attr.is_global = 1;
            rtr_attr.ah_attr.grh.dgid = ibv_gid { raw: peer_blob.gid };
            rtr_attr.ah_attr.grh.sgid_index = self.rail.rail_info.gid_index;
            rtr_attr.ah_attr.grh.hop_limit = 64;
            rtr_attr.ah_attr.grh.traffic_class = self.rail.config.traffic_class;
        }
        let rtr_mask = IBV_QP_STATE
            | IBV_QP_AV
            | IBV_QP_PATH_MTU
            | IBV_QP_DEST_QPN
            | IBV_QP_RQ_PSN
            | IBV_QP_MAX_DEST_RD_ATOMIC
            | IBV_QP_MIN_RNR_TIMER;
        let rc_rtr = unsafe { (self.rail.core.lib.modify_qp)(qp_raw, &mut rtr_attr, rtr_mask) };
        if rc_rtr != 0 {
            return Err(RdmaError::HandshakeRejected(format!(
                "ibv_modify_qp(INIT->RTR) failed with rc={rc_rtr} (errno={})",
                std::io::Error::last_os_error()
            )));
        }

        // RTR -> RTS
        let mut rts_attr = ibv_qp_attr {
            qp_state: IBV_QPS_RTS as u32,
            timeout: DEFAULT_QP_TIMEOUT,
            retry_cnt: DEFAULT_QP_RETRY_CNT,
            rnr_retry: DEFAULT_QP_RNR_RETRY,
            sq_psn: self.local_blob.initial_psn,
            max_rd_atomic,
            ..Default::default()
        };
        let rts_mask = IBV_QP_STATE
            | IBV_QP_TIMEOUT
            | IBV_QP_RETRY_CNT
            | IBV_QP_RNR_RETRY
            | IBV_QP_SQ_PSN
            | IBV_QP_MAX_QP_RD_ATOMIC;
        let rc_rts = unsafe { (self.rail.core.lib.modify_qp)(qp_raw, &mut rts_attr, rts_mask) };
        if rc_rts != 0 {
            return Err(RdmaError::HandshakeRejected(format!(
                "ibv_modify_qp(RTR->RTS) failed with rc={rc_rts} (errno={})",
                std::io::Error::last_os_error()
            )));
        }

        let qp = self.qp.take().expect("qp present in pending endpoint");
        let waiter_cap = self.max_send_wr.max(256);
        let waiters = WaiterTable::new(waiter_cap);
        let id = self.rail.next_endpoint_id.fetch_add(1, Ordering::Relaxed);
        let ep_state = Arc::new(VerbsEndpointState {
            rail: Arc::clone(&self.rail),
            waiters,
            id,
            qp_num,
            endpoint_idx: self.endpoint_idx,
            generation_tag: self.generation_tag,
            max_send_wr: self.max_send_wr,
            max_recv_wr: self.max_recv_wr,
            alive: AtomicBool::new(true),
            handle_dropped: AtomicBool::new(false),
            qp_destroyed: Arc::new(AtomicBool::new(false)),
            terminal_reason: Mutex::new(None),
            submit_lock: Mutex::new(SubmitTrackState::new(qp, waiter_cap)),
            recv_imm_state: Mutex::new(RecvImmMailbox::default()),
        });

        {
            let mut reg = self.rail.registry.lock();
            if self.rail.rail_failed.load(Ordering::Acquire) {
                if let Some(qp) = ep_state.submit_lock.lock().qp.take() {
                    self.qp = Some(qp);
                }
                return Err(RdmaError::QpFatal(
                    self.rail
                        .rail_failure_reason
                        .lock()
                        .clone()
                        .unwrap_or_else(|| "CQ reactor stopped".to_string()),
                ));
            }
            if self.rail.address_stale.load(Ordering::Acquire) {
                if let Some(qp) = ep_state.submit_lock.lock().qp.take() {
                    self.qp = Some(qp);
                }
                return Err(RdmaError::HandshakeRejected(
                    "cached rail GID/LID changed before endpoint install; rediscovery required"
                        .to_string(),
                ));
            }
            if let Err(err) = reg.install(
                self.endpoint_idx,
                self.generation_tag,
                Arc::clone(&ep_state),
            ) {
                if let Some(qp) = ep_state.submit_lock.lock().qp.take() {
                    self.qp = Some(qp);
                }
                return Err(err);
            }
        }
        self.completed = true;

        let drain_trigger: Arc<dyn DrainTrigger> =
            Arc::new(VerbsEndpointDrainTrigger(Arc::downgrade(&ep_state)));
        Ok(Arc::new(VerbsEndpoint {
            state: ep_state,
            drain_trigger,
            local_bytes: self.local_bytes,
        }) as Arc<dyn RdmaEndpoint>)
    }
}

#[derive(Clone, Copy, Default)]
struct WrSlotTrack {
    active_wr_id: Option<u64>,
    sq_wqes: u8,
    cq_credits: u8,
}

struct SubmitTrackState {
    qp: Option<SafeQp>,
    draining: bool,
    qp_in_err: bool,
    qp_transitioning_to_err: bool,
    qp_destroying: bool,
    qp_quiesced: bool,
    quiesce_started: bool,
    reactor_stopped: bool,
    drained: bool,
    partial_submit_unconfirmed: bool,
    posted_sends: usize,
    posted_recvs: usize,
    sq_in_flight: usize,
    ep_send_cq_credits_held: usize,
    ep_recv_cq_credits_held: usize,
    unsignaled_cq_credits_spent: usize,
    slot_meta: Vec<WrSlotTrack>,
    drain_waiters: Vec<(u64, Waker)>,
    next_drain_waiter_id: u64,
}

impl SubmitTrackState {
    fn new(qp: SafeQp, waiter_cap: usize) -> Self {
        Self {
            qp: Some(qp),
            draining: false,
            qp_in_err: false,
            qp_transitioning_to_err: false,
            qp_destroying: false,
            qp_quiesced: false,
            quiesce_started: false,
            reactor_stopped: false,
            drained: false,
            partial_submit_unconfirmed: false,
            posted_sends: 0,
            posted_recvs: 0,
            sq_in_flight: 0,
            ep_send_cq_credits_held: 0,
            ep_recv_cq_credits_held: 0,
            unsignaled_cq_credits_spent: 0,
            slot_meta: vec![WrSlotTrack::default(); waiter_cap],
            drain_waiters: Vec::new(),
            next_drain_waiter_id: 1,
        }
    }

    fn is_quiescent(&self) -> bool {
        // Require confirmed QP destruction (`ibv_destroy_qp`) rather than `ibv_modify_qp(ERR)`
        // alone so inbound responder RDMA READ/WRITE DMA without local WRs is also guaranteed idle.
        self.qp_quiesced
    }

    fn maybe_mark_drained(&mut self) -> Vec<Waker> {
        if self.draining && self.is_quiescent() {
            self.drained = true;
            self.drain_waiters.drain(..).map(|(_, w)| w).collect()
        } else {
            Vec::new()
        }
    }
}

#[derive(Clone, Copy)]
struct PinnedImm {
    arrival_seq: u64,
    event: ImmEvent,
}

#[derive(Default)]
struct RecvImmMailbox {
    fatal_error: Option<String>,
    fatal_observed: bool,
    primary_waiter: Option<(u64, Waker)>,
    overflow_waiters: VecDeque<(u64, Waker)>,
    primary_pinned: Option<(u64, PinnedImm)>,
    overflow_pinned: HashMap<u64, PinnedImm>,
    primary_handoff: Option<u64>,
    overflow_handoff: VecDeque<u64>,
    unpinned_events: BTreeMap<u64, ImmEvent>,
    next_waiter_id: u64,
    next_arrival_seq: u64,
}

impl RecvImmMailbox {
    fn has_waiters(&self) -> bool {
        self.primary_waiter.is_some() || !self.overflow_waiters.is_empty()
    }

    fn pop_waiter_front(&mut self) -> Option<(u64, Waker)> {
        if let Some(w) = self.primary_waiter.take() {
            if let Some(next) = self.overflow_waiters.pop_front() {
                self.primary_waiter = Some(next);
            }
            Some(w)
        } else {
            self.overflow_waiters.pop_front()
        }
    }

    fn drain_all_waiters(&mut self) -> Vec<Waker> {
        let mut out = Vec::new();
        if let Some((_, w)) = self.primary_waiter.take() {
            out.push(w);
        }
        out.extend(self.overflow_waiters.drain(..).map(|(_, w)| w));
        out
    }

    fn insert_pinned(&mut self, wid: u64, pinned: PinnedImm) {
        if self.primary_pinned.is_none() {
            self.primary_pinned = Some((wid, pinned));
        } else {
            self.overflow_pinned.insert(wid, pinned);
        }
    }

    fn remove_pinned(&mut self, wid: u64) -> Option<PinnedImm> {
        if matches!(self.primary_pinned, Some((id, _)) if id == wid) {
            self.primary_pinned.take().map(|(_, p)| p)
        } else {
            self.overflow_pinned.remove(&wid)
        }
    }

    fn handoff_len(&self) -> usize {
        usize::from(self.primary_handoff.is_some()) + self.overflow_handoff.len()
    }

    fn handoff_position(&self, wid: u64) -> Option<usize> {
        if let Some(p) = self.primary_handoff {
            if p == wid {
                return Some(0);
            }
            self.overflow_handoff
                .iter()
                .position(|&id| id == wid)
                .map(|idx| idx + 1)
        } else {
            self.overflow_handoff.iter().position(|&id| id == wid)
        }
    }

    fn handoff_remove_at(&mut self, pos: usize) -> Option<u64> {
        if self.primary_handoff.is_some() {
            if pos == 0 {
                let removed = self.primary_handoff.take();
                self.primary_handoff = self.overflow_handoff.pop_front();
                removed
            } else {
                self.overflow_handoff.remove(pos - 1)
            }
        } else {
            self.overflow_handoff.remove(pos)
        }
    }

    fn handoff_push_back(&mut self, wid: u64) {
        if self.primary_handoff.is_none() && self.overflow_handoff.is_empty() {
            self.primary_handoff = Some(wid);
        } else {
            self.overflow_handoff.push_back(wid);
        }
    }

    fn deliver(&mut self, ev: ImmEvent) -> Option<Waker> {
        if self.fatal_error.is_some() {
            // Once terminal error is published, drop subsequent events so receivers never see a
            // late `Ok(ImmEvent)` after `Err(QpFatal)`.
            return None;
        }
        let seq = self.next_arrival_seq;
        self.next_arrival_seq = self.next_arrival_seq.wrapping_add(1);
        if let Some((wid, waker)) = self.pop_waiter_front() {
            self.insert_pinned(
                wid,
                PinnedImm {
                    arrival_seq: seq,
                    event: ev,
                },
            );
            Some(waker)
        } else {
            self.unpinned_events.insert(seq, ev);
            None
        }
    }

    fn take_unpinned_at(&mut self, index: usize) -> Option<ImmEvent> {
        let key = *self.unpinned_events.keys().nth(index)?;
        self.unpinned_events.remove(&key)
    }

    fn poll_waiter(
        &mut self,
        waiter_id: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> (Option<Poll<RdmaResult<ImmEvent>>>, Option<Waker>) {
        // Always deliver events already pinned or handed off to this specific waiter before
        // surface-checking `fatal_observed`, so an earlier receiver's `ImmEvent` cannot be erased
        // just because a peer waiter polled the terminal error first.
        if let Some(ev) = waiter_id.and_then(|id| self.remove_pinned(id).map(|p| p.event)) {
            let old = self.remove_waiter_entry(waiter_id);
            return (Some(Poll::Ready(Ok(ev))), old);
        }
        if let Some(pos) = waiter_id.and_then(|id| self.handoff_position(id)) {
            self.handoff_remove_at(pos);
            let ev = self
                .take_unpinned_at(pos)
                .expect("handoff_waiters entries match front of unpinned_events");
            let old = self.remove_waiter_entry(waiter_id);
            return (Some(Poll::Ready(Ok(ev))), old);
        }
        if self.fatal_observed {
            let old = self.remove_waiter_entry(waiter_id);
            let err = self
                .fatal_error
                .clone()
                .unwrap_or_else(|| "endpoint closed".to_string());
            return (Some(Poll::Ready(Err(RdmaError::QpFatal(err)))), old);
        }
        if !self.has_waiters() && self.unpinned_events.len() > self.handoff_len() {
            let surplus_idx = self.handoff_len();
            if let Some(ev) = self.take_unpinned_at(surplus_idx) {
                let old = self.remove_waiter_entry(waiter_id);
                return (Some(Poll::Ready(Ok(ev))), old);
            }
        }
        if let Some(err) = self.fatal_error.clone() {
            self.fatal_observed = true;
            let old = self.remove_waiter_entry(waiter_id);
            return (Some(Poll::Ready(Err(RdmaError::QpFatal(err)))), old);
        }
        let _ = cx;
        (None, None)
    }

    fn remove_waiter_entry(&mut self, waiter_id: &mut Option<u64>) -> Option<Waker> {
        let id = waiter_id.take()?;
        if matches!(self.primary_waiter, Some((wid, _)) if wid == id) {
            let removed = self.primary_waiter.take().map(|(_, w)| w);
            if let Some(next) = self.overflow_waiters.pop_front() {
                self.primary_waiter = Some(next);
            }
            return removed;
        }
        let pos = self
            .overflow_waiters
            .iter()
            .position(|(wid, _)| *wid == id)?;
        self.overflow_waiters.remove(pos).map(|(_, w)| w)
    }

    fn register_waiter(&mut self, waiter_id: &mut Option<u64>, waker: Waker) -> Option<Waker> {
        if let Some(id) = *waiter_id {
            if let Some((wid, existing)) = self.primary_waiter.as_mut() {
                if *wid == id {
                    return Some(std::mem::replace(existing, waker));
                }
            }
            if let Some((_, existing)) =
                self.overflow_waiters.iter_mut().find(|(wid, _)| *wid == id)
            {
                return Some(std::mem::replace(existing, waker));
            }
        }
        let new_id = self.next_waiter_id.max(1);
        self.next_waiter_id = new_id.wrapping_add(1).max(1);
        if self.primary_waiter.is_none() && self.overflow_waiters.is_empty() {
            self.primary_waiter = Some((new_id, waker));
        } else {
            self.overflow_waiters.push_back((new_id, waker));
        }
        *waiter_id = Some(new_id);
        None
    }

    fn cancel_waiter(&mut self, wid: u64) -> (Option<Waker>, Option<Waker>) {
        let mut id_opt = Some(wid);
        let old = self.remove_waiter_entry(&mut id_opt);
        if self.fatal_observed {
            // Terminal error was already exposed to a receiver: discard cancelled pinned/handoff
            // entries (including matching `unpinned_events` slot) instead of re-exposing
            // `Ok(ImmEvent)` after `Err(QpFatal)` or shifting subsequent waiters' events.
            let _ = self.remove_pinned(wid);
            if let Some(pos) = self.handoff_position(wid) {
                self.handoff_remove_at(pos);
                let _ = self.take_unpinned_at(pos);
            }
            return (old, None);
        }
        if let Some(cancelled) = self.remove_pinned(wid) {
            self.unpinned_events
                .insert(cancelled.arrival_seq, cancelled.event);
        } else if let Some(pos) = self.handoff_position(wid) {
            self.handoff_remove_at(pos);
        }
        let handoff = if self.unpinned_events.len() > self.handoff_len() {
            if let Some((next_id, next_waker)) = self.pop_waiter_front() {
                self.handoff_push_back(next_id);
                Some(next_waker)
            } else {
                None
            }
        } else {
            None
        };
        (old, handoff)
    }
}

struct VerbsEndpointState {
    // Field drop order matters: destroy `qp` (inside `submit_lock`) BEFORE releasing `rail`!
    submit_lock: Mutex<SubmitTrackState>,
    rail: Arc<VerbsRailInner>,
    waiters: Arc<WaiterTable>,
    id: u64,
    qp_num: u32,
    endpoint_idx: u32,
    generation_tag: u16,
    max_send_wr: usize,
    max_recv_wr: usize,
    alive: AtomicBool,
    handle_dropped: AtomicBool,
    qp_destroyed: Arc<AtomicBool>,
    terminal_reason: Mutex<Option<String>>,
    recv_imm_state: Mutex<RecvImmMailbox>,
}

fn finish_endpoint_drop(
    rail: &Arc<VerbsRailInner>,
    qp_opt: Option<SafeQp>,
    send_creds: usize,
    recv_creds: usize,
    endpoint_idx: u32,
    generation_tag: u16,
    qp_destroyed: &Arc<AtomicBool>,
) {
    let destroyed = qp_opt.is_none_or(|qp| {
        let ok = rail.retire_or_defer_qp_entry(
            qp,
            Some((endpoint_idx, generation_tag)),
            send_creds,
            recv_creds,
            Some(Arc::clone(qp_destroyed)),
        );
        if ok {
            let post_snap = rail.core.poll_epoch.load(Ordering::Acquire);
            if (post_snap & 1) == 1 {
                while rail.core.poll_epoch.load(Ordering::Acquire) == post_snap {
                    std::thread::yield_now();
                }
            }
        }
        ok
    });
    if destroyed {
        qp_destroyed.store(true, Ordering::Release);
        if send_creds > 0 || recv_creds > 0 {
            rail.cq_budget.release_split(send_creds, recv_creds);
        }
        let _ = rail
            .registry
            .lock()
            .remove_if_matches(endpoint_idx, generation_tag);
    } else {
        rail.registry
            .lock()
            .retire_to_tombstone_if_matches(endpoint_idx, generation_tag);
    }
}

impl Drop for VerbsEndpointState {
    fn drop(&mut self) {
        let (qp_opt, send_creds, recv_creds) = {
            let mut sub = self.submit_lock.lock();
            (
                sub.qp.take(),
                std::mem::take(&mut sub.ep_send_cq_credits_held),
                std::mem::take(&mut sub.ep_recv_cq_credits_held),
            )
        };
        // Never wait on `poll_epoch` from inside `PollEpochGuard` on the CQ reactor thread:
        // offload live QP destruction + RCU grace + slot reclamation to a short-lived helper.
        if IN_VERBS_CQ_POLL.with(|flag| flag.get()) {
            if let Some(qp) = qp_opt {
                struct OffloadQpGuard {
                    qp: Option<SafeQp>,
                    rail: Arc<VerbsRailInner>,
                    slot: (u32, u16),
                    send_creds: usize,
                    recv_creds: usize,
                    qp_destroyed: Arc<AtomicBool>,
                }
                impl Drop for OffloadQpGuard {
                    fn drop(&mut self) {
                        if let Some(qp) = self.qp.take() {
                            self.rail
                                .registry
                                .lock()
                                .retire_to_tombstone_if_matches(self.slot.0, self.slot.1);
                            self.rail.deferred_qps.lock().push(DeferredQpEntry {
                                qp,
                                slot: Some(self.slot),
                                send_creds: self.send_creds,
                                recv_creds: self.recv_creds,
                                qp_destroyed: Some(Arc::clone(&self.qp_destroyed)),
                                retriable: true,
                            });
                            self.rail.teardown_queue.schedule_deferred_qp_retry(
                                Arc::downgrade(&self.rail),
                                std::time::Duration::from_millis(20),
                                0,
                            );
                        }
                    }
                }
                let rail = Arc::clone(&self.rail);
                let qp_destroyed = Arc::clone(&self.qp_destroyed);
                let endpoint_idx = self.endpoint_idx;
                let generation_tag = self.generation_tag;
                let mut guard = OffloadQpGuard {
                    qp: Some(qp),
                    rail: Arc::clone(&rail),
                    slot: (endpoint_idx, generation_tag),
                    send_creds,
                    recv_creds,
                    qp_destroyed: Arc::clone(&qp_destroyed),
                };
                let _ = std::thread::Builder::new()
                    .name("curvine-verbs-qp-drop".to_string())
                    .spawn(move || {
                        let qp = guard.qp.take();
                        finish_endpoint_drop(
                            &rail,
                            qp,
                            send_creds,
                            recv_creds,
                            endpoint_idx,
                            generation_tag,
                            &qp_destroyed,
                        );
                    });
                return;
            }
        }
        finish_endpoint_drop(
            &self.rail,
            qp_opt,
            send_creds,
            recv_creds,
            self.endpoint_idx,
            self.generation_tag,
            &self.qp_destroyed,
        );
    }
}

fn wake_isolated(waker: Waker) {
    curvine_rdma::wake_waker_isolated(waker);
}

fn wake_all_isolated(waiters: Vec<Waker>) {
    for w in waiters {
        wake_isolated(w);
    }
}

fn should_enable_grh(roce_v2: bool, grh_required: bool, peer_lid: u16) -> bool {
    roce_v2 || grh_required || peer_lid == 0
}

fn validate_peer_handshake(
    rail_info: &RailInfo,
    grh_required: bool,
    peer_blob: &VerbsHandshakeBlob,
    config: &VerbsConfig,
) -> RdmaResult<()> {
    if rail_info.roce_v2 {
        return validate_peer_roce_gid(
            true,
            rail_info.local_ip,
            peer_blob.gid,
            config.allow_foreign_subnet,
            config.ipv4_prefix_len,
            config.ipv6_prefix_len,
        );
    }
    // Native InfiniBand validation: require reachable IB LID and reject RoCE IPv4-mapped GIDs
    // or unreachable cross-subnet IB routes when `allow_foreign_subnet = false`.
    if peer_blob.lid == 0 {
        return Err(RdmaError::HandshakeRejected(
            "native InfiniBand peer handshake missing non-zero LID".to_string(),
        ));
    }
    if grh_required && peer_blob.gid == [0u8; 16] {
        return Err(RdmaError::HandshakeRejected(
            "native InfiniBand port requires GRH but peer handshake GID is all-zero".to_string(),
        ));
    }
    if std::net::Ipv6Addr::from(peer_blob.gid)
        .to_ipv4_mapped()
        .is_some()
    {
        return Err(RdmaError::HandshakeRejected(
            "RoCE IPv4-mapped peer GID incompatible with native InfiniBand rail".to_string(),
        ));
    }
    let same_ib_prefix = rail_info.gid[..8] == peer_blob.gid[..8] || rail_info.gid[..8] == [0u8; 8];
    if !same_ib_prefix {
        return Err(RdmaError::HandshakeRejected(
            "cross-subnet native InfiniBand routing requires SA path record / router LID resolution (unsupported)"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_peer_roce_gid(
    roce_v2: bool,
    local_ip: Option<IpAddr>,
    peer_gid: [u8; 16],
    allow_foreign_subnet: bool,
    ipv4_prefix_len: u8,
    ipv6_prefix_len: u8,
) -> RdmaResult<()> {
    if !roce_v2 && local_ip.is_none() {
        return Ok(());
    }
    if peer_gid == [0u8; 16] {
        return Err(RdmaError::HandshakeRejected(
            "peer GID cannot be all-zero on RoCE rail".to_string(),
        ));
    }
    let peer_ip = gid_to_ip(peer_gid);
    if !is_eligible_gid_ip(peer_ip) {
        return Err(RdmaError::HandshakeRejected(format!(
            "peer GID IP {peer_ip} is not an eligible RoCEv2 address"
        )));
    }
    if let Some(local) = local_ip {
        let same_family = matches!(
            (local, peer_ip),
            (IpAddr::V4(_), IpAddr::V4(_)) | (IpAddr::V6(_), IpAddr::V6(_))
        );
        if !same_family {
            return Err(RdmaError::HandshakeRejected(format!(
                "peer GID IP {peer_ip} address family mismatch with local {local}"
            )));
        }
        if !allow_foreign_subnet && !same_subnet(local, peer_ip, ipv4_prefix_len, ipv6_prefix_len) {
            return Err(RdmaError::HandshakeRejected(format!(
                "peer GID IP {peer_ip} not in local subnet of {local}"
            )));
        }
    }
    Ok(())
}

impl VerbsEndpointState {
    fn deliver_imm(&self, ev: ImmEvent) {
        let wake = self.recv_imm_state.lock().deliver(ev);
        if let Some(w) = wake {
            wake_isolated(w);
        }
    }

    fn notify_recv_imm_fatal(&self, msg: String) {
        let waiters = {
            let mut st = self.recv_imm_state.lock();
            if st.fatal_error.is_none() {
                st.fatal_error = Some(msg);
            }
            st.drain_all_waiters()
        };
        wake_all_isolated(waiters);
    }

    fn process_teardown_task(ep: &Arc<Self>, retry_attempt: u8) {
        enum ErrPlan {
            Return,
            Transition(usize),
            CheckDestroy(bool),
        }
        let plan = {
            let mut sub = ep.submit_lock.lock();
            if sub.qp_quiesced || sub.qp_destroying {
                sub.quiesce_started = false;
                return;
            }
            sub.draining = true;
            if sub.qp_in_err {
                ErrPlan::CheckDestroy(true)
            } else if sub.qp_transitioning_to_err {
                ErrPlan::Return
            } else if let Some(qp_ptr) = sub.qp.as_ref().and_then(|q| q.ptr) {
                sub.qp_transitioning_to_err = true;
                ErrPlan::Transition(qp_ptr.as_ptr() as usize)
            } else {
                ErrPlan::CheckDestroy(false)
            }
        };

        let err_ok = match plan {
            ErrPlan::Return => return,
            ErrPlan::CheckDestroy(ok) => ok,
            ErrPlan::Transition(raw_addr) => {
                // Execute blocking `ibv_modify_qp(IBV_QPS_ERR)` outside `submit_lock` so
                // `DrainTrigger::trigger_drain_and_close` and CqReactor callbacks never stall.
                // `qp_transitioning_to_err` prevents `quiesce_qp_on_teardown` from destroying
                // or removing the QP while this call executes.
                let mut err_attr = ibv_qp_attr {
                    qp_state: IBV_QPS_ERR as u32,
                    ..Default::default()
                };
                let rc = unsafe {
                    (ep.rail.core.lib.modify_qp)(
                        raw_addr as *mut ibv_qp,
                        &mut err_attr,
                        IBV_QP_STATE,
                    )
                };
                if rc != 0 {
                    tracing::warn!(
                        qp_num = ep.qp_num,
                        rc,
                        "ibv_modify_qp(IBV_QPS_ERR) failed; escalating to checked QP teardown"
                    );
                }
                let mut sub = ep.submit_lock.lock();
                sub.qp_transitioning_to_err = false;
                if rc == 0 {
                    sub.qp_in_err = true;
                    true
                } else {
                    false
                }
            }
        };

        let should_destroy_now = {
            let mut sub = ep.submit_lock.lock();
            if sub.qp_quiesced {
                sub.quiesce_started = false;
                return;
            }
            let pending_cqes = sub.posted_sends > 0 || sub.posted_recvs > 0;
            if err_ok && pending_cqes && !ep.rail.rail_failed.load(Ordering::Acquire) {
                // Keep QP installed until CqReactor flushes the remaining CQEs, then re-enqueue
                // when `posted_sends == 0 && posted_recvs == 0` so responder DMA quiesces too.
                sub.quiesce_started = false;
                false
            } else {
                true
            }
        };
        if should_destroy_now {
            Self::quiesce_qp_on_teardown(ep, None, retry_attempt);
        }
    }

    fn quiesce_qp_on_teardown(ep: &Arc<Self>, orphaned_reason: Option<&str>, retry_attempt: u8) {
        let taken_qp = loop {
            let mut sub = ep.submit_lock.lock();
            sub.draining = true;
            if orphaned_reason.is_some() {
                sub.reactor_stopped = true;
            }
            if sub.qp_quiesced || sub.qp_destroying {
                return;
            }
            if sub.qp_transitioning_to_err {
                drop(sub);
                std::thread::yield_now();
                continue;
            }
            sub.quiesce_started = true;
            let qp = sub.qp.take();
            if qp.is_some() {
                sub.qp_destroying = true;
            }
            break qp;
        };
        if let Some(mut qp) = taken_qp {
            let mut destroyed_here = false;
            let mut last_err = 0;
            for _ in 0..5 {
                match qp.try_destroy() {
                    Ok(()) => {
                        destroyed_here = true;
                        break;
                    }
                    Err(rc) => {
                        last_err = rc;
                        if rc == libc::EBUSY {
                            std::thread::yield_now();
                        } else {
                            break;
                        }
                    }
                }
            }
            if !destroyed_here {
                tracing::error!(
                    qp_num = ep.qp_num,
                    rc = last_err,
                    retry_attempt,
                    "ibv_destroy_qp failed during quiescence; retaining QP, CQ credits, and MR quarantine"
                );
                let (orphaned_wrs, fast_retry) = {
                    let mut sub = ep.submit_lock.lock();
                    let fast_retry = retry_attempt < 20;
                    sub.qp = Some(qp);
                    if !fast_retry {
                        // Fast retries exhausted: retire the registry slot tombstone so `VerbsRailInner`
                        // owns no strong ref to `ep` (breaking any cycle), while `TeardownQueue`'s
                        // delayed Weak backoff keeps retrying destruction as long as `ep` (such as an
                        // `MrPool` quarantine) remains alive!
                        sub.quiesce_started = false;
                    }
                    sub.qp_destroying = false;
                    let mut wrs = Vec::new();
                    if orphaned_reason.is_some() || sub.reactor_stopped || !fast_retry {
                        for track in &mut sub.slot_meta {
                            if let Some(wr_id) = track.active_wr_id.take() {
                                wrs.push(wr_id);
                                track.sq_wqes = 0;
                                track.cq_credits = 0;
                            }
                        }
                        sub.posted_sends = 0;
                        sub.posted_recvs = 0;
                        sub.sq_in_flight = 0;
                    }
                    // Retain `ep_cq_credits_held` until QP destruction actually succeeds so
                    // sibling endpoints cannot overcommit the shared CQ while the QP is live!
                    (wrs, fast_retry)
                };
                if !fast_retry {
                    ep.rail
                        .registry
                        .lock()
                        .retire_to_tombstone_if_matches(ep.endpoint_idx, ep.generation_tag);
                }
                let recorded_reason = ep.terminal_reason.lock().clone();
                let settle_reason = orphaned_reason.map(str::to_string).unwrap_or_else(|| {
                    recorded_reason.unwrap_or_else(|| {
                        if fast_retry {
                            "QP destruction failed during teardown".to_string()
                        } else {
                            "QP destruction delayed during teardown".to_string()
                        }
                    })
                });
                if !fast_retry || orphaned_reason.is_some() {
                    ep.alive.store(false, Ordering::Release);
                    ep.notify_recv_imm_fatal(settle_reason.clone());
                }
                for wr_id in orphaned_wrs {
                    ep.waiters
                        .complete(wr_id, Err(RdmaError::QpFatal(settle_reason.clone())));
                }
                if fast_retry {
                    let delay_ms = if orphaned_reason.is_none() { 2 } else { 1 };
                    ep.rail.teardown_queue.enqueue_delayed(
                        Arc::downgrade(ep),
                        std::time::Duration::from_millis(delay_ms),
                        retry_attempt + 1,
                    );
                } else {
                    let shift = (retry_attempt - 20).min(3);
                    let delay_ms = (20u64 << shift).min(100);
                    ep.rail.teardown_queue.enqueue_delayed(
                        Arc::downgrade(ep),
                        std::time::Duration::from_millis(delay_ms),
                        retry_attempt.saturating_add(1),
                    );
                }
                return;
            }
            drop(qp);
            ep.rail.registry.lock().remove_qp_mapping_if_matches(
                ep.qp_num,
                ep.endpoint_idx,
                ep.generation_tag,
            );
            // Post-destruction RCU grace period: now that `ibv_destroy_qp` completed (so no
            // future `poll_cq` can yield completions for this QP), wait for any `poll_batch`
            // currently in progress that could have harvested a stale CQE before `ibv_destroy_qp`
            // to finish before recycling the endpoint slot or `qp_num`.
            let post_snap = ep.rail.core.poll_epoch.load(Ordering::Acquire);
            if (post_snap & 1) == 1 {
                while ep.rail.core.poll_epoch.load(Ordering::Acquire) == post_snap {
                    std::thread::yield_now();
                }
            }
        } else {
            return;
        }

        let (orphaned_wrs, send_credits, recv_credits, drain_waiters, should_remove_registry) = {
            let mut sub = ep.submit_lock.lock();
            sub.qp_destroying = false;
            sub.qp_quiesced = true;
            ep.qp_destroyed.store(true, Ordering::Release);
            sub.partial_submit_unconfirmed = false;
            let mut wrs = Vec::new();
            for track in &mut sub.slot_meta {
                if let Some(wr_id) = track.active_wr_id.take() {
                    wrs.push(wr_id);
                    track.sq_wqes = 0;
                    track.cq_credits = 0;
                }
            }
            sub.posted_sends = 0;
            sub.posted_recvs = 0;
            sub.sq_in_flight = 0;
            let send_creds = std::mem::take(&mut sub.ep_send_cq_credits_held);
            let recv_creds = std::mem::take(&mut sub.ep_recv_cq_credits_held);
            let waiters = sub.maybe_mark_drained();
            let remove = !sub.reactor_stopped && ep.handle_dropped.load(Ordering::Acquire);
            (wrs, send_creds, recv_creds, waiters, remove)
        };

        let recorded_reason = ep.terminal_reason.lock().clone();
        let settle_reason = orphaned_reason.map(str::to_string).unwrap_or_else(|| {
            recorded_reason.unwrap_or_else(|| "QP destroyed during teardown".to_string())
        });
        ep.alive.store(false, Ordering::Release);
        // Notify receive waiters AFTER `ibv_destroy_qp` + `poll_epoch` RCU grace barrier proves all
        // preceding CQEs (including earlier `RECV_WITH_IMM`) have already been delivered in order!
        ep.notify_recv_imm_fatal(settle_reason.clone());
        ep.rail.cq_budget.release_split(send_credits, recv_credits);
        for wr_id in orphaned_wrs {
            ep.waiters
                .complete(wr_id, Err(RdmaError::QpFatal(settle_reason.clone())));
        }
        wake_all_isolated(drain_waiters);
        if should_remove_registry {
            let _ = ep
                .rail
                .registry
                .lock()
                .remove_if_matches(ep.endpoint_idx, ep.generation_tag);
        } else {
            let _ = ep
                .rail
                .registry
                .lock()
                .reclaim_retired_if_matches(ep.endpoint_idx, ep.generation_tag);
        }
    }

    fn trigger_drain_with_error(self: &Arc<Self>, reason: String) {
        self.alive.store(false, Ordering::Release);
        {
            let mut tr = self.terminal_reason.lock();
            if tr.is_none() {
                *tr = Some(reason.clone());
            }
        }
        let reactor_dead = self.rail.rail_failed.load(Ordering::Acquire);
        if reactor_dead {
            self.notify_recv_imm_fatal(reason);
        }

        let enqueue = {
            let mut sub = self.submit_lock.lock();
            sub.draining = true;
            if reactor_dead {
                sub.reactor_stopped = true;
            }
            if !sub.qp_quiesced && !sub.quiesce_started {
                sub.quiesce_started = true;
                true
            } else {
                false
            }
        };
        if enqueue {
            self.rail.enqueue_teardown(Arc::clone(self), 0);
        }
    }

    fn on_unsignaled_cqe_error(self: &Arc<Self>, reason: String) {
        self.alive.store(false, Ordering::Release);
        self.notify_recv_imm_fatal(reason);

        let (cq_rel, drain_waiters, enqueue) = {
            let mut sub = self.submit_lock.lock();
            let cq_rel = sub.ep_send_cq_credits_held.min(1);
            sub.ep_send_cq_credits_held -= cq_rel;
            sub.unsignaled_cq_credits_spent = sub.unsignaled_cq_credits_spent.saturating_add(1);
            sub.draining = true;
            let need_td = !sub.qp_quiesced && !sub.quiesce_started;
            if need_td {
                sub.quiesce_started = true;
            }
            (cq_rel, sub.maybe_mark_drained(), need_td)
        };
        self.rail.cq_budget.release_send(cq_rel);
        wake_all_isolated(drain_waiters);
        if enqueue {
            self.rail.enqueue_teardown(Arc::clone(self), 0);
        }
    }

    fn on_send_cqe_harvested(self: &Arc<Self>, wr_id: u64, res: RdmaResult<()>) {
        let is_fatal = res.is_err();
        let (_, _, slot_idx) = unpack_wr_id(wr_id);
        let (released_credits, drain_waiters, enqueue) = {
            let mut sub = self.submit_lock.lock();
            let taken = sub.slot_meta.get_mut(slot_idx as usize).and_then(|track| {
                if track.active_wr_id == Some(wr_id) {
                    track.active_wr_id = None;
                    let wqes = usize::from(track.sq_wqes);
                    let creds = usize::from(track.cq_credits);
                    track.sq_wqes = 0;
                    track.cq_credits = 0;
                    Some((wqes, creds))
                } else {
                    None
                }
            });
            let Some((wqes, mut credits)) = taken else {
                // Ignore stale/unmatched WR completions BEFORE touching live endpoint health!
                return;
            };
            sub.posted_sends = sub.posted_sends.saturating_sub(1);
            sub.sq_in_flight = sub.sq_in_flight.saturating_sub(wqes);
            if credits == 2 && sub.unsignaled_cq_credits_spent > 0 {
                credits -= 1;
                sub.unsignaled_cq_credits_spent -= 1;
            }
            let cq_rel = sub.ep_send_cq_credits_held.min(credits);
            sub.ep_send_cq_credits_held -= cq_rel;
            if is_fatal {
                sub.draining = true;
            }
            let need_td = sub.draining
                && !sub.qp_quiesced
                && !sub.quiesce_started
                && (is_fatal || (sub.posted_sends == 0 && sub.posted_recvs == 0));
            if need_td {
                sub.quiesce_started = true;
            }
            (cq_rel, sub.maybe_mark_drained(), need_td)
        };
        if is_fatal {
            self.alive.store(false, Ordering::Release);
            if let Err(ref e) = res {
                self.notify_recv_imm_fatal(e.to_string());
            }
        }
        self.rail.cq_budget.release_send(released_credits);
        self.waiters.complete(wr_id, res);
        wake_all_isolated(drain_waiters);
        if enqueue {
            self.rail.enqueue_teardown(Arc::clone(self), 0);
        }
    }

    fn on_recv_cqe(self: &Arc<Self>, wc_status: u32) {
        let (cq_rel, unexpected_flush_or_err, drain_waiters, enqueue) = {
            let mut sub = self.submit_lock.lock();
            let cq_rel = sub.ep_recv_cq_credits_held.min(1);
            sub.ep_recv_cq_credits_held -= cq_rel;
            sub.posted_recvs = sub.posted_recvs.saturating_sub(1);
            let unexpected =
                wc_status != IBV_WC_SUCCESS && (wc_status != IBV_WC_WR_FLUSH_ERR || !sub.draining);
            if unexpected {
                sub.draining = true;
            }
            let need_td = sub.draining
                && !sub.qp_quiesced
                && !sub.quiesce_started
                && (unexpected || (sub.posted_sends == 0 && sub.posted_recvs == 0));
            if need_td {
                sub.quiesce_started = true;
            }
            (cq_rel, unexpected, sub.maybe_mark_drained(), need_td)
        };
        if unexpected_flush_or_err {
            self.alive.store(false, Ordering::Release);
            let msg = if wc_status == IBV_WC_WR_FLUSH_ERR {
                "unexpected RECV WR flush (hardware transitioned QP to ERR)".to_string()
            } else {
                format!(
                    "RECV WQE failed with status={}",
                    self.rail.core.lib.format_wc_status(wc_status)
                )
            };
            self.notify_recv_imm_fatal(msg);
        }
        self.rail.cq_budget.release_recv(cq_rel);
        wake_all_isolated(drain_waiters);
        if enqueue {
            self.rail.enqueue_teardown(Arc::clone(self), 0);
        }
    }

    fn fail_on_reactor_exit(self: &Arc<Self>, reason: &str) {
        self.alive.store(false, Ordering::Release);
        self.notify_recv_imm_fatal(reason.to_string());
        Self::quiesce_qp_on_teardown(self, Some(reason), 0);
    }
}

struct VerbsEndpointDrainTrigger(std::sync::Weak<VerbsEndpointState>);
impl DrainTrigger for VerbsEndpointDrainTrigger {
    fn trigger_drain_and_close(&self) {
        if let Some(ep) = self.0.upgrade() {
            ep.trigger_drain_with_error("drain trigger invoked".to_string());
        }
    }
}

struct VerbsEndpoint {
    state: Arc<VerbsEndpointState>,
    drain_trigger: Arc<dyn DrainTrigger>,
    local_bytes: [u8; VERBS_HANDSHAKE_LEN],
}

impl Drop for VerbsEndpoint {
    fn drop(&mut self) {
        self.state.handle_dropped.store(true, Ordering::Release);
        self.state
            .trigger_drain_with_error("endpoint handle dropped".to_string());
        // Only remove from `EndpointRegistry` immediately if QP quiescence is already confirmed;
        // otherwise keep `VerbsEndpointState` installed until TeardownWorker destroys the QP.
        if self.state.submit_lock.lock().qp_quiesced {
            let _ = self
                .state
                .rail
                .registry
                .lock()
                .remove_if_matches(self.state.endpoint_idx, self.state.generation_tag);
        }
    }
}

struct OneSidedOp {
    local_addr: u64,
    local_lkey: u32,
    remote_addr: u64,
    remote_rkey: u64,
    len: u32,
    opcode: u32,
    imm_data: Option<u32>,
}

impl VerbsEndpoint {
    fn submit_one_sided(&self, op: OneSidedOp) -> CompletionFuture {
        if self.state.rail.rail_failed.load(Ordering::Acquire) {
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                self.state
                    .rail
                    .rail_failure_reason
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "CQ reactor stopped".to_string()),
            )));
        }
        let Ok(rkey32) = u32::try_from(op.remote_rkey) else {
            return CompletionFuture::ready(Err(RdmaError::InvalidToken(format!(
                "Verbs rkey exceeds 32 bits: {}",
                op.remote_rkey
            ))));
        };
        if op.len == 0 {
            return CompletionFuture::ready(Err(RdmaError::InvalidToken(
                "one-sided RDMA operation length must be > 0".to_string(),
            )));
        }

        let is_chained = op.imm_data.is_some();
        let sq_wqes: u8 = if is_chained { 2 } else { 1 };
        let cq_credits: u8 = if is_chained { 2 } else { 1 };

        let mut sub = self.state.submit_lock.lock();
        if sub.draining || !self.state.alive.load(Ordering::Acquire) {
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "endpoint is draining or closed".to_string(),
            )));
        }
        let Some(qp_ptr) = sub.qp.as_ref().and_then(|q| q.ptr).map(|p| p.as_ptr()) else {
            return CompletionFuture::ready(Err(RdmaError::QpFatal(
                "endpoint QP already destroyed".to_string(),
            )));
        };
        if sub.sq_in_flight + usize::from(sq_wqes) > self.state.max_send_wr {
            return CompletionFuture::ready(Err(RdmaError::PoolExhausted));
        }
        if let Err(e) = self
            .state
            .rail
            .cq_budget
            .try_reserve(usize::from(cq_credits))
        {
            return CompletionFuture::ready(Err(e));
        }

        let wr_id = match self.state.waiters.allocate(self.state.endpoint_idx) {
            Ok(id) => id,
            Err(e) => {
                self.state
                    .rail
                    .cq_budget
                    .release_send(usize::from(cq_credits));
                drop(sub);
                if e.is_qp_fatal() {
                    self.state.trigger_drain_with_error(e.to_string());
                }
                return CompletionFuture::ready(Err(e));
            }
        };
        let unsignaled_id = match pack_wr_id(
            self.state.generation_tag,
            self.state.endpoint_idx,
            UNSIGNALED_WR_SLOT_SENTINEL,
        ) {
            Ok(id) => id,
            Err(e) => {
                self.state.waiters.abandon_allocated(wr_id);
                self.state
                    .rail
                    .cq_budget
                    .release_send(usize::from(cq_credits));
                drop(sub);
                if e.is_qp_fatal() {
                    self.state.trigger_drain_with_error(e.to_string());
                }
                return CompletionFuture::ready(Err(e));
            }
        };

        let mut sge = ibv_sge {
            addr: op.local_addr,
            length: op.len,
            lkey: op.local_lkey,
        };
        let num_sge = if op.len > 0 { 1 } else { 0 };
        let (rc, partial_second_failed) = if let Some(seq_id) = op.imm_data {
            let mut wr_send = ibv_send_wr {
                wr_id,
                next: std::ptr::null_mut(),
                sg_list: std::ptr::null_mut(),
                num_sge: 0,
                opcode: IBV_WR_SEND_WITH_IMM,
                send_flags: IBV_SEND_SIGNALED,
                imm_data: seq_id.to_be(),
                ..Default::default()
            };
            let mut wr_write = ibv_send_wr {
                wr_id: unsignaled_id,
                next: &mut wr_send,
                sg_list: if num_sge > 0 {
                    &mut sge
                } else {
                    std::ptr::null_mut()
                },
                num_sge,
                opcode: op.opcode,
                send_flags: 0,
                remote_addr: op.remote_addr,
                rkey: rkey32,
                ..Default::default()
            };
            let mut bad_wr: *mut ibv_send_wr = std::ptr::null_mut();
            let rc = unsafe {
                self.state
                    .rail
                    .core
                    .lib
                    .post_send(qp_ptr, &mut wr_write, &mut bad_wr)
            };
            let second_ptr = (&raw mut wr_send) as usize;
            (
                rc,
                rc != 0 && !bad_wr.is_null() && (bad_wr as usize) == second_ptr,
            )
        } else {
            let mut wr = ibv_send_wr {
                wr_id,
                next: std::ptr::null_mut(),
                sg_list: if num_sge > 0 {
                    &mut sge
                } else {
                    std::ptr::null_mut()
                },
                num_sge,
                opcode: op.opcode,
                send_flags: IBV_SEND_SIGNALED,
                remote_addr: op.remote_addr,
                rkey: rkey32,
                ..Default::default()
            };
            let mut bad_wr: *mut ibv_send_wr = std::ptr::null_mut();
            let rc = unsafe {
                self.state
                    .rail
                    .core
                    .lib
                    .post_send(qp_ptr, &mut wr, &mut bad_wr)
            };
            (rc, false)
        };

        if rc != 0 {
            self.state.waiters.abandon_allocated(wr_id);
            if partial_second_failed {
                // `wr_write` entered SQ unsignaled while `wr_send` was rejected: keep its 1 CQ
                // credit, transition QP + tear down off-thread to prove hardware DMA quiescence.
                let reason =
                    "partial chained send submission left unsignaled WRITE in SQ".to_string();
                self.state.rail.cq_budget.release_send(1);
                sub.ep_send_cq_credits_held += 1;
                sub.partial_submit_unconfirmed = true;
                sub.draining = true;
                let reactor_dead = self.state.rail.rail_failed.load(Ordering::Acquire);
                if reactor_dead {
                    sub.reactor_stopped = true;
                }
                let enqueue = !sub.qp_quiesced && !sub.quiesce_started;
                if enqueue {
                    sub.quiesce_started = true;
                }
                self.state.alive.store(false, Ordering::Release);
                drop(sub);
                {
                    let mut tr = self.state.terminal_reason.lock();
                    if tr.is_none() {
                        *tr = Some(reason.clone());
                    }
                }
                if reactor_dead {
                    self.state.notify_recv_imm_fatal(reason);
                }
                if enqueue {
                    self.state.rail.enqueue_teardown(Arc::clone(&self.state), 0);
                }
                return CompletionFuture::ready(Err(RdmaError::QpFatal(
                    "partial chained send submission".to_string(),
                )));
            }
            self.state
                .rail
                .cq_budget
                .release_send(usize::from(cq_credits));
            drop(sub);
            return match rc {
                libc::ENOMEM => CompletionFuture::ready(Err(RdmaError::PoolExhausted)),
                _ => {
                    let msg = format!("ibv_post_send failed with rc={rc}");
                    self.state.trigger_drain_with_error(msg.clone());
                    CompletionFuture::ready(Err(RdmaError::QpFatal(msg)))
                }
            };
        }

        let (_, _, slot_idx) = unpack_wr_id(wr_id);
        sub.posted_sends += 1;
        sub.sq_in_flight += usize::from(sq_wqes);
        sub.ep_send_cq_credits_held += usize::from(cq_credits);
        sub.slot_meta[slot_idx as usize] = WrSlotTrack {
            active_wr_id: Some(wr_id),
            sq_wqes,
            cq_credits,
        };
        drop(sub);

        CompletionFuture::pending(
            Arc::clone(&self.state.waiters),
            wr_id,
            Some(Arc::clone(&self.drain_trigger)),
        )
    }
}

unsafe impl RdmaEndpoint for VerbsEndpoint {
    fn id(&self) -> u64 {
        self.state.id
    }

    fn endpoint_idx(&self) -> u32 {
        self.state.endpoint_idx
    }

    fn rail_index(&self) -> u32 {
        self.state.rail.rail_info.rail_index
    }

    fn generation_tag(&self) -> u16 {
        self.state.generation_tag
    }

    fn is_alive(&self) -> bool {
        self.state.alive.load(Ordering::Acquire)
            && !self.state.rail.rail_failed.load(Ordering::Acquire)
    }

    fn local_handshake(&self) -> &[u8] {
        &self.local_bytes
    }

    unsafe fn post_write(&self, req: RdmaWriteReq) -> CompletionFuture {
        self.submit_one_sided(OneSidedOp {
            local_addr: req.local_addr,
            local_lkey: req.local_lkey,
            remote_addr: req.remote_addr,
            remote_rkey: req.remote_rkey,
            len: req.len,
            opcode: IBV_WR_RDMA_WRITE,
            imm_data: req.imm_data,
        })
    }

    unsafe fn post_read(&self, req: RdmaReadReq) -> CompletionFuture {
        self.submit_one_sided(OneSidedOp {
            local_addr: req.local_addr,
            local_lkey: req.local_lkey,
            remote_addr: req.remote_addr,
            remote_rkey: req.remote_rkey,
            len: req.len,
            opcode: IBV_WR_RDMA_READ,
            imm_data: None,
        })
    }

    fn post_recv_imm(&self, count: usize) -> RdmaResult<()> {
        if count == 0 {
            return Ok(());
        }
        if self.state.rail.rail_failed.load(Ordering::Acquire) {
            return Err(RdmaError::QpFatal("CQ reactor stopped".to_string()));
        }
        let mut sub = self.state.submit_lock.lock();
        if sub.draining || !self.state.alive.load(Ordering::Acquire) {
            return Err(RdmaError::QpFatal(
                "cannot post_recv_imm on draining endpoint".to_string(),
            ));
        }
        let Some(qp_ptr) = sub.qp.as_ref().and_then(|q| q.ptr).map(|p| p.as_ptr()) else {
            return Err(RdmaError::QpFatal(
                "cannot post_recv_imm after QP destruction".to_string(),
            ));
        };
        if sub.posted_recvs.saturating_add(count) > self.state.max_recv_wr {
            return Err(RdmaError::PoolExhausted);
        }
        self.state.rail.cq_budget.try_reserve_recv(count)?;

        let wr_id = match pack_wr_id(
            self.state.generation_tag,
            self.state.endpoint_idx,
            RECV_WR_SLOT_SENTINEL,
        ) {
            Ok(id) => id,
            Err(e) => {
                self.state.rail.cq_budget.release_recv(count);
                drop(sub);
                if e.is_qp_fatal() {
                    self.state.trigger_drain_with_error(e.to_string());
                }
                return Err(e);
            }
        };
        let mut wrs = vec![
            ibv_recv_wr {
                wr_id,
                next: std::ptr::null_mut(),
                sg_list: std::ptr::null_mut(),
                num_sge: 0,
                _pad: 0,
            };
            count
        ];
        // Obtain the base raw pointer once after allocation so chained `next` links never mix
        // `&mut` slice indexing borrows with raw pointers across elements.
        let base_ptr = wrs.as_mut_ptr();
        for idx in 0..(count - 1) {
            // SAFETY: `idx + 1 < count`, so both pointers lie within `wrs`'s allocation.
            unsafe {
                (*base_ptr.add(idx)).next = base_ptr.add(idx + 1);
            }
        }
        let mut bad_wr: *mut ibv_recv_wr = std::ptr::null_mut();
        let rc = unsafe {
            self.state
                .rail
                .core
                .lib
                .post_recv(qp_ptr, base_ptr, &mut bad_wr)
        };
        if rc != 0 {
            let mut accepted = 0usize;
            if !bad_wr.is_null() {
                let start = base_ptr as usize;
                let bad = bad_wr as usize;
                if bad >= start {
                    accepted = ((bad - start) / std::mem::size_of::<ibv_recv_wr>()).min(count);
                    sub.posted_recvs += accepted;
                    sub.ep_recv_cq_credits_held += accepted;
                }
            }
            self.state.rail.cq_budget.release_recv(count - accepted);
            drop(sub);
            // `post_recv_imm` returns only `Result<()>`: if a prefix was accepted (`accepted > 0`),
            // retrying the caller's batch could overflow `max_recv_wr`, so escalate to fatal drain.
            if rc == libc::ENOMEM && accepted == 0 {
                return Err(RdmaError::PoolExhausted);
            }
            let msg = format!("ibv_post_recv failed with rc={rc} (accepted={accepted}/{count})");
            self.state.trigger_drain_with_error(msg.clone());
            return Err(RdmaError::QpFatal(msg));
        }
        sub.posted_recvs += count;
        sub.ep_recv_cq_credits_held += count;
        Ok(())
    }

    fn poll_recv_imm_waiter(
        &self,
        waiter_id: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<RdmaResult<ImmEvent>> {
        let mut cloned_waker: Option<Waker> = None;
        loop {
            let (ready, dropped_waker) = {
                let mut st = self.state.recv_imm_state.lock();
                let (poll, old) = st.poll_waiter(waiter_id, cx);
                if poll.is_some() {
                    (poll, old)
                } else if let Some(cw) = cloned_waker.take() {
                    let old_reg = st.register_waiter(waiter_id, cw);
                    (Some(Poll::Pending), old_reg)
                } else {
                    (None, None)
                }
            };
            drop(dropped_waker);
            if let Some(poll) = ready {
                drop(cloned_waker);
                return poll;
            }
            cloned_waker = Some(cx.waker().clone());
        }
    }

    fn cancel_recv_imm_waiter(&self, waiter_id: u64) {
        let (old, handoff) = self.state.recv_imm_state.lock().cancel_waiter(waiter_id);
        drop(old);
        if let Some(w) = handoff {
            wake_isolated(w);
        }
    }

    fn trigger_drain_and_close(&self) {
        self.state
            .trigger_drain_with_error("trigger_drain_and_close".to_string());
    }

    fn poll_drained_waiter(&self, waiter_id: &mut Option<u64>, cx: &mut Context<'_>) -> Poll<()> {
        let mut cloned_waker: Option<Waker> = None;
        loop {
            let (ready, stale_waker) = {
                let mut sub = self.state.submit_lock.lock();
                if sub.drained {
                    let old = waiter_id.take().and_then(|id| {
                        sub.drain_waiters
                            .iter()
                            .position(|(wid, _)| *wid == id)
                            .map(|pos| sub.drain_waiters.swap_remove(pos).1)
                    });
                    (Some(Poll::Ready(())), old)
                } else if let Some(cw) = cloned_waker.take() {
                    let old = if let Some(id) = *waiter_id {
                        if let Some((_, existing)) =
                            sub.drain_waiters.iter_mut().find(|(wid, _)| *wid == id)
                        {
                            Some(std::mem::replace(existing, cw))
                        } else {
                            let new_id = sub.next_drain_waiter_id.max(1);
                            sub.next_drain_waiter_id = new_id.wrapping_add(1).max(1);
                            sub.drain_waiters.push((new_id, cw));
                            *waiter_id = Some(new_id);
                            None
                        }
                    } else {
                        let new_id = sub.next_drain_waiter_id.max(1);
                        sub.next_drain_waiter_id = new_id.wrapping_add(1).max(1);
                        sub.drain_waiters.push((new_id, cw));
                        *waiter_id = Some(new_id);
                        None
                    };
                    (Some(Poll::Pending), old)
                } else {
                    (None, None)
                }
            };
            drop(stale_waker);
            if let Some(poll) = ready {
                drop(cloned_waker);
                return poll;
            }
            cloned_waker = Some(cx.waker().clone());
        }
    }

    fn cancel_drained_waiter(&self, waiter_id: u64) {
        let removed = {
            let mut sub = self.state.submit_lock.lock();
            sub.drain_waiters
                .iter()
                .position(|(wid, _)| *wid == waiter_id)
                .map(|pos| sub.drain_waiters.remove(pos).1)
        };
        drop(removed);
    }

    fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
        Arc::clone(&self.drain_trigger)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_rdma::DEFAULT_MIN_RNR_TIMER;

    #[test]
    fn cq_budget_and_recv_imm_mailbox_preserve_limits_and_handoff() {
        let budget = CqBudget::new(4);
        assert_eq!(budget.send_headroom, 2);
        // `try_reserve_recv` must leave `send_headroom` credits exclusively for sends.
        assert!(budget.try_reserve_recv(2).is_ok());
        assert!(matches!(
            budget.try_reserve_recv(1),
            Err(RdmaError::PoolExhausted)
        ));
        assert!(budget.try_reserve(2).is_ok());
        budget.release_split(2, 2);
        assert!(budget.try_reserve(3).is_ok());
        assert!(matches!(
            budget.try_reserve(2),
            Err(RdmaError::PoolExhausted)
        ));
        assert!(budget.try_reserve(1).is_ok());
        budget.release_send(4);
        assert!(budget.try_reserve(4).is_ok());

        // RoCE address-family & all-zero GID validation regardless of `allow_foreign_subnet`.
        let local_v4 = Some(IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 1, 10)));
        let foreign_v4 = crate::gid::ipv4_to_mapped_gid(std::net::Ipv4Addr::new(10, 0, 2, 10));
        let v6_global = std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, 0x42).octets();
        assert!(matches!(
            validate_peer_roce_gid(true, local_v4, [0u8; 16], true, 24, 64),
            Err(RdmaError::HandshakeRejected(_))
        ));
        assert!(matches!(
            validate_peer_roce_gid(true, local_v4, v6_global, true, 24, 64),
            Err(RdmaError::HandshakeRejected(_))
        ));
        assert!(matches!(
            validate_peer_roce_gid(true, local_v4, foreign_v4, false, 24, 64),
            Err(RdmaError::HandshakeRejected(_))
        ));
        assert!(validate_peer_roce_gid(true, local_v4, foreign_v4, true, 24, 64).is_ok());
        let lo_v4_gid = crate::gid::ipv4_to_mapped_gid(std::net::Ipv4Addr::LOCALHOST);
        let bcast_v4_gid = crate::gid::ipv4_to_mapped_gid(std::net::Ipv4Addr::BROADCAST);
        assert!(matches!(
            validate_peer_roce_gid(true, local_v4, lo_v4_gid, true, 24, 64),
            Err(RdmaError::HandshakeRejected(_))
        ));
        assert!(matches!(
            validate_peer_roce_gid(true, local_v4, bcast_v4_gid, true, 24, 64),
            Err(RdmaError::HandshakeRejected(_))
        ));

        // Panicking receive waker inside `wake_isolated` must not unwind.
        fn panicking_waker() -> Waker {
            struct PanicWaker;
            impl std::task::Wake for PanicWaker {
                fn wake(self: Arc<Self>) {
                    panic!("deliberate recv waker panic");
                }
            }
            Waker::from(Arc::new(PanicWaker))
        }
        let mut panic_mb = RecvImmMailbox::default();
        let mut pw_id = None;
        panic_mb.register_waiter(&mut pw_id, panicking_waker());
        panic_mb.fatal_error = Some("fatal".into());
        wake_all_isolated(panic_mb.drain_all_waiters());

        // Panicking handoff waker on `cancel_waiter` must not unwind through `wake_isolated`.
        // Panicking handoff waker on `cancel_waiter` AND panicking payload Drop must not unwind.
        fn panicking_payload_waker() -> Waker {
            struct PanicDrop;
            impl Drop for PanicDrop {
                fn drop(&mut self) {
                    panic!("nested drop panic");
                }
            }
            struct PanicPayloadWaker;
            impl std::task::Wake for PanicPayloadWaker {
                fn wake(self: Arc<Self>) {
                    std::panic::panic_any(PanicDrop);
                }
            }
            Waker::from(Arc::new(PanicPayloadWaker))
        }
        wake_isolated(panicking_payload_waker());

        // Native InfiniBand validation rejects missing LID, IPv4-mapped RoCE GID, and cross-subnet prefix.
        let ib_gid = [0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let ib_rail = RailInfo {
            rail_index: 0,
            device_name: "mlx5_ib0".into(),
            port_num: 1,
            gid_index: 0,
            gid: ib_gid,
            lid: 12,
            active_mtu_bytes: 4096,
            active_mtu_enum: 5,
            active_speed_gbps: 200,
            max_mr_size: u64::MAX,
            numa_node: Some(0),
            local_ip: None,
            roce_v2: false,
        };
        let ib_cfg = VerbsConfig::default();
        let bad_ib_zero_lid = VerbsHandshakeBlob::new(5, 0, 1, 1, ib_gid, 12, 0).unwrap();
        assert!(matches!(
            validate_peer_handshake(&ib_rail, false, &bad_ib_zero_lid, &ib_cfg),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let bad_ib_roce_gid = VerbsHandshakeBlob::new(5, 13, 1, 1, foreign_v4, 12, 0).unwrap();
        assert!(matches!(
            validate_peer_handshake(&ib_rail, false, &bad_ib_roce_gid, &ib_cfg),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let foreign_ib_gid = [0xfe, 0x81, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2];
        let bad_ib_prefix = VerbsHandshakeBlob::new(5, 13, 1, 1, foreign_ib_gid, 12, 0).unwrap();
        assert!(matches!(
            validate_peer_handshake(&ib_rail, false, &bad_ib_prefix, &ib_cfg),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let good_ib = VerbsHandshakeBlob::new(5, 13, 1, 1, ib_gid, 12, 0).unwrap();
        assert!(validate_peer_handshake(&ib_rail, false, &good_ib, &ib_cfg).is_ok());

        let mut handoff_mb = RecvImmMailbox::default();
        let (mut h1, mut h2) = (None, None);
        handoff_mb.register_waiter(&mut h1, Waker::noop().clone());
        handoff_mb.register_waiter(&mut h2, panicking_waker());
        let _ = handoff_mb.deliver(ImmEvent { seq_id: 777 });
        let (old_h, handoff_w) = handoff_mb.cancel_waiter(h1.unwrap());
        drop(old_h);
        wake_isolated(handoff_w.expect("cancel must hand off to second waiter"));

        // Cross-subnet native IB is rejected even when `allow_foreign_subnet = true` until router LID / path record routing is supported.
        let ib_cfg_foreign = VerbsConfig {
            allow_foreign_subnet: true,
            ..ib_cfg
        };
        assert!(matches!(
            validate_peer_handshake(&ib_rail, false, &bad_ib_prefix, &ib_cfg_foreign),
            Err(RdmaError::HandshakeRejected(_))
        ));
        // Even with a pinned waiter cancelled after a sibling waiter observed fatal_error, a subsequent
        // poll must stay terminal rather than surfacing the cancelled pinned ImmEvent.
        let mut pinned_cancel_mb = RecvImmMailbox::default();
        let (mut pc_a, mut pc_b) = (None, None);
        pinned_cancel_mb.register_waiter(&mut pc_a, Waker::noop().clone());
        pinned_cancel_mb.register_waiter(&mut pc_b, Waker::noop().clone());
        let _ = pinned_cancel_mb.deliver(ImmEvent { seq_id: 4242 });
        pinned_cancel_mb.fatal_error = Some("async fatal".to_string());
        let _ = pinned_cancel_mb.drain_all_waiters();
        let mut cx_pc = Context::from_waker(Waker::noop());
        assert!(matches!(
            pinned_cancel_mb.poll_waiter(&mut pc_b, &mut cx_pc).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));
        let _ = pinned_cancel_mb.cancel_waiter(pc_a.unwrap());
        let mut pc_c = None;
        assert!(matches!(
            pinned_cancel_mb.poll_waiter(&mut pc_c, &mut cx_pc).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));

        // Capacity=3 CQ: active chained send (2 credits) must NOT block RECV replenish (1 credit).
        let tiny_budget = CqBudget::new(3);
        assert_eq!(tiny_budget.send_headroom, 2);
        assert_eq!(tiny_budget.max_recv_budget, 1);
        assert!(tiny_budget.try_reserve(2).is_ok());
        assert!(tiny_budget.try_reserve_recv(1).is_ok());
        assert!(matches!(
            tiny_budget.try_reserve_recv(1),
            Err(RdmaError::PoolExhausted)
        ));

        // Verify RecvImmMailbox pins events to woken waiter and hands off on cancellation.
        let mut mailbox = RecvImmMailbox::default();
        let w1_hit = Arc::new(AtomicBool::new(false));
        let w2_hit = Arc::new(AtomicBool::new(false));

        fn flag_waker(flag: Arc<AtomicBool>) -> Waker {
            struct FlagWaker(Arc<AtomicBool>);
            impl std::task::Wake for FlagWaker {
                fn wake(self: Arc<Self>) {
                    self.0.store(true, Ordering::Release);
                }
            }
            Waker::from(Arc::new(FlagWaker(flag)))
        }

        let wk1 = flag_waker(Arc::clone(&w1_hit));
        let wk2 = flag_waker(Arc::clone(&w2_hit));
        let mut id1 = None;
        let mut id2 = None;
        assert!(mailbox.register_waiter(&mut id1, wk1).is_none());
        assert!(mailbox.register_waiter(&mut id2, wk2).is_none());

        // Deliver 1 event -> pinned to id1 ONLY!
        if let Some(w) = mailbox.deliver(ImmEvent { seq_id: 77 }) {
            w.wake();
        }
        assert!(w1_hit.load(Ordering::Acquire));
        assert!(!w2_hit.load(Ordering::Acquire));

        // Cancel id1 before polling -> must hand off to id2!
        let (old1, handoff) = mailbox.cancel_waiter(id1.unwrap());
        drop(old1);
        if let Some(w) = handoff {
            w.wake();
        }
        assert!(w2_hit.load(Ordering::Acquire));

        // Newcomer polling ahead of id2 must NOT steal the handed-off event!
        let mut newcomer = None;
        let wk3 = flag_waker(Arc::new(AtomicBool::new(false)));
        let mut cx3 = Context::from_waker(&wk3);
        assert!(mailbox.poll_waiter(&mut newcomer, &mut cx3).0.is_none());

        // id2 collects the handed-off event cleanly.
        let wk2_poll = flag_waker(Arc::clone(&w2_hit));
        let mut cx2 = Context::from_waker(&wk2_poll);
        assert!(matches!(
            mailbox.poll_waiter(&mut id2, &mut cx2).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 77 })))
        ));

        // Handoff order when multiple queued events are handed off and waiters cancel out of order,
        // plus surplus newcomer polling concurrently:
        let mut m2 = RecvImmMailbox::default();
        let (mut a, mut b, mut c) = (None, None, None);
        m2.register_waiter(&mut a, Waker::noop().clone());
        m2.register_waiter(&mut b, Waker::noop().clone());
        m2.register_waiter(&mut c, Waker::noop().clone());
        m2.deliver(ImmEvent { seq_id: 5000 });
        m2.deliver(ImmEvent { seq_id: 6000 });
        let _ = m2.cancel_waiter(b.unwrap());
        let _ = m2.cancel_waiter(a.unwrap());
        let mut extra = None;
        let mut cx_extra = Context::from_waker(Waker::noop());
        assert!(matches!(
            m2.poll_waiter(&mut extra, &mut cx_extra).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 6000 })))
        ));
        let mut cx_c = Context::from_waker(Waker::noop());
        assert!(matches!(
            m2.poll_waiter(&mut c, &mut cx_c).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 5000 })))
        ));

        // Earlier delivered ImmEvent must be observed before a subsequent fatal error.
        let mut m3 = RecvImmMailbox::default();
        assert!(m3.deliver(ImmEvent { seq_id: 9001 }).is_none());
        m3.fatal_error = Some("cq fatal".to_string());
        let mut r3 = None;
        let mut cx_r3 = Context::from_waker(Waker::noop());
        assert!(matches!(
            m3.poll_waiter(&mut r3, &mut cx_r3).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 9001 })))
        ));
        assert!(matches!(
            m3.poll_waiter(&mut r3, &mut cx_r3).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));

        // Deliver after terminal error must be ignored rather than surfacing Ok after Err.
        let mut m4 = RecvImmMailbox {
            fatal_error: Some("terminal".to_string()),
            ..Default::default()
        };
        assert!(m4.deliver(ImmEvent { seq_id: 9999 }).is_none());
        let mut r4 = None;
        let mut cx_r4 = Context::from_waker(Waker::noop());
        assert!(matches!(
            m4.poll_waiter(&mut r4, &mut cx_r4).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));

        // Already-pinned event for waiter A must survive waiter B polling `fatal_error` first,
        // while subsequent newcomer waiter C observes `QpFatal`.
        let mut m5 = RecvImmMailbox::default();
        let (mut w_a, mut w_b) = (None, None);
        m5.register_waiter(&mut w_a, Waker::noop().clone());
        m5.register_waiter(&mut w_b, Waker::noop().clone());
        let _ = m5.deliver(ImmEvent { seq_id: 4242 });
        m5.fatal_error = Some("tear".to_string());
        let mut cx_b = Context::from_waker(Waker::noop());
        assert!(matches!(
            m5.poll_waiter(&mut w_b, &mut cx_b).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));
        let mut cx_a = Context::from_waker(Waker::noop());
        assert!(matches!(
            m5.poll_waiter(&mut w_a, &mut cx_a).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 4242 })))
        ));
        let mut w_c = None;
        let mut cx_c = Context::from_waker(Waker::noop());
        assert!(matches!(
            m5.poll_waiter(&mut w_c, &mut cx_c).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));

        // Cancelling a handed-off waiter C after `fatal_observed` must drop C's matching unpinned
        // event rather than shifting C's event (10) onto surviving handed-off waiter D (20).
        let mut m6 = RecvImmMailbox::default();
        let (mut ha, mut hb, mut hc, mut hd, mut hf) = (None, None, None, None, None);
        m6.register_waiter(&mut ha, Waker::noop().clone());
        m6.register_waiter(&mut hb, Waker::noop().clone());
        m6.register_waiter(&mut hc, Waker::noop().clone());
        m6.register_waiter(&mut hd, Waker::noop().clone());
        m6.register_waiter(&mut hf, Waker::noop().clone());
        m6.deliver(ImmEvent { seq_id: 10 });
        m6.deliver(ImmEvent { seq_id: 20 });
        let _ = m6.cancel_waiter(ha.unwrap());
        let _ = m6.cancel_waiter(hb.unwrap());
        m6.fatal_error = Some("tear".to_string());
        let mut cx_hf = Context::from_waker(Waker::noop());
        assert!(matches!(
            m6.poll_waiter(&mut hf, &mut cx_hf).0,
            Some(Poll::Ready(Err(RdmaError::QpFatal(_))))
        ));
        let _ = m6.cancel_waiter(hc.unwrap());
        let mut cx_hd = Context::from_waker(Waker::noop());
        assert!(matches!(
            m6.poll_waiter(&mut hd, &mut cx_hd).0,
            Some(Poll::Ready(Ok(ImmEvent { seq_id: 20 })))
        ));

        // Native IB GRH selection respects `IBV_QPF_GRH_REQUIRED` even when peer LID is non-zero.
        assert!(!should_enable_grh(false, false, 42));
        assert!(should_enable_grh(false, true, 42));
        assert!(should_enable_grh(true, false, 42));
        assert!(should_enable_grh(false, false, 0));
        let ib_rail = RailInfo {
            rail_index: 0,
            device_name: "mlx5_0".to_string(),
            port_num: 1,
            gid_index: 0,
            gid: [0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
            lid: 10,
            active_mtu_bytes: 4096,
            active_mtu_enum: 5,
            active_speed_gbps: 200,
            max_mr_size: 1 << 30,
            numa_node: Some(0),
            local_ip: None,
            roce_v2: false,
        };
        let mut ib_peer = VerbsHandshakeBlob::new(5, 11, 100, 1, [0u8; 16], 12, 0).unwrap();
        assert!(matches!(
            validate_peer_handshake(&ib_rail, true, &ib_peer, &VerbsConfig::default()),
            Err(RdmaError::HandshakeRejected(_))
        ));
        ib_peer.gid = ib_rail.gid;
        assert!(validate_peer_handshake(&ib_rail, true, &ib_peer, &VerbsConfig::default()).is_ok());

        // Configured CQ/QP queue limits remain logical ceilings even if providers round up.
        assert_eq!(effective_cq_budget_cap(256, 64).unwrap(), 64);
        assert_eq!(effective_cq_budget_cap(16, 64).unwrap(), 16);
        assert!(matches!(
            effective_cq_budget_cap(2, 64),
            Err(RdmaError::NoDevice(_))
        ));
        assert_eq!(effective_qp_depths(512, 256, 64, 32).unwrap(), (64, 32));
        assert!(matches!(
            effective_qp_depths(1, 32, 64, 32),
            Err(RdmaError::NoDevice(_))
        ));

        // PollEpochGuard must toggle IN_VERBS_CQ_POLL cleanly and leave poll_epoch even on drop.
        let epoch = AtomicU64::new(0);
        assert!(!IN_VERBS_CQ_POLL.with(|f| f.get()));
        {
            let _g = PollEpochGuard::enter(&epoch);
            assert!(IN_VERBS_CQ_POLL.with(|f| f.get()));
            assert_eq!(epoch.load(Ordering::Acquire), 1);
        }
        assert!(!IN_VERBS_CQ_POLL.with(|f| f.get()));
        assert_eq!(epoch.load(Ordering::Acquire), 2);

        // Registry double-removal of the same (idx, gen) must be idempotent and never double-push.
        let mut reg = EndpointRegistry::new(1);
        let (idx, gen) = reg.reserve().unwrap();
        assert!(reg.remove_if_matches(idx, gen).is_none());
        assert!(reg.remove_if_matches(idx, gen).is_none());
        let (idx2, gen2) = reg.reserve().unwrap();
        assert_eq!(idx2, idx);
        assert!(matches!(reg.reserve(), Err(RdmaError::PoolExhausted)));

        // Retired slot must not be reusable until reclaimed after confirmed QP teardown.
        reg.retire_to_tombstone_if_matches(idx2, gen2);
        assert!(!reg.is_slot_active_or_reserved(idx2, gen2));
        assert!(matches!(reg.reserve(), Err(RdmaError::PoolExhausted)));
        assert!(!reg.reclaim_retired_if_matches(idx2, gen));
        assert!(reg.reclaim_retired_if_matches(idx2, gen2));
        let (idx3, gen3) = reg.reserve().unwrap();
        assert_eq!(idx3, idx2);
        reg.retire_to_tombstone_if_matches(idx3, gen3);
        assert!(reg.remove_if_matches(idx3, gen3).is_none());
        let _ = reg.reserve().unwrap();
        assert!(matches!(reg.reserve(), Err(RdmaError::PoolExhausted)));

        // Config validation rejects insufficient WR depth or out-of-range min_rnr_timer upfront.
        let bad_wr_cfg = VerbsConfig {
            max_send_wr: 1,
            ..VerbsConfig::default()
        };
        assert!(matches!(
            VerbsBackend::new(bad_wr_cfg),
            Err(RdmaError::InvalidToken(_))
        ));
        let bad_rnr_cfg = VerbsConfig {
            min_rnr_timer: 32,
            ..VerbsConfig::default()
        };
        assert!(matches!(
            VerbsBackend::new(bad_rnr_cfg),
            Err(RdmaError::InvalidToken(_))
        ));
    }

    #[tokio::test]
    async fn verbs_probe_and_optional_hardware_contract_suite() {
        let cfg = VerbsConfig::default();
        let report = VerbsBackend::probe_environment(&cfg).unwrap();
        assert_eq!(report.kind, BackendKind::Verbs);

        if std::env::var("CURVINE_RDMA_TEST").ok().as_deref() != Some("1") {
            return;
        }
        let client =
            VerbsBackend::new(cfg.clone()).expect("CURVINE_RDMA_TEST=1 requires verbs HCA");
        let server = VerbsBackend::new(cfg).expect("CURVINE_RDMA_TEST=1 requires verbs HCA");
        assert_eq!(client.rails(), report.rails.as_slice());

        curvine_rdma::contract::run_backend_contract_suite(&client, &server)
            .await
            .expect("VerbsBackend must satisfy full curvine-rdma contract suite");

        // Reject tampered handshake blob & foreign-subnet peer GID cleanly before QP activation.
        let rail_idx = client.rails()[0].rail_index;
        let pending = client
            .prepare_endpoint(rail_idx, EndpointSide::Initiator)
            .unwrap();
        let mut tampered = pending.local_handshake().to_vec();
        tampered[15] ^= 0xff;
        assert!(matches!(
            pending.activate(&tampered).await,
            Err(RdmaError::HandshakeRejected(_))
        ));

        if client.rails()[0].local_ip.is_some() {
            let pending_subnet = client
                .prepare_endpoint(rail_idx, EndpointSide::Initiator)
                .unwrap();
            let foreign_gid =
                crate::gid::ipv4_to_mapped_gid(std::net::Ipv4Addr::new(198, 51, 100, 99));
            let foreign_blob = VerbsHandshakeBlob::new(
                curvine_rdma::IBV_MTU_4096,
                0,
                100,
                200,
                foreign_gid,
                DEFAULT_MIN_RNR_TIMER,
                0,
            )
            .unwrap()
            .encode()
            .unwrap();
            assert!(matches!(
                pending_subnet.activate(&foreign_blob).await,
                Err(RdmaError::HandshakeRejected(_))
            ));
        }

        // Exercise 2MiB-aligned MrPool slabs backed by real Verbs MRs end-to-end, plus dropping
        // the endpoint while an in-flight write CompletionFuture is awaited!
        let pool_cfg = curvine_rdma::MrPoolConfig::new(2 * 1024 * 1024, 64 * 1024);
        let client_pool = curvine_rdma::MrPool::new(&client, pool_cfg.clone()).unwrap();
        let server_pool = curvine_rdma::MrPool::new(&server, pool_cfg).unwrap();
        let (ep_c, ep_s) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            curvine_rdma::contract::connect_pair(&client, &server, rail_idx),
        )
        .await
        .expect("connect_pair(mrpool-e2e) timed out")
        .unwrap();
        ep_c.post_recv_imm(4).unwrap();

        let mut src_lease = server_pool.try_acquire().unwrap();
        let payload = vec![0x5A_u8; 64 * 1024];
        src_lease.as_mut_slice().copy_from_slice(&payload);
        let (_src_bytes, src_remote_handle) =
            src_lease.into_bytes_with_handle(payload.len()).unwrap();
        let dst_lease = client_pool.try_acquire().unwrap();
        let dst_remote = dst_lease
            .expose_for_remote_write(Arc::clone(&ep_c), payload.len(), 0xfeed_beef, 1)
            .unwrap();
        unsafe {
            let dst_token = dst_remote.token();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                src_remote_handle.post_write(
                    Arc::clone(&ep_s),
                    dst_token.addr,
                    dst_token.rkey_for_rail(rail_idx).unwrap(),
                    payload.len() as u32,
                    Some(1),
                ),
            )
            .await
            .expect("MrPool e2e post_write timed out")
            .unwrap();
        }
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), ep_c.recv_imm())
            .await
            .expect("MrPool e2e recv_imm timed out")
            .unwrap();
        assert_eq!(ev.seq_id, 1);
        let dst_lease_back = unsafe { dst_remote.assume_remote_write_finished() };
        let read_back = dst_lease_back.into_bytes(payload.len()).unwrap();
        assert_eq!(read_back.as_ref(), payload.as_slice());

        // Dropping endpoint handle immediately after submitting an RDMA_WRITE CompletionFuture
        // must keep the QP flushable until the CompletionFuture settles cleanly instead of hanging.
        // Verify dropping endpoint with an unpolled INFLIGHT post_write flushes and settles safely
        // with fail-closed memory leak protection until hardware QP destruction is confirmed.
        struct LeakOnUnwind<T>(Option<T>);
        impl<T> LeakOnUnwind<T> {
            fn new(v: T) -> Self {
                Self(Some(v))
            }
            fn release(mut self) {
                drop(self.0.take());
            }
        }
        impl<T> Drop for LeakOnUnwind<T> {
            fn drop(&mut self) {
                if let Some(v) = self.0.take() {
                    std::mem::forget(v);
                }
            }
        }

        let (ep_drop_c, ep_drop_s) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            curvine_rdma::contract::connect_pair(&client, &server, rail_idx),
        )
        .await
        .expect("connect_pair(ep_drop) timed out")
        .unwrap();
        let drop_src_lease = LeakOnUnwind::new(server_pool.try_acquire().unwrap());
        let drop_src_mr = LeakOnUnwind::new(unsafe {
            server
                .register_mr(
                    rail_idx,
                    drop_src_lease.0.as_ref().unwrap().slice_addr() as *mut u8,
                    4096,
                    MemKind::HostPinned,
                )
                .unwrap()
        });
        let drop_dst_remote = LeakOnUnwind::new(
            client_pool
                .try_acquire()
                .unwrap()
                .expose_for_remote_write(Arc::clone(&ep_drop_c), 4096, 0xcafe_0001, 1)
                .unwrap(),
        );
        let drop_tok = unsafe { drop_dst_remote.0.as_ref().unwrap().token().clone() };
        let drop_fut = unsafe {
            ep_drop_s.post_write(RdmaWriteReq {
                local_addr: drop_src_mr.0.as_ref().unwrap().addr(),
                local_lkey: drop_src_mr.0.as_ref().unwrap().lkey(),
                remote_addr: drop_tok.addr,
                remote_rkey: drop_tok.rkey_for_rail(rail_idx).unwrap(),
                len: 4096,
                imm_data: None,
            })
        };
        let ep_drop_idx = ep_drop_s.endpoint_idx();
        let ep_drop_gen = ep_drop_s.generation_tag();
        let ep_drop_qp_destroyed = server.rails_inner[0]
            .registry
            .lock()
            .ep_qp_destroyed_flag(ep_drop_idx, ep_drop_gen)
            .expect("active endpoint slot must exist before handle drop");
        drop(ep_drop_s);
        let settle_res = tokio::time::timeout(std::time::Duration::from_secs(2), drop_fut)
            .await
            .expect("in-flight CompletionFuture must settle after endpoint handle drop");
        assert!(
            matches!(settle_res, Ok(()) | Err(RdmaError::QpFatal(_))),
            "in-flight write must settle via completion or QP teardown, not pre-submit failure: {settle_res:?}"
        );
        ep_drop_c.trigger_drain_and_close();
        tokio::time::timeout(std::time::Duration::from_secs(2), ep_drop_c.wait_drained())
            .await
            .expect("ep_drop_c.wait_drained timed out");
        // Wait for `ep_drop_s`'s confirmed hardware QP destruction AND registry slot retirement
        // before releasing `drop_src_mr`, `drop_src_lease`, and `drop_dst_remote`.
        let qp_td_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !ep_drop_qp_destroyed.load(Ordering::Acquire)
            || server.rails_inner[0]
                .registry
                .lock()
                .is_slot_active_or_reserved(ep_drop_idx, ep_drop_gen)
        {
            assert!(
                std::time::Instant::now() < qp_td_deadline,
                "dropped sender endpoint must confirm hardware QP destruction"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        drop_dst_remote.release();
        drop_src_mr
            .0
            .as_ref()
            .unwrap()
            .try_deregister()
            .expect("direct MR must deregister cleanly before releasing slab lease");
        drop_src_mr.release();
        drop_src_lease.release();

        drop(read_back);
        drop(_src_bytes);
        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        tokio::time::timeout(std::time::Duration::from_secs(5), ep_c.wait_drained())
            .await
            .expect("ep_c.wait_drained timed out");
        tokio::time::timeout(std::time::Duration::from_secs(5), ep_s.wait_drained())
            .await
            .expect("ep_s.wait_drained timed out");
        drop(ep_c);
        drop(ep_s);
        drop(ep_drop_c);
        drop(client_pool);
        drop(server_pool);

        // Verify dropping backends, endpoints, and MRs releases all `VerbsRailInner` resources
        // cleanly with zero cycle against CQ reactor or teardown threads.
        let client_rail_weak = Arc::downgrade(&client.rails_inner[0]);
        let server_rail_weak = Arc::downgrade(&server.rails_inner[0]);
        drop(client);
        drop(server);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while client_rail_weak.upgrade().is_some() || server_rail_weak.upgrade().is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "VerbsRailInner leaked after dropping backend, endpoints, and MrPools"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
}
