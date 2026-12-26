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

//! ABI-exact `#[repr(C)]` `libibverbs.so.1` bindings loaded dynamically via `dlopen`/`dlsym`.
//!
//! Inline helpers from `<infiniband/verbs.h>` (`ibv_post_send`, `ibv_post_recv`, `ibv_poll_cq`,
//! `ibv_req_notify_cq`) are invoked directly through `ibv_context.ops` function pointers rather
//! than `dlsym`.

#![allow(non_camel_case_types, dead_code)]

use curvine_rdma::{RdmaError, RdmaResult};
use libc::{c_char, c_int, c_uint, c_void};
use std::ffi::{CStr, CString};
use std::mem::size_of;
use std::ptr::NonNull;

pub const IBV_QPT_RC: c_int = 2;

pub const IBV_QPS_RESET: c_int = 0;
pub const IBV_QPS_INIT: c_int = 1;
pub const IBV_QPS_RTR: c_int = 2;
pub const IBV_QPS_RTS: c_int = 3;
pub const IBV_QPS_ERR: c_int = 6;

pub const IBV_QP_STATE: c_int = 1 << 0;
pub const IBV_QP_CUR_STATE: c_int = 1 << 1;
pub const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
pub const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
pub const IBV_QP_PORT: c_int = 1 << 5;
pub const IBV_QP_AV: c_int = 1 << 7;
pub const IBV_QP_PATH_MTU: c_int = 1 << 8;
pub const IBV_QP_TIMEOUT: c_int = 1 << 9;
pub const IBV_QP_RETRY_CNT: c_int = 1 << 10;
pub const IBV_QP_RNR_RETRY: c_int = 1 << 11;
pub const IBV_QP_RQ_PSN: c_int = 1 << 12;
pub const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
pub const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
pub const IBV_QP_SQ_PSN: c_int = 1 << 16;
pub const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
pub const IBV_QP_DEST_QPN: c_int = 1 << 20;

pub const IBV_ACCESS_LOCAL_WRITE: c_int = 1 << 0;
pub const IBV_ACCESS_REMOTE_WRITE: c_int = 1 << 1;
pub const IBV_ACCESS_REMOTE_READ: c_int = 1 << 2;
pub const IBV_ACCESS_RELAXED_ORDERING: c_int = 1 << 20;

pub const IBV_WR_RDMA_WRITE: u32 = 0;
pub const IBV_WR_SEND_WITH_IMM: u32 = 3;
pub const IBV_WR_RDMA_READ: u32 = 4;

pub const IBV_SEND_SIGNALED: u32 = 1 << 1;

pub const IBV_WC_SUCCESS: u32 = 0;
pub const IBV_WC_LOC_LEN_ERR: u32 = 1;
pub const IBV_WC_LOC_PROT_ERR: u32 = 4;
pub const IBV_WC_WR_FLUSH_ERR: u32 = 5;
pub const IBV_WC_REM_ACCESS_ERR: u32 = 10;
pub const IBV_WC_REM_OP_ERR: u32 = 11;
pub const IBV_WC_RETRY_EXC_ERR: u32 = 12;
pub const IBV_WC_RNR_RETRY_EXC_ERR: u32 = 13;
pub const IBV_WC_FATAL_ERR: u32 = 19;

pub const IBV_WC_RECV: u32 = 128;
pub const IBV_WC_WITH_IMM: u32 = 1 << 1;

pub const IBV_EVENT_CQ_ERR: u32 = 0;
pub const IBV_EVENT_QP_FATAL: u32 = 1;
pub const IBV_EVENT_QP_REQ_ERR: u32 = 2;
pub const IBV_EVENT_QP_ACCESS_ERR: u32 = 3;
pub const IBV_EVENT_DEVICE_FATAL: u32 = 8;
pub const IBV_EVENT_PORT_ERR: u32 = 10;
pub const IBV_EVENT_LID_CHANGE: u32 = 11;
pub const IBV_EVENT_QP_LAST_WQE_REACHED: u32 = 16;
pub const IBV_EVENT_GID_CHANGE: u32 = 18;

pub const IBV_PORT_ACTIVE: u32 = 4;
pub const IBV_LINK_LAYER_INFINIBAND: u8 = 1;
pub const IBV_LINK_LAYER_ETHERNET: u8 = 2;
pub const IBV_QPF_GRH_REQUIRED: u8 = 1 << 0;

#[repr(C)]
pub struct ibv_device {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct ibv_pd {
    _opaque: [u8; 0],
}

/// 32-pointer `struct ibv_context_ops` matching `rdma-core` v39 ABI on 64-bit Linux (256B).
#[repr(C)]
pub struct ibv_context_ops {
    pub _reserved_0_10: [*mut c_void; 11],
    pub poll_cq:
        Option<unsafe extern "C" fn(cq: *mut ibv_cq, num_entries: c_int, wc: *mut ibv_wc) -> c_int>,
    pub req_notify_cq:
        Option<unsafe extern "C" fn(cq: *mut ibv_cq, solicited_only: c_int) -> c_int>,
    pub _reserved_13_24: [*mut c_void; 12],
    pub post_send: Option<
        unsafe extern "C" fn(
            qp: *mut ibv_qp,
            wr: *mut ibv_send_wr,
            bad_wr: *mut *mut ibv_send_wr,
        ) -> c_int,
    >,
    pub post_recv: Option<
        unsafe extern "C" fn(
            qp: *mut ibv_qp,
            wr: *mut ibv_recv_wr,
            bad_wr: *mut *mut ibv_recv_wr,
        ) -> c_int,
    >,
    pub _reserved_27_31: [*mut c_void; 5],
}

#[repr(C)]
pub struct ibv_context {
    pub device: *mut ibv_device,
    pub ops: ibv_context_ops,
    pub cmd_fd: c_int,
    pub async_fd: c_int,
    pub num_comp_vectors: c_int,
    pub _tail: [u8; 52],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_device_attr {
    pub _head: [u8; 80],
    pub max_mr_size: u64,
    pub page_size_cap: u64,
    pub vendor_id: u32,
    pub vendor_part_id: u32,
    pub hw_ver: u32,
    pub max_qp: c_int,
    pub max_qp_wr: c_int,
    pub device_cap_flags: c_int,
    pub max_sge: c_int,
    pub max_sge_rd: c_int,
    pub max_cq: c_int,
    pub max_cqe: c_int,
    pub max_mr: c_int,
    pub max_pd: c_int,
    pub max_qp_rd_atom: c_int,
    pub _mid_rd_atom: [u8; 8],
    pub max_qp_init_rd_atom: c_int,
    pub _mid: [u8; 67],
    pub phys_port_cnt: u8,
    pub _tail_pad: [u8; 4],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_port_attr {
    pub state: u32,
    pub max_mtu: u32,
    pub active_mtu: u32,
    pub gid_tbl_len: c_int,
    pub port_cap_flags: u32,
    pub _mid: [u8; 14],
    pub lid: u16,
    pub _mid2: [u8; 7],
    pub active_width: u8,
    pub active_speed: u8,
    pub phys_state: u8,
    pub link_layer: u8,
    pub flags: u8,
    pub _tail_pad: [u8; 4],
}

#[repr(C)]
pub struct ibv_mr {
    pub context: *mut ibv_context,
    pub pd: *mut ibv_pd,
    pub addr: *mut c_void,
    pub length: usize,
    pub handle: u32,
    pub lkey: u32,
    pub rkey: u32,
    pub _tail_pad: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub union ibv_async_event_element {
    pub cq: *mut ibv_cq,
    pub qp: *mut ibv_qp,
    pub srq: *mut c_void,
    pub wq: *mut c_void,
    pub port_num: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_async_event {
    pub element: ibv_async_event_element,
    pub event_type: u32,
    pub _tail_pad: u32,
}

#[repr(C)]
pub struct ibv_comp_channel {
    pub context: *mut ibv_context,
    pub fd: c_int,
    pub refcnt: c_int,
}

#[repr(C)]
pub struct ibv_cq {
    pub context: *mut ibv_context,
    pub channel: *mut ibv_comp_channel,
    pub cq_context: *mut c_void,
    pub handle: u32,
    pub cqe: c_int,
    pub _tail: [u8; 96],
}

#[repr(C)]
pub struct ibv_qp {
    pub context: *mut ibv_context,
    pub qp_context: *mut c_void,
    pub pd: *mut ibv_pd,
    pub send_cq: *mut ibv_cq,
    pub recv_cq: *mut ibv_cq,
    pub srq: *mut c_void,
    pub handle: u32,
    pub qp_num: u32,
    pub state: u32,
    pub qp_type: u32,
    pub _tail: [u8; 96],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_qp_cap {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_qp_init_attr {
    pub qp_context: *mut c_void,
    pub send_cq: *mut ibv_cq,
    pub recv_cq: *mut ibv_cq,
    pub srq: *mut c_void,
    pub cap: ibv_qp_cap,
    pub qp_type: c_int,
    pub sq_sig_all: c_int,
    pub _tail_pad: u32,
}

#[repr(C, align(8))]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct ibv_gid {
    pub raw: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_global_route {
    pub dgid: ibv_gid,
    pub flow_label: u32,
    pub sgid_index: u8,
    pub hop_limit: u8,
    pub traffic_class: u8,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_ah_attr {
    pub grh: ibv_global_route,
    pub dlid: u16,
    pub sl: u8,
    pub src_path_bits: u8,
    pub static_rate: u8,
    pub is_global: u8,
    pub port_num: u8,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_qp_attr {
    pub qp_state: u32,
    pub cur_qp_state: u32,
    pub path_mtu: u32,
    pub path_mig_state: u32,
    pub qkey: u32,
    pub rq_psn: u32,
    pub sq_psn: u32,
    pub dest_qp_num: u32,
    pub qp_access_flags: c_int,
    pub cap: ibv_qp_cap,
    pub ah_attr: ibv_ah_attr,
    pub alt_ah_attr: ibv_ah_attr,
    pub pkey_index: u16,
    pub alt_pkey_index: u16,
    pub en_sqd_async_notify: u8,
    pub sq_draining: u8,
    pub max_rd_atomic: u8,
    pub max_dest_rd_atomic: u8,
    pub min_rnr_timer: u8,
    pub port_num: u8,
    pub timeout: u8,
    pub retry_cnt: u8,
    pub rnr_retry: u8,
    pub alt_port_num: u8,
    pub alt_timeout: u8,
    pub _pad135: u8,
    pub rate_limit: u32,
    pub _pad140: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_sge {
    pub addr: u64,
    pub length: u32,
    pub lkey: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_send_wr {
    pub wr_id: u64,
    pub next: *mut ibv_send_wr,
    pub sg_list: *mut ibv_sge,
    pub num_sge: c_int,
    pub opcode: u32,
    pub send_flags: u32,
    pub imm_data: u32,
    pub remote_addr: u64,
    pub rkey: u32,
    pub _tail: [u8; 76],
}

impl Default for ibv_send_wr {
    fn default() -> Self {
        // SAFETY: all-zero C struct representation is valid.
        unsafe { std::mem::zeroed() }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_recv_wr {
    pub wr_id: u64,
    pub next: *mut ibv_recv_wr,
    pub sg_list: *mut ibv_sge,
    pub num_sge: c_int,
    pub _pad: u32,
}

impl Default for ibv_recv_wr {
    fn default() -> Self {
        Self {
            wr_id: 0,
            next: std::ptr::null_mut(),
            sg_list: std::ptr::null_mut(),
            num_sge: 0,
            _pad: 0,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ibv_wc {
    pub wr_id: u64,
    pub status: u32,
    pub opcode: u32,
    pub vendor_err: u32,
    pub byte_len: u32,
    pub imm_data: u32,
    pub qp_num: u32,
    pub src_qp: u32,
    pub wc_flags: u32,
    pub pkey_index: u16,
    pub slid: u16,
    pub sl: u8,
    pub dlid_path_bits: u8,
    pub _pad: [u8; 2],
}

const _: () = {
    assert!(size_of::<ibv_context_ops>() == 256);
    assert!(size_of::<ibv_context>() == 328);
    assert!(size_of::<ibv_device_attr>() == 232);
    assert!(size_of::<ibv_port_attr>() == 52);
    assert!(size_of::<ibv_mr>() == 48);
    assert!(size_of::<ibv_comp_channel>() == 16);
    assert!(size_of::<ibv_cq>() == 128);
    assert!(size_of::<ibv_qp>() == 160);
    assert!(size_of::<ibv_qp_cap>() == 20);
    assert!(size_of::<ibv_qp_init_attr>() == 64);
    assert!(size_of::<ibv_global_route>() == 24);
    assert!(size_of::<ibv_ah_attr>() == 32);
    assert!(size_of::<ibv_qp_attr>() == 144);
    assert!(size_of::<ibv_sge>() == 16);
    assert!(size_of::<ibv_send_wr>() == 128);
    assert!(size_of::<ibv_recv_wr>() == 32);
    assert!(size_of::<ibv_wc>() == 48);
};

pub type FnIbvGetDeviceList = unsafe extern "C" fn(num_devices: *mut c_int) -> *mut *mut ibv_device;
pub type FnIbvFreeDeviceList = unsafe extern "C" fn(list: *mut *mut ibv_device);
pub type FnIbvGetDeviceName = unsafe extern "C" fn(device: *mut ibv_device) -> *const c_char;
pub type FnIbvOpenDevice = unsafe extern "C" fn(device: *mut ibv_device) -> *mut ibv_context;
pub type FnIbvCloseDevice = unsafe extern "C" fn(context: *mut ibv_context) -> c_int;
pub type FnIbvAllocPd = unsafe extern "C" fn(context: *mut ibv_context) -> *mut ibv_pd;
pub type FnIbvDeallocPd = unsafe extern "C" fn(pd: *mut ibv_pd) -> c_int;
pub type FnIbvRegMr = unsafe extern "C" fn(
    pd: *mut ibv_pd,
    addr: *mut c_void,
    length: usize,
    access: c_int,
) -> *mut ibv_mr;
pub type FnIbvRegMrIova2 = unsafe extern "C" fn(
    pd: *mut ibv_pd,
    addr: *mut c_void,
    length: usize,
    iova: u64,
    access: c_uint,
) -> *mut ibv_mr;
pub type FnIbvDeregMr = unsafe extern "C" fn(mr: *mut ibv_mr) -> c_int;
pub type FnIbvCreateCompChannel =
    unsafe extern "C" fn(context: *mut ibv_context) -> *mut ibv_comp_channel;
pub type FnIbvDestroyCompChannel = unsafe extern "C" fn(channel: *mut ibv_comp_channel) -> c_int;
pub type FnIbvCreateCq = unsafe extern "C" fn(
    context: *mut ibv_context,
    cqe: c_int,
    cq_context: *mut c_void,
    channel: *mut ibv_comp_channel,
    comp_vector: c_int,
) -> *mut ibv_cq;
pub type FnIbvDestroyCq = unsafe extern "C" fn(cq: *mut ibv_cq) -> c_int;
pub type FnIbvGetCqEvent = unsafe extern "C" fn(
    channel: *mut ibv_comp_channel,
    cq: *mut *mut ibv_cq,
    cq_context: *mut *mut c_void,
) -> c_int;
pub type FnIbvAckCqEvents = unsafe extern "C" fn(cq: *mut ibv_cq, nevents: c_uint);
pub type FnIbvCreateQp =
    unsafe extern "C" fn(pd: *mut ibv_pd, qp_init_attr: *mut ibv_qp_init_attr) -> *mut ibv_qp;
pub type FnIbvModifyQp =
    unsafe extern "C" fn(qp: *mut ibv_qp, attr: *mut ibv_qp_attr, attr_mask: c_int) -> c_int;
pub type FnIbvDestroyQp = unsafe extern "C" fn(qp: *mut ibv_qp) -> c_int;
pub type FnIbvQueryDevice =
    unsafe extern "C" fn(context: *mut ibv_context, device_attr: *mut ibv_device_attr) -> c_int;
pub type FnIbvQueryPort = unsafe extern "C" fn(
    context: *mut ibv_context,
    port_num: u8,
    port_attr: *mut ibv_port_attr,
) -> c_int;
pub type FnIbvQueryGid = unsafe extern "C" fn(
    context: *mut ibv_context,
    port_num: u8,
    index: c_int,
    gid: *mut ibv_gid,
) -> c_int;
pub type FnIbvGetAsyncEvent =
    unsafe extern "C" fn(context: *mut ibv_context, event: *mut ibv_async_event) -> c_int;
pub type FnIbvAckAsyncEvent = unsafe extern "C" fn(event: *mut ibv_async_event);
pub type FnIbvWcStatusStr = unsafe extern "C" fn(status: u32) -> *const c_char;

/// Dynamically loaded `libibverbs.so.1` symbol table.
pub struct VerbsLibrary {
    handle: NonNull<c_void>,
    pub get_device_list: FnIbvGetDeviceList,
    pub free_device_list: FnIbvFreeDeviceList,
    pub get_device_name: FnIbvGetDeviceName,
    pub open_device: FnIbvOpenDevice,
    pub close_device: FnIbvCloseDevice,
    pub alloc_pd: FnIbvAllocPd,
    pub dealloc_pd: FnIbvDeallocPd,
    pub reg_mr: FnIbvRegMr,
    pub reg_mr_iova2: Option<FnIbvRegMrIova2>,
    pub dereg_mr: FnIbvDeregMr,
    pub create_comp_channel: FnIbvCreateCompChannel,
    pub destroy_comp_channel: FnIbvDestroyCompChannel,
    pub create_cq: FnIbvCreateCq,
    pub destroy_cq: FnIbvDestroyCq,
    pub get_cq_event: FnIbvGetCqEvent,
    pub ack_cq_events: FnIbvAckCqEvents,
    pub create_qp: FnIbvCreateQp,
    pub modify_qp: FnIbvModifyQp,
    pub destroy_qp: FnIbvDestroyQp,
    pub query_device: FnIbvQueryDevice,
    pub query_port: FnIbvQueryPort,
    pub query_gid: FnIbvQueryGid,
    pub get_async_event: FnIbvGetAsyncEvent,
    pub ack_async_event: FnIbvAckAsyncEvent,
    pub wc_status_str: Option<FnIbvWcStatusStr>,
}

// SAFETY: `VerbsLibrary` stores an immutable `dlopen` handle and process-wide C function pointers
// guarded cleanly across threads (`libibverbs` itself is thread-safe for distinct resources/ops).
unsafe impl Send for VerbsLibrary {}
unsafe impl Sync for VerbsLibrary {}

impl Drop for VerbsLibrary {
    fn drop(&mut self) {
        // SAFETY: `self.handle` came from `libc::dlopen` and outlives all rails/QPs/MRs via `Arc`.
        unsafe {
            let _ = libc::dlclose(self.handle.as_ptr());
        }
    }
}

unsafe fn load_sym<T>(handle: *mut c_void, name: &str) -> RdmaResult<T> {
    let c_name = CString::new(name)
        .map_err(|_| RdmaError::NoDevice(format!("invalid symbol name {name}")))?;
    let ptr = unsafe { libc::dlsym(handle, c_name.as_ptr()) };
    if ptr.is_null() {
        return Err(RdmaError::NoDevice(format!(
            "missing symbol `{name}` in libibverbs"
        )));
    }
    if size_of::<T>() != size_of::<*mut c_void>() {
        return Err(RdmaError::NoDevice(format!(
            "symbol pointer size mismatch for `{name}`"
        )));
    }
    // SAFETY: `ptr` is a non-null C function pointer loaded via `dlsym` matching `T`'s ABI.
    Ok(unsafe { std::mem::transmute_copy::<*mut c_void, T>(&ptr) })
}

unsafe fn load_opt_sym<T>(handle: *mut c_void, name: &str) -> Option<T> {
    let c_name = CString::new(name).ok()?;
    let ptr = unsafe { libc::dlsym(handle, c_name.as_ptr()) };
    if ptr.is_null() || size_of::<T>() != size_of::<*mut c_void>() {
        None
    } else {
        // SAFETY: non-null symbol pointer of matching function-pointer size.
        Some(unsafe { std::mem::transmute_copy::<*mut c_void, T>(&ptr) })
    }
}

impl VerbsLibrary {
    /// Opens `libibverbs.so.1` (falling back to `libibverbs.so`) and resolves core symbols.
    pub fn load() -> RdmaResult<Self> {
        let candidates = ["libibverbs.so.1", "libibverbs.so"];
        let mut last_err = String::new();
        let mut loaded = None;
        for soname in candidates {
            let c_name = CString::new(soname).expect("valid soname");
            // SAFETY: loading a standard shared library by static name.
            let h = unsafe { libc::dlopen(c_name.as_ptr(), libc::RTLD_LAZY | libc::RTLD_LOCAL) };
            if let Some(nn) = NonNull::new(h) {
                loaded = Some(nn);
                break;
            }
            // SAFETY: `dlerror` returns a thread-local C string describing why `dlopen` failed.
            let err_ptr = unsafe { libc::dlerror() };
            if !err_ptr.is_null() {
                last_err = unsafe { CStr::from_ptr(err_ptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        let handle = loaded.ok_or_else(|| {
            RdmaError::NoDevice(format!(
                "failed to dlopen libibverbs.so.1 / libibverbs.so: {last_err}"
            ))
        })?;
        // Ensure `dlclose` runs cleanly on error before returning.
        struct CleanupOnErr(Option<NonNull<c_void>>);
        impl Drop for CleanupOnErr {
            fn drop(&mut self) {
                if let Some(h) = self.0.take() {
                    // SAFETY: owned `dlopen` handle when symbol lookup failed.
                    unsafe {
                        let _ = libc::dlclose(h.as_ptr());
                    }
                }
            }
        }
        let mut cleanup = CleanupOnErr(Some(handle));
        let h = handle.as_ptr();
        // SAFETY: `h` is a live `dlopen` handle to `libibverbs`.
        let lib = unsafe {
            Self {
                handle,
                get_device_list: load_sym(h, "ibv_get_device_list")?,
                free_device_list: load_sym(h, "ibv_free_device_list")?,
                get_device_name: load_sym(h, "ibv_get_device_name")?,
                open_device: load_sym(h, "ibv_open_device")?,
                close_device: load_sym(h, "ibv_close_device")?,
                alloc_pd: load_sym(h, "ibv_alloc_pd")?,
                dealloc_pd: load_sym(h, "ibv_dealloc_pd")?,
                reg_mr: load_sym(h, "ibv_reg_mr")?,
                reg_mr_iova2: load_opt_sym(h, "ibv_reg_mr_iova2"),
                dereg_mr: load_sym(h, "ibv_dereg_mr")?,
                create_comp_channel: load_sym(h, "ibv_create_comp_channel")?,
                destroy_comp_channel: load_sym(h, "ibv_destroy_comp_channel")?,
                create_cq: load_sym(h, "ibv_create_cq")?,
                destroy_cq: load_sym(h, "ibv_destroy_cq")?,
                get_cq_event: load_sym(h, "ibv_get_cq_event")?,
                ack_cq_events: load_sym(h, "ibv_ack_cq_events")?,
                create_qp: load_sym(h, "ibv_create_qp")?,
                modify_qp: load_sym(h, "ibv_modify_qp")?,
                destroy_qp: load_sym(h, "ibv_destroy_qp")?,
                query_device: load_sym(h, "ibv_query_device")?,
                query_port: load_sym(h, "ibv_query_port")?,
                query_gid: load_sym(h, "ibv_query_gid")?,
                get_async_event: load_sym(h, "ibv_get_async_event")?,
                ack_async_event: load_sym(h, "ibv_ack_async_event")?,
                wc_status_str: load_opt_sym(h, "ibv_wc_status_str"),
            }
        };
        cleanup.0 = None;
        Ok(lib)
    }

    pub unsafe fn poll_cq(&self, cq: *mut ibv_cq, num_entries: c_int, wc: *mut ibv_wc) -> c_int {
        let ctx = unsafe { (*cq).context };
        let Some(f) = (unsafe { (*ctx).ops.poll_cq }) else {
            return -1;
        };
        unsafe { f(cq, num_entries, wc) }
    }

    pub unsafe fn req_notify_cq(&self, cq: *mut ibv_cq, solicited_only: c_int) -> c_int {
        let ctx = unsafe { (*cq).context };
        let Some(f) = (unsafe { (*ctx).ops.req_notify_cq }) else {
            return -1;
        };
        unsafe { f(cq, solicited_only) }
    }

    pub unsafe fn post_send(
        &self,
        qp: *mut ibv_qp,
        wr: *mut ibv_send_wr,
        bad_wr: *mut *mut ibv_send_wr,
    ) -> c_int {
        let ctx = unsafe { (*qp).context };
        let Some(f) = (unsafe { (*ctx).ops.post_send }) else {
            return -1;
        };
        unsafe { f(qp, wr, bad_wr) }
    }

    pub unsafe fn post_recv(
        &self,
        qp: *mut ibv_qp,
        wr: *mut ibv_recv_wr,
        bad_wr: *mut *mut ibv_recv_wr,
    ) -> c_int {
        let ctx = unsafe { (*qp).context };
        let Some(f) = (unsafe { (*ctx).ops.post_recv }) else {
            return -1;
        };
        unsafe { f(qp, wr, bad_wr) }
    }

    pub fn format_wc_status(&self, status: u32) -> String {
        if let Some(f) = self.wc_status_str {
            // SAFETY: `ibv_wc_status_str` returns a static C string describing `status`.
            let ptr = unsafe { f(status) };
            if !ptr.is_null() {
                return unsafe { CStr::from_ptr(ptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        format!("wc_status({status})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::offset_of;

    #[test]
    fn verbs_c_abi_offsets_match_linux_headers() {
        assert_eq!(offset_of!(ibv_context, ops), 8);
        assert_eq!(offset_of!(ibv_context, cmd_fd), 264);
        assert_eq!(offset_of!(ibv_context, async_fd), 268);
        assert_eq!(offset_of!(ibv_context, num_comp_vectors), 272);
        assert_eq!(offset_of!(ibv_context_ops, poll_cq), 88);
        assert_eq!(offset_of!(ibv_context_ops, req_notify_cq), 96);
        assert_eq!(offset_of!(ibv_context_ops, post_send), 200);
        assert_eq!(offset_of!(ibv_context_ops, post_recv), 208);
        assert_eq!(offset_of!(ibv_device_attr, max_mr_size), 80);
        assert_eq!(offset_of!(ibv_device_attr, max_qp), 108);
        assert_eq!(offset_of!(ibv_device_attr, max_qp_rd_atom), 144);
        assert_eq!(offset_of!(ibv_device_attr, max_qp_init_rd_atom), 156);
        assert_eq!(offset_of!(ibv_device_attr, phys_port_cnt), 227);
        assert_eq!(offset_of!(ibv_port_attr, lid), 34);
        assert_eq!(offset_of!(ibv_port_attr, link_layer), 46);
        assert_eq!(offset_of!(ibv_port_attr, flags), 47);
        assert_eq!(offset_of!(ibv_mr, lkey), 36);
        assert_eq!(offset_of!(ibv_mr, rkey), 40);
        assert_eq!(offset_of!(ibv_comp_channel, fd), 8);
        assert_eq!(offset_of!(ibv_cq, channel), 8);
        assert_eq!(offset_of!(ibv_cq, cqe), 28);
        assert_eq!(offset_of!(ibv_qp, qp_num), 52);
        assert_eq!(offset_of!(ibv_qp, state), 56);
        assert_eq!(offset_of!(ibv_qp_init_attr, qp_type), 52);
        assert_eq!(offset_of!(ibv_qp_init_attr, sq_sig_all), 56);
        assert_eq!(offset_of!(ibv_qp_attr, ah_attr), 56);
        assert_eq!(offset_of!(ibv_qp_attr, max_dest_rd_atomic), 127);
        assert_eq!(offset_of!(ibv_qp_attr, min_rnr_timer), 128);
        assert_eq!(offset_of!(ibv_send_wr, remote_addr), 40);
        assert_eq!(offset_of!(ibv_send_wr, rkey), 48);
        assert_eq!(offset_of!(ibv_wc, status), 8);
        assert_eq!(offset_of!(ibv_wc, imm_data), 24);
        assert_eq!(offset_of!(ibv_wc, qp_num), 28);
        assert_eq!(offset_of!(ibv_wc, wc_flags), 36);
        assert_eq!(size_of::<ibv_async_event>(), 16);
        assert_eq!(offset_of!(ibv_async_event, element), 0);
        assert_eq!(offset_of!(ibv_async_event, event_type), 8);
        assert_eq!(std::mem::align_of::<ibv_gid>(), 8);
        assert_eq!(std::mem::align_of::<ibv_global_route>(), 8);
        assert_eq!(std::mem::align_of::<ibv_ah_attr>(), 8);
        assert_eq!(std::mem::align_of::<ibv_qp_attr>(), 8);
        assert_eq!(size_of::<ibv_gid>(), 16);
        assert_eq!(size_of::<ibv_global_route>(), 24);
        assert_eq!(size_of::<ibv_ah_attr>(), 32);
        assert_eq!(size_of::<ibv_qp_attr>(), 144);
    }
}
