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

use std::os::raw::{c_char, c_int};

pub(crate) const CVFI_ERR_OK: c_int = 0;
pub(crate) const CVFI_ERR_UNSUPPORTED: c_int = 1;
pub(crate) const CVFI_ERR_INVALID_CONFIG: c_int = 2;
pub(crate) const CVFI_ERR_MEMORY: c_int = 3;
pub(crate) const CVFI_ERR_PERMISSION_DENIED: c_int = 4;
pub(crate) const CVFI_ERR_NOT_CONNECTED: c_int = 5;
pub(crate) const CVFI_ERR_QUEUE_FULL: c_int = 6;
pub(crate) const CVFI_ERR_TIMEOUT: c_int = 7;
pub(crate) const CVFI_ERR_IO: c_int = 8;

pub(crate) const CVFI_EVENT_NONE: c_int = 0;
pub(crate) const CVFI_EVENT_CONNREQ_ACCEPTED: c_int = 1;
pub(crate) const CVFI_EVENT_CONNECTED: c_int = 2;
pub(crate) const CVFI_EVENT_SHUTDOWN: c_int = 3;
pub(crate) const CVFI_EVENT_ERROR: c_int = 4;

#[repr(C)]
pub(crate) struct CvfiDomain {
    _private: [u8; 0],
}

#[repr(C)]
pub(crate) struct CvfiEp {
    _private: [u8; 0],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct CvfiContext {
    pub(crate) internal: [usize; 8],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct CvfiEqEvent {
    pub type_: c_int,
    pub err: c_int,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct CvfiCqEntry {
    pub ctx: usize,
    pub len: usize,
    pub is_error: c_int,
    pub err: c_int,
}

extern "C" {
    pub(crate) fn cvfi_domain_open(
        node: *const c_char,
        out: *mut *mut CvfiDomain,
        errbuf: *mut c_char,
        errlen: usize,
    ) -> c_int;
    pub(crate) fn cvfi_domain_close(dom: *mut CvfiDomain) -> c_int;
    pub(crate) fn cvfi_domain_mr_mode(dom: *const CvfiDomain) -> u32;
    pub(crate) fn cvfi_domain_uses_virt_addr(dom: *const CvfiDomain) -> c_int;
    pub(crate) fn cvfi_domain_max_inject(dom: *const CvfiDomain) -> usize;
    pub(crate) fn cvfi_domain_uses_prov_key(dom: *const CvfiDomain) -> c_int;
    pub(crate) fn cvfi_domain_mr_key_size(dom: *const CvfiDomain) -> usize;

    pub(crate) fn cvfi_mr_register(
        dom: *mut CvfiDomain,
        buf: *mut std::os::raw::c_void,
        len: usize,
        local_write: c_int,
        remote_write: c_int,
        remote_read: c_int,
        requested_key: u64,
        mr_out: *mut *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_mr_close(mr: *mut std::os::raw::c_void) -> c_int;
    pub(crate) fn cvfi_mr_key(mr: *mut std::os::raw::c_void) -> u64;
    pub(crate) fn cvfi_mr_desc(mr: *mut std::os::raw::c_void) -> *mut std::os::raw::c_void;

    pub(crate) fn cvfi_ep_create(
        dom: *mut CvfiDomain,
        tx_depth: usize,
        rx_depth: usize,
        out: *mut *mut CvfiEp,
        addr: *mut u8,
        addr_cap: usize,
        addr_len: *mut usize,
    ) -> c_int;
    pub(crate) fn cvfi_ep_local_addr(ep: *mut CvfiEp, addr: *mut u8, len: *mut usize) -> c_int;
    pub(crate) fn cvfi_ep_getpeer(ep: *mut CvfiEp, addr: *mut u8, len: *mut usize) -> c_int;
    pub(crate) fn cvfi_ep_connect(ep: *mut CvfiEp, remote: *const u8, remote_len: usize) -> c_int;
    pub(crate) fn cvfi_ep_relisten(ep: *mut CvfiEp, keep_port: c_int) -> c_int;
    pub(crate) fn cvfi_ep_poll_eq(ep: *mut CvfiEp, out: *mut CvfiEqEvent) -> c_int;
    pub(crate) fn cvfi_ep_poll_cq(
        ep: *mut CvfiEp,
        out: *mut CvfiCqEntry,
        max_entries: usize,
    ) -> c_int;

    pub(crate) fn cvfi_ep_post_send(
        ep: *mut CvfiEp,
        buf: *const std::os::raw::c_void,
        len: usize,
        desc: *mut std::os::raw::c_void,
        ctx: *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_ep_post_recv(
        ep: *mut CvfiEp,
        buf: *mut std::os::raw::c_void,
        len: usize,
        desc: *mut std::os::raw::c_void,
        ctx: *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_ep_post_write(
        ep: *mut CvfiEp,
        buf: *const std::os::raw::c_void,
        len: usize,
        desc: *mut std::os::raw::c_void,
        remote_addr: u64,
        remote_key: u64,
        ctx: *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_ep_post_read(
        ep: *mut CvfiEp,
        buf: *mut std::os::raw::c_void,
        len: usize,
        desc: *mut std::os::raw::c_void,
        remote_addr: u64,
        remote_key: u64,
        ctx: *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_ep_post_inject_write(
        ep: *mut CvfiEp,
        buf: *const u8,
        len: usize,
        remote_addr: u64,
        remote_key: u64,
        ctx: *mut std::os::raw::c_void,
    ) -> c_int;
    pub(crate) fn cvfi_ep_close(ep: *mut CvfiEp) -> c_int;

    pub(crate) fn cvfi_error_kind(fi_err: c_int) -> c_int;
    pub(crate) fn cvfi_error_message(fi_err: c_int, buf: *mut c_char, len: usize);
}
