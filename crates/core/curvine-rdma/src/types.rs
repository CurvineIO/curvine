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

//! Core transport-independent RDMA types, tokens, work requests, and rail metadata.

use crate::error::{RdmaError, RdmaResult};
use std::net::IpAddr;

/// 4 KiB page alignment required by `RemoteToken` virtual addresses.
pub const REMOTE_TOKEN_ADDR_ALIGN: u64 = 4096;

/// Configured/selected RDMA backend kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BackendKind {
    Verbs,
    Libfabric,
    TcpRma,
}

impl BackendKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Verbs => "verbs",
            Self::Libfabric => "libfabric",
            Self::TcpRma => "tcp-rma",
        }
    }
}

/// Underlying memory backing kind for MR registration.
///
/// `HostShm` intentionally keeps a raw file descriptor abstraction (`memfd` FD)
/// with no POSIX `/dev/shm` path coupling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemKind {
    HostPinned,
    HostShm { shm_fd: i32 },
    DeviceDmabuf { dmabuf_fd: i32 },
}

/// One rail's remote key pair for a registered region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RailRkey {
    pub rail_index: u32,
    pub rkey: u64,
}

/// Token exchanged over ORPC (`DataHeaderProto.rdma_token`) granting one-sided access
/// to a slice of registered memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteToken {
    /// 4096B-aligned virtual address in the target process.
    pub addr: u64,
    /// Authorized byte length.
    pub len: u32,
    /// Random 64-bit salt bound to the open block session.
    pub session_nonce: u64,
    /// Monotonic sequence ID within the block session.
    pub seq_id: u32,
    /// Per-rail remote keys (`u64` supports both 32-bit Verbs and 64-bit EFA).
    pub rail_rkeys: Vec<RailRkey>,
    /// Optional sender hint identifying preferred local rail.
    pub preferred_rail: Option<u32>,
}

impl RemoteToken {
    /// Finds the remote key associated with `rail_index`.
    pub fn rkey_for_rail(&self, rail_index: u32) -> Option<u64> {
        self.rail_rkeys
            .iter()
            .find(|entry| entry.rail_index == rail_index)
            .map(|entry| entry.rkey)
    }

    /// Validates alignment, non-zero length, overflow safety, nonce equality,
    /// and strict containment within `[region_base, region_base + region_len)`.
    pub fn validate_against_region(
        &self,
        expected_nonce: u64,
        region_base: u64,
        region_len: usize,
    ) -> RdmaResult<()> {
        if self.len == 0 {
            return Err(RdmaError::InvalidToken(
                "remote token length must be > 0".to_string(),
            ));
        }
        if self.addr & (REMOTE_TOKEN_ADDR_ALIGN - 1) != 0 {
            return Err(RdmaError::InvalidToken(format!(
                "remote token addr 0x{:x} is not 4096B aligned",
                self.addr
            )));
        }
        if self.session_nonce != expected_nonce {
            return Err(RdmaError::InvalidToken(format!(
                "session_nonce mismatch: expected {}, got {}",
                expected_nonce, self.session_nonce
            )));
        }
        let end = self.addr.checked_add(u64::from(self.len)).ok_or_else(|| {
            RdmaError::InvalidToken("remote token address range overflowed u64".to_string())
        })?;
        let region_end = region_base.checked_add(region_len as u64).ok_or_else(|| {
            RdmaError::InvalidToken("region address range overflowed u64".to_string())
        })?;
        if self.addr < region_base || end > region_end {
            return Err(RdmaError::InvalidToken(format!(
                "remote token [0x{:x}..0x{:x}) outside registered MR [0x{:x}..0x{:x})",
                self.addr, end, region_base, region_end
            )));
        }
        Ok(())
    }
}

/// One-sided write work request.
///
/// When `imm_data` is `Some(seq_id)`, implementations submit a chained
/// `[RDMA_WRITE(unsignaled) -> 0B SEND_WITH_IMM(imm=seq_id, signaled)]`.
#[derive(Debug, Clone, Copy)]
pub struct RdmaWriteReq {
    pub local_addr: u64,
    pub local_lkey: u32,
    pub remote_addr: u64,
    pub remote_rkey: u64,
    pub len: u32,
    pub imm_data: Option<u32>,
}

/// One-sided read work request.
#[derive(Debug, Clone, Copy)]
pub struct RdmaReadReq {
    pub local_addr: u64,
    pub local_lkey: u32,
    pub remote_addr: u64,
    pub remote_rkey: u64,
    pub len: u32,
}

/// Immediate-data fence event received via pre-posted `RECV` WQE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImmEvent {
    pub seq_id: u32,
}

/// Static capabilities and topology attributes for one local RDMA rail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RailInfo {
    pub rail_index: u32,
    pub device_name: String,
    pub port_num: u8,
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub lid: u16,
    pub active_mtu_bytes: u32,
    pub active_mtu_enum: u8,
    pub active_speed_gbps: u32,
    pub max_mr_size: u64,
    pub numa_node: Option<i32>,
    pub local_ip: Option<IpAddr>,
    pub roce_v2: bool,
}

/// Result returned by `RdmaBackend::probe()`.
#[derive(Debug, Clone)]
pub struct BackendProbeReport {
    pub kind: BackendKind,
    pub library_loaded: bool,
    pub memlock_limit_bytes: Option<u64>,
    pub hugepages_total: Option<u64>,
    pub hugepages_free: Option<u64>,
    pub rails: Vec<RailInfo>,
}

/// Handle representing a memory buffer registered with an RDMA rail.
///
/// Dropping this handle deregisters the memory region cleanly.
pub trait RegisteredMr: Send + Sync {
    fn rail_index(&self) -> u32;
    fn addr(&self) -> u64;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn lkey(&self) -> u32;
    fn rkey(&self) -> u64;
    fn mem_kind(&self) -> MemKind;

    /// Attempts checked deregistration of this MR before backing memory is unmapped or freed.
    fn try_deregister(&self) -> RdmaResult<()>;
}
