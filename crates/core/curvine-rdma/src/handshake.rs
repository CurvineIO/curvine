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

//! RDMA handshake codecs (36-byte Verbs blob + TCP RMA peer handshake).

use crate::error::{RdmaError, RdmaResult};
use std::net::SocketAddr;

/// Exact byte length of the Verbs little-endian handshake blob (`SPEC-RDMA-001` §3.2).
pub const VERBS_HANDSHAKE_LEN: usize = 36;
/// Current version byte stored at offset 0 of `VerbsHandshakeBlob`.
pub const VERBS_BLOB_VERSION: u8 = 1;
/// Recommended default `ibv_mtu` value (`5 = 4096B`).
pub const IBV_MTU_4096: u8 = 5;
/// Default `min_rnr_timer` encoded in the low 8 bits of `rnr_timer_tc`.
pub const DEFAULT_MIN_RNR_TIMER: u8 = 12;
/// Verbs RC QP `min_rnr_timer` is a 5-bit field (`0..=31`).
pub const MAX_MIN_RNR_TIMER: u8 = 31;

/// 36-byte little-endian RC QP handshake payload (`SPEC-RDMA-001` §3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerbsHandshakeBlob {
    pub blob_version: u8,
    pub active_mtu_enum: u8,
    pub lid: u16,
    pub qp_num: u32,
    pub initial_psn: u32,
    pub gid: [u8; 16],
    pub rnr_timer_tc: u32,
}

impl VerbsHandshakeBlob {
    /// Builds a v1 handshake blob with `min_rnr_timer` and `traffic_class` packed into `rnr_timer_tc`.
    pub fn new(
        active_mtu_enum: u8,
        lid: u16,
        qp_num: u32,
        initial_psn: u32,
        gid: [u8; 16],
        min_rnr_timer: u8,
        traffic_class: u8,
    ) -> RdmaResult<Self> {
        if qp_num > 0x00ff_ffff {
            return Err(RdmaError::HandshakeRejected(format!(
                "qp_num 0x{:x} exceeds 24-bit Verbs limit",
                qp_num
            )));
        }
        if !(1..=5).contains(&active_mtu_enum) {
            return Err(RdmaError::HandshakeRejected(format!(
                "invalid active_mtu_enum {active_mtu_enum}"
            )));
        }
        if initial_psn > 0x00ff_ffff {
            return Err(RdmaError::HandshakeRejected(format!(
                "initial_psn 0x{:x} exceeds 24-bit Verbs limit",
                initial_psn
            )));
        }
        if min_rnr_timer > MAX_MIN_RNR_TIMER {
            return Err(RdmaError::HandshakeRejected(format!(
                "min_rnr_timer {min_rnr_timer} exceeds 5-bit Verbs limit {MAX_MIN_RNR_TIMER}"
            )));
        }
        let rnr_timer_tc = u32::from(min_rnr_timer) | (u32::from(traffic_class) << 8);
        Ok(Self {
            blob_version: VERBS_BLOB_VERSION,
            active_mtu_enum,
            lid,
            qp_num,
            initial_psn,
            gid,
            rnr_timer_tc,
        })
    }

    pub fn min_rnr_timer(&self) -> u8 {
        (self.rnr_timer_tc & 0xff) as u8
    }

    pub fn traffic_class(&self) -> u8 {
        ((self.rnr_timer_tc >> 8) & 0xff) as u8
    }

    /// Negotiates effective MTU enum as `min(local, peer)`.
    pub fn negotiate_mtu(&self, peer: &Self) -> u8 {
        self.active_mtu_enum.min(peer.active_mtu_enum)
    }

    /// Encodes into the canonical 36-byte little-endian layout with trailing CRC32C.
    pub fn encode(&self) -> RdmaResult<[u8; VERBS_HANDSHAKE_LEN]> {
        if self.blob_version != VERBS_BLOB_VERSION {
            return Err(RdmaError::HandshakeRejected(format!(
                "unsupported handshake version {}",
                self.blob_version
            )));
        }
        if !(1..=5).contains(&self.active_mtu_enum) {
            return Err(RdmaError::HandshakeRejected(format!(
                "invalid active_mtu_enum {}",
                self.active_mtu_enum
            )));
        }
        if self.qp_num > 0x00ff_ffff {
            return Err(RdmaError::HandshakeRejected(format!(
                "qp_num 0x{:x} exceeds 24-bit Verbs limit",
                self.qp_num
            )));
        }
        if self.initial_psn > 0x00ff_ffff {
            return Err(RdmaError::HandshakeRejected(format!(
                "initial_psn 0x{:x} exceeds 24-bit Verbs limit",
                self.initial_psn
            )));
        }
        if self.min_rnr_timer() > MAX_MIN_RNR_TIMER {
            return Err(RdmaError::HandshakeRejected(format!(
                "min_rnr_timer {} exceeds 5-bit Verbs limit {MAX_MIN_RNR_TIMER}",
                self.min_rnr_timer()
            )));
        }
        let mut out = [0u8; VERBS_HANDSHAKE_LEN];
        out[0] = self.blob_version;
        out[1] = self.active_mtu_enum;
        out[2..4].copy_from_slice(&self.lid.to_le_bytes());
        out[4..8].copy_from_slice(&self.qp_num.to_le_bytes());
        out[8..12].copy_from_slice(&self.initial_psn.to_le_bytes());
        out[12..28].copy_from_slice(&self.gid);
        out[28..32].copy_from_slice(&self.rnr_timer_tc.to_le_bytes());
        let crc = crc32c::crc32c(&out[..32]);
        out[32..36].copy_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    /// Decodes a 36-byte little-endian handshake blob, verifying length, version, CRC32C,
    /// and 24-bit QP/PSN ranges.
    pub fn decode(bytes: &[u8]) -> RdmaResult<Self> {
        if bytes.len() != VERBS_HANDSHAKE_LEN {
            return Err(RdmaError::HandshakeRejected(format!(
                "expected {VERBS_HANDSHAKE_LEN}-byte Verbs handshake blob, got {} bytes",
                bytes.len()
            )));
        }
        let expected_crc = crc32c::crc32c(&bytes[..32]);
        let actual_crc = u32::from_le_bytes(bytes[32..36].try_into().expect("4-byte CRC slice"));
        if expected_crc != actual_crc {
            return Err(RdmaError::HandshakeRejected(format!(
                "handshake CRC32C mismatch: expected 0x{expected_crc:08x}, got 0x{actual_crc:08x}"
            )));
        }
        let blob_version = bytes[0];
        if blob_version != VERBS_BLOB_VERSION {
            return Err(RdmaError::HandshakeRejected(format!(
                "unsupported handshake blob_version {blob_version}"
            )));
        }
        let active_mtu_enum = bytes[1];
        if !(1..=5).contains(&active_mtu_enum) {
            return Err(RdmaError::HandshakeRejected(format!(
                "invalid active_mtu_enum {active_mtu_enum}"
            )));
        }
        let lid = u16::from_le_bytes(bytes[2..4].try_into().expect("2-byte LID"));
        let qp_num = u32::from_le_bytes(bytes[4..8].try_into().expect("4-byte qp_num"));
        let initial_psn = u32::from_le_bytes(bytes[8..12].try_into().expect("4-byte psn"));
        if qp_num > 0x00ff_ffff || initial_psn > 0x00ff_ffff {
            return Err(RdmaError::HandshakeRejected(
                "qp_num or initial_psn exceeds 24-bit range".to_string(),
            ));
        }
        let mut gid = [0u8; 16];
        gid.copy_from_slice(&bytes[12..28]);
        let rnr_timer_tc =
            u32::from_le_bytes(bytes[28..32].try_into().expect("4-byte rnr_timer_tc"));
        let min_rnr_timer = (rnr_timer_tc & 0xff) as u8;
        if min_rnr_timer > MAX_MIN_RNR_TIMER {
            return Err(RdmaError::HandshakeRejected(format!(
                "min_rnr_timer {min_rnr_timer} exceeds 5-bit Verbs limit {MAX_MIN_RNR_TIMER}"
            )));
        }
        Ok(Self {
            blob_version,
            active_mtu_enum,
            lid,
            qp_num,
            initial_psn,
            gid,
            rnr_timer_tc,
        })
    }
}

/// Handshake payload exchanged between `TcpRmaBackend` peers during `connect`/`bootstrap`.
///
/// Format (little-endian, 24 bytes for IPv4 or 36 bytes for IPv6):
/// `version(1) | addr_family(1: 4|6) | ip(4|16) | port(2) | rail_index(4) | nonce(8) | crc32c(4)`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpRmaHandshake {
    pub listen_addr: SocketAddr,
    pub rail_index: u32,
    pub endpoint_nonce: u64,
}

const TCP_RMA_HANDSHAKE_VERSION: u8 = 1;

impl TcpRmaHandshake {
    pub fn encode(&self) -> RdmaResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(36);
        buf.push(TCP_RMA_HANDSHAKE_VERSION);
        match self.listen_addr {
            SocketAddr::V4(v4) => {
                buf.push(4);
                buf.extend_from_slice(&v4.ip().octets());
                buf.extend_from_slice(&v4.port().to_le_bytes());
            }
            SocketAddr::V6(v6) => {
                if v6.scope_id() != 0 || v6.flowinfo() != 0 {
                    return Err(RdmaError::HandshakeRejected(format!(
                        "unsupported IPv6 address attributes on {} (scope_id={}, flowinfo={})",
                        v6,
                        v6.scope_id(),
                        v6.flowinfo()
                    )));
                }
                buf.push(6);
                buf.extend_from_slice(&v6.ip().octets());
                buf.extend_from_slice(&v6.port().to_le_bytes());
            }
        }
        buf.extend_from_slice(&self.rail_index.to_le_bytes());
        buf.extend_from_slice(&self.endpoint_nonce.to_le_bytes());
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> RdmaResult<Self> {
        if bytes.len() < 24 {
            return Err(RdmaError::HandshakeRejected(format!(
                "tcp-rma handshake too short: {} bytes",
                bytes.len()
            )));
        }
        let body_len = bytes.len() - 4;
        let expected_crc = crc32c::crc32c(&bytes[..body_len]);
        let actual_crc =
            u32::from_le_bytes(bytes[body_len..].try_into().expect("4-byte CRC slice"));
        if expected_crc != actual_crc {
            return Err(RdmaError::HandshakeRejected(
                "tcp-rma handshake CRC32C mismatch".to_string(),
            ));
        }
        if bytes[0] != TCP_RMA_HANDSHAKE_VERSION {
            return Err(RdmaError::HandshakeRejected(format!(
                "unsupported tcp-rma handshake version {}",
                bytes[0]
            )));
        }
        let (ip, pos) = match bytes[1] {
            4 => {
                if bytes.len() != 24 {
                    return Err(RdmaError::HandshakeRejected(format!(
                        "invalid IPv4 tcp-rma handshake len {}",
                        bytes.len()
                    )));
                }
                let octets: [u8; 4] = bytes[2..6].try_into().expect("4-byte IPv4");
                (std::net::IpAddr::from(octets), 6)
            }
            6 => {
                if bytes.len() != 36 {
                    return Err(RdmaError::HandshakeRejected(format!(
                        "invalid IPv6 tcp-rma handshake len {}",
                        bytes.len()
                    )));
                }
                let octets: [u8; 16] = bytes[2..18].try_into().expect("16-byte IPv6");
                (std::net::IpAddr::from(octets), 18)
            }
            other => {
                return Err(RdmaError::HandshakeRejected(format!(
                    "invalid tcp-rma address family {other}"
                )));
            }
        };
        let port = u16::from_le_bytes(bytes[pos..pos + 2].try_into().expect("port"));
        let rail_index =
            u32::from_le_bytes(bytes[pos + 2..pos + 6].try_into().expect("rail_index"));
        let endpoint_nonce =
            u64::from_le_bytes(bytes[pos + 6..pos + 14].try_into().expect("endpoint_nonce"));
        Ok(Self {
            listen_addr: SocketAddr::new(ip, port),
            rail_index,
            endpoint_nonce,
        })
    }
}
