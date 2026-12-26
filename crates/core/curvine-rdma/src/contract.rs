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

//! Backend-agnostic `contract_suite` run identically against `TcpRmaBackend`,
//! `curvine-rdma-verbs` (`rdma_rxe` and hardware NICs), and future backends (`libfabric`).

use crate::backend::{EndpointSide, RdmaBackend, RdmaEndpoint};
use crate::completion::{pack_wr_id, unpack_wr_id};
use crate::error::{RdmaError, RdmaResult};
use crate::handshake::{TcpRmaHandshake, VerbsHandshakeBlob, DEFAULT_MIN_RNR_TIMER, IBV_MTU_4096};
use crate::types::{MemKind, RailRkey, RdmaReadReq, RdmaWriteReq, RegisteredMr, RemoteToken};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

/// Safe 4096B-aligned backing buffer for contract and unit tests.
///
/// Uses a raw page-aligned allocation directly rather than recreating overlapping `&[u8]` / `&mut [u8]`
/// references across registered MRs, keeping raw pointers registered with an `RdmaBackend` sound
/// across sequential host mutations and simulated DMA.
pub struct AlignedTestBuf {
    ptr: std::ptr::NonNull<u8>,
    layout: std::alloc::Layout,
    len: usize,
}

// SAFETY: `AlignedTestBuf` owns its heap allocation exclusively and tests synchronize access
// across RDMA transfers cleanly.
unsafe impl Send for AlignedTestBuf {}
unsafe impl Sync for AlignedTestBuf {}

impl Drop for AlignedTestBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `self.layout` via `std::alloc::alloc_zeroed`.
        unsafe {
            std::alloc::dealloc(self.ptr.as_ptr(), self.layout);
        }
    }
}

impl AlignedTestBuf {
    pub fn new(len: usize) -> Self {
        let alloc_size = len.max(1);
        let layout =
            std::alloc::Layout::from_size_align(alloc_size, 4096).expect("valid 4096B layout");
        // SAFETY: `layout` has non-zero size and power-of-two alignment.
        let raw = unsafe { std::alloc::alloc_zeroed(layout) };
        let ptr =
            std::ptr::NonNull::new(raw).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Self { ptr, layout, len }
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub fn write_byte(&mut self, idx: usize, val: u8) {
        assert!(idx < self.len, "AlignedTestBuf::write_byte out of bounds");
        // SAFETY: `idx < self.len` stays within the `alloc_zeroed` allocation.
        unsafe {
            self.ptr.as_ptr().add(idx).write(val);
        }
    }

    pub fn fill_range(&mut self, range: std::ops::Range<usize>, val: u8) {
        assert!(
            range.start <= range.end && range.end <= self.len,
            "AlignedTestBuf::fill_range out of bounds"
        );
        // SAFETY: range is within `[0, self.len)` and uses raw pointer provenance directly.
        unsafe {
            std::ptr::write_bytes(
                self.ptr.as_ptr().add(range.start),
                val,
                range.end - range.start,
            );
        }
    }

    pub fn read_range(&self, range: std::ops::Range<usize>) -> Vec<u8> {
        assert!(
            range.start <= range.end && range.end <= self.len,
            "AlignedTestBuf::read_range out of bounds"
        );
        let count = range.end - range.start;
        let mut out = vec![0u8; count];
        if count > 0 {
            // SAFETY: range is within `[0, self.len)` and destination `out` has `count` bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.ptr.as_ptr().add(range.start),
                    out.as_mut_ptr(),
                    count,
                );
            }
        }
        out
    }

    pub fn addr(&self) -> u64 {
        self.ptr.as_ptr() as u64
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Connects an initiator (`client_backend`) and responder (`server_backend`) pair on `rail_index`
/// through the exact `RdmaBootstrap` two-step handshake order.
pub async fn connect_pair(
    client_backend: &dyn RdmaBackend,
    server_backend: &dyn RdmaBackend,
    rail_index: u32,
) -> RdmaResult<(Arc<dyn RdmaEndpoint>, Arc<dyn RdmaEndpoint>)> {
    let client_pending = client_backend.prepare_endpoint(rail_index, EndpointSide::Initiator)?;
    let server_pending = server_backend.prepare_endpoint(rail_index, EndpointSide::Responder)?;
    let client_blob = client_pending.local_handshake().to_vec();
    let server_blob = server_pending.local_handshake().to_vec();

    // Worker activates first before replying `RdmaBootstrapResponse`; Client activates second.
    let server_ep = server_pending.activate(&client_blob).await?;
    let client_ep = client_pending.activate(&server_blob).await?;
    Ok((client_ep, server_ep))
}

/// Verifies `VerbsHandshakeBlob` encode/decode, CRC32C tamper rejection, MTU negotiation,
/// 24-bit bounds, and `wr_id` 64-bit bitfield packing.
pub fn run_codec_and_token_contracts() -> RdmaResult<()> {
    let mut gid = [0u8; 16];
    gid[10] = 0xff;
    gid[11] = 0xff;
    gid[12..16].copy_from_slice(&[192, 0, 2, 10]);

    let blob = VerbsHandshakeBlob::new(IBV_MTU_4096, 0x0042, 0x12_3456, 0xab_cdef, gid, 12, 96)?;
    let encoded = blob.encode()?;
    assert_eq!(encoded.len(), 36);
    let decoded = VerbsHandshakeBlob::decode(&encoded)?;
    assert_eq!(decoded, blob);
    assert_eq!(decoded.min_rnr_timer(), DEFAULT_MIN_RNR_TIMER);
    assert_eq!(decoded.traffic_class(), 96);

    let lower_mtu = VerbsHandshakeBlob::new(4, 0, 1, 2, gid, 12, 0)?;
    assert_eq!(blob.negotiate_mtu(&lower_mtu), 4);

    // Corrupting any payload byte must fail CRC32C validation.
    let mut corrupted = encoded;
    corrupted[15] ^= 0x01;
    assert!(matches!(
        VerbsHandshakeBlob::decode(&corrupted),
        Err(RdmaError::HandshakeRejected(_))
    ));

    // Unknown version (re-signed CRC) must still be rejected.
    let mut bad_ver = encoded;
    bad_ver[0] = 9;
    let crc = crc32c::crc32c(&bad_ver[..32]);
    bad_ver[32..36].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        VerbsHandshakeBlob::decode(&bad_ver),
        Err(RdmaError::HandshakeRejected(_))
    ));

    // `TcpRmaHandshake` fixed frame sizes (24B IPv4 / 36B IPv6) and CRC32C tamper check.
    let tcp_v4 = TcpRmaHandshake {
        listen_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
        rail_index: 2,
        endpoint_nonce: 0x0102_0304_0506_0708,
    };
    let enc_v4 = tcp_v4.encode()?;
    assert_eq!(enc_v4.len(), 24);
    assert_eq!(TcpRmaHandshake::decode(&enc_v4)?, tcp_v4);

    let tcp_v6 = TcpRmaHandshake {
        listen_addr: SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9002),
        rail_index: 3,
        endpoint_nonce: 0x1112_1314_1516_1718,
    };
    let enc_v6 = tcp_v6.encode()?;
    assert_eq!(enc_v6.len(), 36);
    assert_eq!(TcpRmaHandshake::decode(&enc_v6)?, tcp_v6);

    let scoped_v6 = TcpRmaHandshake {
        listen_addr: SocketAddr::V6(std::net::SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
            9003,
            0,
            3,
        )),
        rail_index: 0,
        endpoint_nonce: 7,
    };
    assert!(matches!(
        scoped_v6.encode(),
        Err(RdmaError::HandshakeRejected(_))
    ));

    let flowinfo_v6 = TcpRmaHandshake {
        listen_addr: SocketAddr::V6(std::net::SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9004, 9, 0)),
        rail_index: 0,
        endpoint_nonce: 8,
    };
    assert!(matches!(
        flowinfo_v6.encode(),
        Err(RdmaError::HandshakeRejected(_))
    ));

    // Error fallback vs mid-transfer progress reconciliation contract.
    assert!(RdmaError::NoDevice("none".into()).is_pre_transfer_fallback_eligible());
    assert!(!RdmaError::NoDevice("none".into()).requires_progress_reconciliation());
    assert!(RdmaError::PoolExhausted.is_pre_submission_quiescent());
    assert!(!RdmaError::InvalidToken("remote reject".into()).is_pre_submission_quiescent());
    let qp_fatal = RdmaError::QpFatal("rnr".into());
    assert!(!qp_fatal.is_pre_transfer_fallback_eligible());
    assert!(qp_fatal.requires_progress_reconciliation());
    assert!(!qp_fatal.is_pre_submission_quiescent());

    // `wr_id` bitfield contract `[63..48] gen | [47..24] ep | [23..0] slot`.
    let wr_id = pack_wr_id(0xbeef, 0x12_3456, 0xab_cdef)?;
    assert_eq!(unpack_wr_id(wr_id), (0xbeef, 0x12_3456, 0xab_cdef));
    assert!(matches!(
        pack_wr_id(1, 0x0100_0000, 0),
        Err(RdmaError::InvalidToken(_))
    ));

    // RemoteToken bounds, 4096B alignment, overflow, and nonce checks.
    let token = RemoteToken {
        addr: 0x1_0000_0000,
        len: 4096,
        session_nonce: 77,
        seq_id: 3,
        rail_rkeys: vec![RailRkey {
            rail_index: 0,
            rkey: 999,
        }],
        preferred_rail: Some(0),
    };
    token.validate_against_region(77, 0x1_0000_0000, 8192)?;
    assert_eq!(token.rkey_for_rail(0), Some(999));

    let mut unaligned = token.clone();
    unaligned.addr += 128;
    assert!(matches!(
        unaligned.validate_against_region(77, 0x1_0000_0000, 8192),
        Err(RdmaError::InvalidToken(_))
    ));

    let mut wrong_nonce = token.clone();
    wrong_nonce.session_nonce = 78;
    assert!(matches!(
        wrong_nonce.validate_against_region(77, 0x1_0000_0000, 8192),
        Err(RdmaError::InvalidToken(_))
    ));

    let mut overflow = token.clone();
    overflow.addr = u64::MAX - 4095;
    overflow.len = 8192;
    assert!(matches!(
        overflow.validate_against_region(77, 0, usize::MAX),
        Err(RdmaError::InvalidToken(_))
    ));

    Ok(())
}

/// Retains registered MRs, backing buffers, and endpoints across cancellation so backing
/// allocations are never freed while hardware or simulated DMA may still be active.
struct ContractResourceGuard {
    endpoints: Vec<Arc<dyn RdmaEndpoint>>,
    mrs: Vec<Arc<dyn RegisteredMr>>,
    buffers: Vec<AlignedTestBuf>,
    armed: bool,
}

impl ContractResourceGuard {
    fn new() -> Self {
        Self {
            endpoints: Vec::new(),
            mrs: Vec::new(),
            buffers: Vec::new(),
            armed: true,
        }
    }

    fn push_buf(&mut self, buf: AlignedTestBuf) -> usize {
        let idx = self.buffers.len();
        self.buffers.push(buf);
        idx
    }

    fn push_mr(&mut self, mr: Arc<dyn RegisteredMr>) -> usize {
        let idx = self.mrs.len();
        self.mrs.push(mr);
        idx
    }

    fn push_ep(&mut self, ep: Arc<dyn RdmaEndpoint>) -> usize {
        let idx = self.endpoints.len();
        self.endpoints.push(ep);
        idx
    }

    fn try_deregister_and_disarm(&mut self) -> RdmaResult<()> {
        for mr in &self.mrs {
            mr.try_deregister()?;
        }
        self.armed = false;
        Ok(())
    }
}

struct ArmedCleanup {
    mrs: Vec<Arc<dyn RegisteredMr>>,
    buffers: Vec<AlignedTestBuf>,
    drained: bool,
}

impl ArmedCleanup {
    fn finish(&mut self) {
        self.drained = true;
    }
}

impl Drop for ArmedCleanup {
    fn drop(&mut self) {
        let mut all_deregistered = self.drained;
        if all_deregistered {
            for mr in &self.mrs {
                if mr.try_deregister().is_err() {
                    all_deregistered = false;
                    break;
                }
            }
        }
        if !all_deregistered {
            // Drain or checked deregistration could not be confirmed: fail-closed by leaking MRs
            // and backing buffers rather than freeing allocations while DMA may remain pinned.
            let mrs = std::mem::take(&mut self.mrs);
            let buffers = std::mem::take(&mut self.buffers);
            std::mem::forget(mrs);
            std::mem::forget(buffers);
        }
    }
}

impl Drop for ContractResourceGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let endpoints = std::mem::take(&mut self.endpoints);
        let mut cleanup = ArmedCleanup {
            mrs: std::mem::take(&mut self.mrs),
            buffers: std::mem::take(&mut self.buffers),
            drained: false,
        };
        if endpoints.is_empty() {
            cleanup.finish();
            return;
        }
        for ep in &endpoints {
            ep.trigger_drain_and_close();
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut cleanup = cleanup;
                for ep in &endpoints {
                    ep.wait_drained().await;
                }
                drop(endpoints);
                cleanup.finish();
            });
        }
    }
}

const CONTRACT_OP_TIMEOUT: Duration = Duration::from_secs(5);

async fn await_bounded<F: std::future::Future>(op: &'static str, fut: F) -> RdmaResult<F::Output> {
    tokio::time::timeout(CONTRACT_OP_TIMEOUT, fut)
        .await
        .map_err(|_| {
            RdmaError::QpFatal(format!(
                "contract suite timed out after {}s during {op}",
                CONTRACT_OP_TIMEOUT.as_secs()
            ))
        })
}

/// Runs the shared one-sided READ/WRITE, immediate fence, tail short-read, invalid-token,
/// RNR exhaustion, cancellation/drain, and multi-endpoint fanout contract suite against any
/// `RdmaBackend` pair.
pub async fn run_backend_contract_suite(
    client_backend: &dyn RdmaBackend,
    server_backend: &dyn RdmaBackend,
) -> RdmaResult<()> {
    run_codec_and_token_contracts()?;

    let probe = client_backend.probe()?;
    assert!(probe.library_loaded);
    assert!(!client_backend.rails().is_empty());
    let rail_index = client_backend.rails()[0].rail_index;

    let mut guard = ContractResourceGuard::new();

    // 1. One-sided RDMA WRITE + chained 0B SEND_WITH_IMM(seq_id) + short-tail RDMA READ.
    let (client_ep, server_ep) = await_bounded(
        "connect_pair(1)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let c_ep_idx = guard.push_ep(client_ep);
    let s_ep_idx = guard.push_ep(server_ep);
    guard.endpoints[c_ep_idx].post_recv_imm(8)?;

    let c_buf_idx = guard.push_buf(AlignedTestBuf::new(65_536));
    let s_mr_len = 65_536usize;
    let s_guard_len = 4096usize;
    let mut server_buf = AlignedTestBuf::new(s_mr_len + s_guard_len);
    for idx in 0..s_mr_len {
        server_buf.write_byte(idx, (idx % 251) as u8);
    }
    server_buf.fill_range(s_mr_len..s_mr_len + s_guard_len, 0x5A);
    let s_buf_idx = guard.push_buf(server_buf);

    let client_mr = unsafe {
        client_backend.register_mr(
            rail_index,
            guard.buffers[c_buf_idx].as_mut_ptr(),
            guard.buffers[c_buf_idx].len(),
            MemKind::HostPinned,
        )?
    };
    let c_mr_idx = guard.push_mr(client_mr);
    let server_mr = unsafe {
        server_backend.register_mr(
            rail_index,
            guard.buffers[s_buf_idx].as_mut_ptr(),
            s_mr_len,
            MemKind::HostPinned,
        )?
    };
    let s_mr_idx = guard.push_mr(server_mr);

    // Simulate Worker pushing a 4096B + 333B tail chunk into Client's registered MR with `imm_data`.
    // Verify immediate fence visibility on Client *before* waiting on sender `post_write` completion.
    let short_tail_len = 4429u32;
    guard.buffers[c_buf_idx].fill_range(short_tail_len as usize..8192, 0xCC);
    let sender_write = unsafe {
        guard.endpoints[s_ep_idx].post_write(RdmaWriteReq {
            local_addr: guard.mrs[s_mr_idx].addr(),
            local_lkey: guard.mrs[s_mr_idx].lkey(),
            remote_addr: guard.mrs[c_mr_idx].addr(),
            remote_rkey: guard.mrs[c_mr_idx].rkey(),
            len: short_tail_len,
            imm_data: Some(42),
        })
    };

    let imm = await_bounded("recv_imm", guard.endpoints[c_ep_idx].recv_imm()).await??;
    assert_eq!(imm.seq_id, 42);
    assert_eq!(
        guard.buffers[c_buf_idx].read_range(0..short_tail_len as usize),
        guard.buffers[s_buf_idx].read_range(0..short_tail_len as usize)
    );
    assert!(guard.buffers[c_buf_idx]
        .read_range(short_tail_len as usize..8192)
        .iter()
        .all(|&b| b == 0xCC));
    await_bounded("short_tail post_write completion", sender_write).await??;

    // Worker pulls via non-page-sized RDMA_READ from client's upper slice without overwriting
    // adjacent sentinel bytes.
    let read_tail_len = 4429usize;
    for (idx, pos) in (8192..8192 + read_tail_len).enumerate() {
        guard.buffers[c_buf_idx].write_byte(pos, ((idx * 7 + 3) % 251) as u8);
    }
    guard.buffers[s_buf_idx].fill_range(8192 + read_tail_len..16384, 0xDD);
    await_bounded("short_tail post_read", unsafe {
        guard.endpoints[s_ep_idx].post_read(RdmaReadReq {
            local_addr: guard.mrs[s_mr_idx].addr() + 8192,
            local_lkey: guard.mrs[s_mr_idx].lkey(),
            remote_addr: guard.mrs[c_mr_idx].addr() + 8192,
            remote_rkey: guard.mrs[c_mr_idx].rkey(),
            len: read_tail_len as u32,
        })
    })
    .await??;
    assert_eq!(
        guard.buffers[s_buf_idx].read_range(8192..8192 + read_tail_len),
        guard.buffers[c_buf_idx].read_range(8192..8192 + read_tail_len)
    );
    assert!(guard.buffers[s_buf_idx]
        .read_range(8192 + read_tail_len..16384)
        .iter()
        .all(|&b| b == 0xDD));

    // 2. Remote bounds and `rkey` enforcement:
    //    2a) Single-packet OOB straddling `s_mr` end (256B) and mismatched-rkey multi-packet
    //        (8192B) must reject (`InvalidToken | QpFatal`) without modifying destination `0x55`.
    //    2b) Multi-packet OOB whose leading packet fits inside `s_mr` (`8192B` starting at
    //        `len - 4096`) must also reject (`InvalidToken | QpFatal`) cleanly and drain without
    //        hanging (software simulators reject the entire request atomically; hardware RNICs may
    //        commit leading in-bounds packets before raising `IBV_WC_REM_ACCESS_ERR`).
    let (oob_c, oob_s) = await_bounded(
        "connect_pair(oob-write)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let oob_c_i = guard.push_ep(oob_c);
    let oob_s_i = guard.push_ep(oob_s);

    guard.buffers[c_buf_idx].fill_range(0..8192, 0xAA);
    let server_tail = s_mr_len - 4096;
    let s_buf_len = s_mr_len;
    guard.buffers[s_buf_idx].fill_range(server_tail..s_buf_len, 0x55);
    guard.buffers[s_buf_idx].fill_range(s_mr_len..s_mr_len + s_guard_len, 0x5A);
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        // SAFETY: `c_mr` is owned and live; destination overflows `s_mr` within a single MTU
        // packet (256B <= minimum InfiniBand MTU) to verify remote bounds enforcement without
        // committing partial payload bytes.
        unsafe {
            guard.endpoints[oob_c_i].post_write(RdmaWriteReq {
                local_addr: guard.mrs[c_mr_idx].addr(),
                local_lkey: guard.mrs[c_mr_idx].lkey(),
                remote_addr: guard.mrs[s_mr_idx].addr() + (guard.mrs[s_mr_idx].len() as u64 - 128),
                remote_rkey: guard.mrs[s_mr_idx].rkey(),
                len: 256,
                imm_data: None,
            })
        },
    )
    .await
    .map_err(|_| RdmaError::Cancelled)?
    .unwrap_err();
    assert!(matches!(
        err,
        RdmaError::InvalidToken(_) | RdmaError::QpFatal(_)
    ));
    assert!(!err.is_pre_submission_quiescent());
    if matches!(err, RdmaError::QpFatal(_)) {
        await_bounded(
            "oob_c_i wait_drained on QpFatal",
            guard.endpoints[oob_c_i].wait_drained(),
        )
        .await?;
        assert!(!guard.endpoints[oob_c_i].is_alive());
    } else {
        guard.endpoints[oob_c_i].trigger_drain_and_close();
        await_bounded(
            "oob_c_i wait_drained",
            guard.endpoints[oob_c_i].wait_drained(),
        )
        .await?;
    }
    guard.endpoints[oob_s_i].trigger_drain_and_close();
    await_bounded(
        "oob_s_i wait_drained",
        guard.endpoints[oob_s_i].wait_drained(),
    )
    .await?;
    assert!(guard.buffers[s_buf_idx]
        .read_range(server_tail..s_buf_len)
        .iter()
        .all(|&b| b == 0x55));
    assert!(guard.buffers[s_buf_idx]
        .read_range(s_mr_len..s_mr_len + s_guard_len)
        .iter()
        .all(|&b| b == 0x5A));

    // 2b) Multi-packet OOB write (8192B starting 4096B before MR end) on a dedicated pair.
    let (mp_oob_c, mp_oob_s) = await_bounded(
        "connect_pair(oob-multipkt)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let mp_c_i = guard.push_ep(mp_oob_c);
    let mp_s_i = guard.push_ep(mp_oob_s);
    let mp_err = tokio::time::timeout(
        Duration::from_secs(2),
        // SAFETY: `c_mr` is owned and live; destination overflows `s_mr` in packet 2.
        unsafe {
            guard.endpoints[mp_c_i].post_write(RdmaWriteReq {
                local_addr: guard.mrs[c_mr_idx].addr(),
                local_lkey: guard.mrs[c_mr_idx].lkey(),
                remote_addr: guard.mrs[s_mr_idx].addr() + (guard.mrs[s_mr_idx].len() as u64 - 4096),
                remote_rkey: guard.mrs[s_mr_idx].rkey(),
                len: 8192,
                imm_data: None,
            })
        },
    )
    .await
    .map_err(|_| RdmaError::Cancelled)?
    .unwrap_err();
    assert!(matches!(
        mp_err,
        RdmaError::InvalidToken(_) | RdmaError::QpFatal(_)
    ));
    assert!(!mp_err.is_pre_submission_quiescent());
    if matches!(mp_err, RdmaError::QpFatal(_)) {
        await_bounded(
            "mp_c_i wait_drained on QpFatal",
            guard.endpoints[mp_c_i].wait_drained(),
        )
        .await?;
        assert!(!guard.endpoints[mp_c_i].is_alive());
    } else {
        guard.endpoints[mp_c_i].trigger_drain_and_close();
        await_bounded(
            "mp_c_i wait_drained",
            guard.endpoints[mp_c_i].wait_drained(),
        )
        .await?;
    }
    guard.endpoints[mp_s_i].trigger_drain_and_close();
    await_bounded(
        "mp_s_i wait_drained",
        guard.endpoints[mp_s_i].wait_drained(),
    )
    .await?;
    if !matches!(mp_err, RdmaError::QpFatal(_)) {
        assert!(guard.buffers[s_buf_idx]
            .read_range(server_tail..s_buf_len)
            .iter()
            .all(|&b| b == 0x55));
    }
    // In BOTH InvalidToken and QpFatal outcomes, bytes outside the registered MR end MUST stay untouched.
    assert!(guard.buffers[s_buf_idx]
        .read_range(s_mr_len..s_mr_len + s_guard_len)
        .iter()
        .all(|&b| b == 0x5A));

    // 2c) Mismatched `rkey` across multiple MTU packets (8192B wholly inside `s_mr`) on a
    //     dedicated endpoint pair must reject before mutating destination sentinel bytes (`0x55`).
    let (rk_oob_c, rk_oob_s) = await_bounded(
        "connect_pair(oob-mismatched-rkey)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let rk_c_i = guard.push_ep(rk_oob_c);
    let rk_s_i = guard.push_ep(rk_oob_s);
    let server_tail_8k = s_buf_len - 8192;
    guard.buffers[s_buf_idx].fill_range(server_tail_8k..s_buf_len, 0x55);
    let invalid_rkey = guard.mrs[s_mr_idx].rkey() ^ 0x00ff_00ff;
    let rk_err = tokio::time::timeout(
        Duration::from_secs(2),
        // SAFETY: `c_mr` is owned and live; `remote_addr` and the full 8192B span stay wholly
        // inside `s_mr`, while `remote_rkey` is deliberately invalid to verify remote protection
        // key enforcement across multi-packet transfers (`IBV_MTU_4096` -> 2 packets).
        unsafe {
            guard.endpoints[rk_c_i].post_write(RdmaWriteReq {
                local_addr: guard.mrs[c_mr_idx].addr(),
                local_lkey: guard.mrs[c_mr_idx].lkey(),
                remote_addr: guard.mrs[s_mr_idx].addr() + server_tail_8k as u64,
                remote_rkey: invalid_rkey,
                len: 8192,
                imm_data: None,
            })
        },
    )
    .await
    .map_err(|_| RdmaError::Cancelled)?
    .unwrap_err();
    assert!(matches!(
        rk_err,
        RdmaError::InvalidToken(_) | RdmaError::QpFatal(_)
    ));
    assert!(!rk_err.is_pre_submission_quiescent());
    if matches!(rk_err, RdmaError::QpFatal(_)) {
        await_bounded(
            "rk_c_i wait_drained on QpFatal",
            guard.endpoints[rk_c_i].wait_drained(),
        )
        .await?;
        assert!(!guard.endpoints[rk_c_i].is_alive());
    } else {
        guard.endpoints[rk_c_i].trigger_drain_and_close();
        await_bounded(
            "rk_c_i wait_drained",
            guard.endpoints[rk_c_i].wait_drained(),
        )
        .await?;
    }
    guard.endpoints[rk_s_i].trigger_drain_and_close();
    await_bounded(
        "rk_s_i wait_drained",
        guard.endpoints[rk_s_i].wait_drained(),
    )
    .await?;
    assert!(guard.buffers[s_buf_idx]
        .read_range(server_tail_8k..s_buf_len)
        .iter()
        .all(|&b| b == 0x55));
    assert!(guard.buffers[s_buf_idx]
        .read_range(s_mr_len..s_mr_len + s_guard_len)
        .iter()
        .all(|&b| b == 0x5A));

    // 3. Multi-endpoint fanout reading simultaneously from one shared client MR (3-replica pattern).
    let (ep_a, srv_a) = await_bounded(
        "connect_pair(fanout-a)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let (ep_b, srv_b) = await_bounded(
        "connect_pair(fanout-b)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let (ep_c, srv_c) = await_bounded(
        "connect_pair(fanout-c)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let ep_a_i = guard.push_ep(ep_a);
    let srv_a_i = guard.push_ep(srv_a);
    let ep_b_i = guard.push_ep(ep_b);
    let srv_b_i = guard.push_ep(srv_b);
    let ep_c_i = guard.push_ep(ep_c);
    let srv_c_i = guard.push_ep(srv_c);

    for idx in 0..4096 {
        guard.buffers[c_buf_idx].write_byte(idx, ((idx ^ 0x5a) & 0xff) as u8);
    }
    let dst_a_i = guard.push_buf(AlignedTestBuf::new(4096));
    let dst_b_i = guard.push_buf(AlignedTestBuf::new(4096));
    let dst_c_i = guard.push_buf(AlignedTestBuf::new(4096));
    let mr_a = unsafe {
        server_backend.register_mr(
            rail_index,
            guard.buffers[dst_a_i].as_mut_ptr(),
            4096,
            MemKind::HostPinned,
        )?
    };
    let mr_a_i = guard.push_mr(mr_a);
    let mr_b = unsafe {
        server_backend.register_mr(
            rail_index,
            guard.buffers[dst_b_i].as_mut_ptr(),
            4096,
            MemKind::HostPinned,
        )?
    };
    let mr_b_i = guard.push_mr(mr_b);
    let mr_c = unsafe {
        server_backend.register_mr(
            rail_index,
            guard.buffers[dst_c_i].as_mut_ptr(),
            4096,
            MemKind::HostPinned,
        )?
    };
    let mr_c_i = guard.push_mr(mr_c);

    let (ra, rb, rc) = await_bounded("fanout post_read", async {
        tokio::join!(
            unsafe {
                guard.endpoints[srv_a_i].post_read(RdmaReadReq {
                    local_addr: guard.mrs[mr_a_i].addr(),
                    local_lkey: guard.mrs[mr_a_i].lkey(),
                    remote_addr: guard.mrs[c_mr_idx].addr(),
                    remote_rkey: guard.mrs[c_mr_idx].rkey(),
                    len: 4096,
                })
            },
            unsafe {
                guard.endpoints[srv_b_i].post_read(RdmaReadReq {
                    local_addr: guard.mrs[mr_b_i].addr(),
                    local_lkey: guard.mrs[mr_b_i].lkey(),
                    remote_addr: guard.mrs[c_mr_idx].addr(),
                    remote_rkey: guard.mrs[c_mr_idx].rkey(),
                    len: 4096,
                })
            },
            unsafe {
                guard.endpoints[srv_c_i].post_read(RdmaReadReq {
                    local_addr: guard.mrs[mr_c_i].addr(),
                    local_lkey: guard.mrs[mr_c_i].lkey(),
                    remote_addr: guard.mrs[c_mr_idx].addr(),
                    remote_rkey: guard.mrs[c_mr_idx].rkey(),
                    len: 4096,
                })
            },
        )
    })
    .await?;
    ra?;
    rb?;
    rc?;
    assert_eq!(
        guard.buffers[dst_a_i].read_range(0..4096),
        guard.buffers[c_buf_idx].read_range(0..4096)
    );
    assert_eq!(
        guard.buffers[dst_b_i].read_range(0..4096),
        guard.buffers[c_buf_idx].read_range(0..4096)
    );
    assert_eq!(
        guard.buffers[dst_c_i].read_range(0..4096),
        guard.buffers[c_buf_idx].read_range(0..4096)
    );
    for idx in [ep_a_i, srv_a_i, ep_b_i, srv_b_i, ep_c_i, srv_c_i] {
        guard.endpoints[idx].trigger_drain_and_close();
    }
    for idx in [ep_a_i, srv_a_i, ep_b_i, srv_b_i, ep_c_i, srv_c_i] {
        await_bounded("fanout wait_drained", guard.endpoints[idx].wait_drained()).await?;
    }

    // 4. Exhausted RECV WQE queue on `SEND_WITH_IMM` must trigger `QpFatal`, not silently drop imm.
    let (rnr_client, rnr_server) = await_bounded(
        "connect_pair(rnr)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let rnr_c_i = guard.push_ep(rnr_client);
    let rnr_s_i = guard.push_ep(rnr_server);
    let rnr_err = tokio::time::timeout(Duration::from_secs(2), unsafe {
        guard.endpoints[rnr_s_i].post_write(RdmaWriteReq {
            local_addr: guard.mrs[s_mr_idx].addr(),
            local_lkey: guard.mrs[s_mr_idx].lkey(),
            remote_addr: guard.mrs[c_mr_idx].addr(),
            remote_rkey: guard.mrs[c_mr_idx].rkey(),
            len: 4096,
            imm_data: Some(99),
        })
    })
    .await
    .map_err(|_| RdmaError::Cancelled)?
    .unwrap_err();
    assert!(matches!(rnr_err, RdmaError::QpFatal(_)));
    tokio::time::timeout(
        Duration::from_secs(2),
        guard.endpoints[rnr_s_i].wait_drained(),
    )
    .await
    .map_err(|_| RdmaError::Cancelled)?;
    guard.endpoints[rnr_c_i].trigger_drain_and_close();
    tokio::time::timeout(
        Duration::from_secs(2),
        guard.endpoints[rnr_c_i].wait_drained(),
    )
    .await
    .map_err(|_| RdmaError::Cancelled)?;

    // 5. Dropping an endpoint trigger drains without blocking and marks `is_alive() == false`.
    let (d_c_i, d_s_i) =
        if guard.endpoints[c_ep_idx].is_alive() && guard.endpoints[s_ep_idx].is_alive() {
            (c_ep_idx, s_ep_idx)
        } else {
            let (dc, ds) = await_bounded(
                "connect_pair(drain)",
                connect_pair(client_backend, server_backend, rail_index),
            )
            .await??;
            (guard.push_ep(dc), guard.push_ep(ds))
        };
    guard.endpoints[d_c_i].trigger_drain_and_close();
    await_bounded("d_c_i wait_drained", guard.endpoints[d_c_i].wait_drained()).await?;
    assert!(!guard.endpoints[d_c_i].is_alive());
    let post_drain = await_bounded("post_write after drain", unsafe {
        guard.endpoints[d_c_i].post_write(RdmaWriteReq {
            local_addr: guard.mrs[c_mr_idx].addr(),
            local_lkey: guard.mrs[c_mr_idx].lkey(),
            remote_addr: guard.mrs[s_mr_idx].addr(),
            remote_rkey: guard.mrs[s_mr_idx].rkey(),
            len: 4096,
            imm_data: None,
        })
    })
    .await?;
    assert!(post_drain.is_err());
    guard.endpoints[d_s_i].trigger_drain_and_close();
    await_bounded("d_s_i wait_drained", guard.endpoints[d_s_i].wait_drained()).await?;

    // 6. Dropping unawaited `CompletionFuture`s (whether in-flight or already resolved) followed
    // by explicit drain closure must leave no hung waiters or leaked resources on any backend.
    // (Deterministic stall-held in-flight cancellation is exercised via `fault_hook` in
    // `dropping_inflight_completion_future_triggers_nonblocking_drain`.)
    let (canc_client, canc_server) = await_bounded(
        "connect_pair(cancel)",
        connect_pair(client_backend, server_backend, rail_index),
    )
    .await??;
    let canc_c_i = guard.push_ep(canc_client);
    let canc_s_i = guard.push_ep(canc_server);
    let cancel_len = guard.mrs[c_mr_idx].len().min(guard.mrs[s_mr_idx].len()) as u32;
    let futs: Vec<_> = (0..4)
        .map(|_| unsafe {
            guard.endpoints[canc_c_i].post_write(RdmaWriteReq {
                local_addr: guard.mrs[c_mr_idx].addr(),
                local_lkey: guard.mrs[c_mr_idx].lkey(),
                remote_addr: guard.mrs[s_mr_idx].addr(),
                remote_rkey: guard.mrs[s_mr_idx].rkey(),
                len: cancel_len,
                imm_data: None,
            })
        })
        .collect();
    drop(futs);
    guard.endpoints[canc_c_i].trigger_drain_and_close();
    await_bounded(
        "canc_c_i wait_drained",
        guard.endpoints[canc_c_i].wait_drained(),
    )
    .await?;
    assert!(!guard.endpoints[canc_c_i].is_alive());
    guard.endpoints[canc_s_i].trigger_drain_and_close();
    await_bounded(
        "canc_s_i wait_drained",
        guard.endpoints[canc_s_i].wait_drained(),
    )
    .await?;

    guard.endpoints[c_ep_idx].trigger_drain_and_close();
    guard.endpoints[s_ep_idx].trigger_drain_and_close();
    await_bounded(
        "c_ep_idx wait_drained",
        guard.endpoints[c_ep_idx].wait_drained(),
    )
    .await?;
    await_bounded(
        "s_ep_idx wait_drained",
        guard.endpoints[s_ep_idx].wait_drained(),
    )
    .await?;
    guard.try_deregister_and_disarm()?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp_rma::TcpRmaBackend;
    use std::future::Future;

    #[tokio::test]
    async fn tcp_rma_passes_shared_contract_suite() {
        let client = TcpRmaBackend::loopback("contract-client");
        let server = TcpRmaBackend::loopback("contract-server");
        run_backend_contract_suite(&client, &server)
            .await
            .expect("TcpRmaBackend must satisfy the full RDMA contract suite");
    }

    #[tokio::test]
    async fn dropping_inflight_completion_future_triggers_nonblocking_drain() {
        let client = TcpRmaBackend::loopback("cancel-client");
        let server = TcpRmaBackend::loopback("cancel-server");
        let rail = client.rails()[0].rail_index;
        let (client_ep, server_ep) = connect_pair(&client, &server, rail).await.unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };

        // Delay outbound socket write so the completion future is still Armed when dropped.
        client.fault_hook().set_send_delay_ms(200);
        let fut = unsafe {
            client_ep.post_write(RdmaWriteReq {
                local_addr: c_mr.addr(),
                local_lkey: c_mr.lkey(),
                remote_addr: s_mr.addr(),
                remote_rkey: s_mr.rkey(),
                len: 4096,
                imm_data: None,
            })
        };
        tokio::task::yield_now().await;
        drop(fut);

        tokio::time::timeout(Duration::from_secs(2), client_ep.wait_drained())
            .await
            .expect("cancelled completion future must drain endpoint cleanly");
        assert!(!client_ep.is_alive());
        server_ep.trigger_drain_and_close();
        server_ep.wait_drained().await;
    }

    #[tokio::test]
    async fn injected_qp_fatal_triggers_drain() {
        let client = TcpRmaBackend::loopback("fatal-client");
        let server = TcpRmaBackend::loopback("fatal-server");
        let rail = client.rails()[0].rail_index;
        let (client_ep, server_ep) = connect_pair(&client, &server, rail).await.unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };

        client.fault_hook().inject_next_write_fatal();
        let err = unsafe {
            client_ep.post_write(RdmaWriteReq {
                local_addr: c_mr.addr(),
                local_lkey: c_mr.lkey(),
                remote_addr: s_mr.addr(),
                remote_rkey: s_mr.rkey(),
                len: 4096,
                imm_data: None,
            })
        }
        .await
        .unwrap_err();
        assert!(matches!(err, RdmaError::QpFatal(_)));
        client_ep.wait_drained().await;
        assert!(!client_ep.is_alive());
        server_ep.trigger_drain_and_close();
        server_ep.wait_drained().await;
    }

    #[test]
    fn waiter_table_rejects_oversized_endpoint_without_leaking_slots() {
        use crate::completion::WaiterTable;
        let table = WaiterTable::new(1);
        assert!(matches!(
            table.allocate(1 << 24),
            Err(RdmaError::InvalidToken(_))
        ));
        assert_eq!(table.in_flight_count(), 0);
        let wr_id = table.allocate(0).expect("slot must still be free");
        assert_eq!(table.in_flight_count(), 1);
        table.complete(wr_id, Ok(()));
    }

    #[tokio::test]
    async fn waiter_table_stale_poll_does_not_recycle_active_slot() {
        use crate::completion::WaiterTable;
        let table = WaiterTable::new(1);
        let wr1 = table.allocate(0).unwrap();
        let fut1 = crate::completion::CompletionFuture::pending(table.clone(), wr1, None);
        drop(fut1);
        table.complete(wr1, Err(RdmaError::Cancelled));
        assert_eq!(table.in_flight_count(), 0);

        let wr2 = table.allocate(0).unwrap();
        assert_ne!(wr1, wr2);
        assert_eq!(table.in_flight_count(), 1);

        // Construct a stale handle pointing at wr1 and poll it once; active wr2 must remain intact.
        let mut stale = crate::completion::CompletionFuture::pending(table.clone(), wr1, None);
        let res = std::future::poll_fn(|cx| std::pin::Pin::new(&mut stale).poll(cx)).await;
        assert!(matches!(res, Err(RdmaError::InvalidToken(_))));
        assert_eq!(table.in_flight_count(), 1);

        table.complete(wr2, Ok(()));
        crate::completion::CompletionFuture::pending(table.clone(), wr2, None)
            .await
            .unwrap();
        assert_eq!(table.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn cancelled_recv_imm_does_not_steal_wakeup_from_live_waiter() {
        let client = TcpRmaBackend::loopback("imm-wake-client");
        let server = TcpRmaBackend::loopback("imm-wake-server");
        let rail = client.rails()[0].rail_index;
        let (client_ep, server_ep) = connect_pair(&client, &server, rail).await.unwrap();
        client_ep.post_recv_imm(4).unwrap();

        let mut s_buf = AlignedTestBuf::new(4096);
        let mut c_buf = AlignedTestBuf::new(4096);
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };

        // First receiver times out and drops its future; live second receiver must still wake.
        let timed_out = tokio::time::timeout(Duration::from_millis(20), client_ep.recv_imm()).await;
        assert!(timed_out.is_err());

        let waiter_ep = client_ep.clone();
        let receiver = tokio::spawn(async move { waiter_ep.recv_imm().await });
        tokio::task::yield_now().await;

        unsafe {
            server_ep.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4096,
                imm_data: Some(7),
            })
        }
        .await
        .unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(2), receiver)
            .await
            .expect("live waiter must not stall behind cancelled waiter")
            .unwrap()
            .unwrap();
        assert_eq!(ev.seq_id, 7);
    }

    #[tokio::test]
    async fn rail_affinity_rejects_cross_rail_keys_and_oversized_payloads() {
        use crate::tcp_rma::MAX_TCP_RMA_WRITE_PAYLOAD;
        use std::net::{IpAddr, Ipv4Addr};
        let client = TcpRmaBackend::new(
            "multi-rail-c",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            2,
        );
        let server = TcpRmaBackend::new(
            "multi-rail-s",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            2,
        );
        let (ep1, srv1) = connect_pair(&client, &server, 1).await.unwrap();
        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr_rail0 = unsafe {
            client
                .register_mr(0, c_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };
        let s_mr_rail1 = unsafe {
            server
                .register_mr(1, s_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };

        // Cross-rail local MR use on rail-1 endpoint must fail with InvalidToken.
        let err = unsafe {
            ep1.post_write(RdmaWriteReq {
                local_addr: c_mr_rail0.addr(),
                local_lkey: c_mr_rail0.lkey(),
                remote_addr: s_mr_rail1.addr(),
                remote_rkey: s_mr_rail1.rkey(),
                len: 4096,
                imm_data: None,
            })
        }
        .await
        .unwrap_err();
        assert!(matches!(err, RdmaError::InvalidToken(_)));
        assert!(ep1.is_alive());

        let c_mr_rail1 = unsafe {
            client
                .register_mr(1, c_buf.as_mut_ptr(), 4096, MemKind::HostPinned)
                .unwrap()
        };

        // Oversized transfer fails locally without killing endpoint, even with valid rail-1 MRs.
        let oversized = unsafe {
            ep1.post_write(RdmaWriteReq {
                local_addr: c_mr_rail1.addr(),
                local_lkey: c_mr_rail1.lkey(),
                remote_addr: s_mr_rail1.addr(),
                remote_rkey: s_mr_rail1.rkey(),
                len: (MAX_TCP_RMA_WRITE_PAYLOAD + 1) as u32,
                imm_data: None,
            })
        }
        .await
        .unwrap_err();
        assert!(matches!(oversized, RdmaError::InvalidToken(_)));
        assert!(oversized.to_string().contains("frame limit"));
        assert!(ep1.is_alive());
        drop((ep1, srv1));
    }

    #[tokio::test]
    async fn bidirectional_pipelined_writes_do_not_deadlock() {
        let client = TcpRmaBackend::loopback("bidir-client");
        let server = TcpRmaBackend::loopback("bidir-server");
        let rail = client.rails()[0].rail_index;
        let (ep_a, ep_b) = connect_pair(&client, &server, rail).await.unwrap();

        const CHUNK: usize = 256 * 1024;
        const BATCH: usize = 8;
        let mut src_a = AlignedTestBuf::new(CHUNK);
        let mut dst_b = AlignedTestBuf::new(CHUNK);
        let mut src_b = AlignedTestBuf::new(CHUNK);
        let mut dst_a = AlignedTestBuf::new(CHUNK);
        src_a.fill_range(0..CHUNK, 0x11);
        src_b.fill_range(0..CHUNK, 0x22);

        let mr_src_a = unsafe {
            client
                .register_mr(rail, src_a.as_mut_ptr(), CHUNK, MemKind::HostPinned)
                .unwrap()
        };
        let mr_dst_b = unsafe {
            server
                .register_mr(rail, dst_b.as_mut_ptr(), CHUNK, MemKind::HostPinned)
                .unwrap()
        };
        let mr_src_b = unsafe {
            server
                .register_mr(rail, src_b.as_mut_ptr(), CHUNK, MemKind::HostPinned)
                .unwrap()
        };
        let mr_dst_a = unsafe {
            client
                .register_mr(rail, dst_a.as_mut_ptr(), CHUNK, MemKind::HostPinned)
                .unwrap()
        };

        let mut futs = Vec::new();
        for _ in 0..BATCH {
            futs.push(unsafe {
                ep_a.post_write(RdmaWriteReq {
                    local_addr: mr_src_a.addr(),
                    local_lkey: mr_src_a.lkey(),
                    remote_addr: mr_dst_b.addr(),
                    remote_rkey: mr_dst_b.rkey(),
                    len: CHUNK as u32,
                    imm_data: None,
                })
            });
            futs.push(unsafe {
                ep_b.post_write(RdmaWriteReq {
                    local_addr: mr_src_b.addr(),
                    local_lkey: mr_src_b.lkey(),
                    remote_addr: mr_dst_a.addr(),
                    remote_rkey: mr_dst_a.rkey(),
                    len: CHUNK as u32,
                    imm_data: None,
                })
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            for fut in futs {
                fut.await.unwrap();
            }
        })
        .await
        .expect("bidirectional pipelined writes must complete without deadlock");
    }

    #[tokio::test]
    async fn dropping_last_endpoint_handle_drains_driver_cleanly() {
        let client = TcpRmaBackend::loopback("drop-ep-c");
        let server = TcpRmaBackend::loopback("drop-ep-s");
        let rail = client.rails()[0].rail_index;
        let (ep_a, ep_b) = connect_pair(&client, &server, rail).await.unwrap();
        let trigger_a = ep_a.drain_trigger();
        let _ = trigger_a;
        drop(ep_a);
        // Peer should see socket EOF cleanly and transition out of alive state promptly.
        tokio::time::timeout(Duration::from_secs(2), ep_b.wait_drained())
            .await
            .expect("peer must observe disconnect when last handle drops");
        assert!(!ep_b.is_alive());
    }

    #[test]
    fn waiter_table_rejects_foreign_endpoint_completion_and_poll() {
        use crate::completion::WaiterTable;
        let table = WaiterTable::new(2);
        let wr_ep1 = table.allocate(1).unwrap();
        let wr_ep2 = crate::completion::pack_wr_id(1, 2, 0).unwrap();

        // Foreign endpoint_idx must neither complete nor consume ep1's active slot.
        table.complete(wr_ep2, Ok(()));
        assert_eq!(table.in_flight_count(), 1);

        let mut foreign = crate::completion::CompletionFuture::pending(table.clone(), wr_ep2, None);
        let waker = futures_noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(matches!(
            std::pin::Pin::new(&mut foreign).poll(&mut cx),
            std::task::Poll::Ready(Err(RdmaError::InvalidToken(_)))
        ));
        assert_eq!(table.in_flight_count(), 1);

        table.complete(wr_ep1, Ok(()));
        let mut real = crate::completion::CompletionFuture::pending(table.clone(), wr_ep1, None);
        assert!(matches!(
            std::pin::Pin::new(&mut real).poll(&mut cx),
            std::task::Poll::Ready(Ok(()))
        ));
        assert_eq!(table.in_flight_count(), 0);
    }

    #[test]
    fn handshake_rejects_invalid_mtu_during_encode() {
        let gid = [0u8; 16];
        assert!(matches!(
            VerbsHandshakeBlob::new(0, 0, 1, 2, gid, 12, 0),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let bad = VerbsHandshakeBlob {
            blob_version: crate::handshake::VERBS_BLOB_VERSION,
            active_mtu_enum: 9,
            lid: 0,
            qp_num: 1,
            initial_psn: 2,
            gid,
            rnr_timer_tc: 12,
        };
        assert!(matches!(bad.encode(), Err(RdmaError::HandshakeRejected(_))));
        assert!(matches!(
            VerbsHandshakeBlob::new(crate::handshake::IBV_MTU_4096, 0, 1, 2, gid, 32, 0),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let valid_max_rnr =
            VerbsHandshakeBlob::new(crate::handshake::IBV_MTU_4096, 0, 1, 2, gid, 31, 0).unwrap();
        let enc = valid_max_rnr.encode().unwrap();
        assert_eq!(
            VerbsHandshakeBlob::decode(&enc).unwrap().min_rnr_timer(),
            31
        );
        let bad_rnr = VerbsHandshakeBlob {
            blob_version: crate::handshake::VERBS_BLOB_VERSION,
            active_mtu_enum: crate::handshake::IBV_MTU_4096,
            lid: 0,
            qp_num: 1,
            initial_psn: 2,
            gid,
            rnr_timer_tc: 32,
        };
        assert!(matches!(
            bad_rnr.encode(),
            Err(RdmaError::HandshakeRejected(_))
        ));
        let mut raw_bad_rnr = enc;
        raw_bad_rnr[28] = 32;
        let crc_bad = crc32c::crc32c(&raw_bad_rnr[..32]);
        raw_bad_rnr[32..36].copy_from_slice(&crc_bad.to_le_bytes());
        assert!(matches!(
            VerbsHandshakeBlob::decode(&raw_bad_rnr),
            Err(RdmaError::HandshakeRejected(_))
        ));
    }

    #[test]
    fn waiter_table_retires_after_u16_max_and_abandon_reclaims_slot() {
        use crate::completion::WaiterTable;
        let table = WaiterTable::new(1);
        for expected_gen in 1..=u16::MAX {
            let wr = table.allocate(0).unwrap();
            assert_eq!(unpack_wr_id(wr).0, expected_gen);
            if expected_gen % 2 == 0 {
                table.abandon_allocated(wr);
            } else {
                table.complete(wr, Ok(()));
                let mut fut = crate::completion::CompletionFuture::pending(table.clone(), wr, None);
                let waker = futures_noop_waker();
                let mut cx = std::task::Context::from_waker(&waker);
                assert!(matches!(
                    std::pin::Pin::new(&mut fut).poll(&mut cx),
                    std::task::Poll::Ready(Ok(()))
                ));
            }
            assert_eq!(table.in_flight_count(), 0);
        }
        // Once generation u16::MAX completes, slot retires instead of wrapping back to 1.
        assert!(matches!(table.allocate(0), Err(RdmaError::QpFatal(_))));
    }

    #[test]
    fn separate_backends_generate_distinct_nonces() {
        use crate::handshake::TcpRmaHandshake;
        let a = TcpRmaBackend::loopback("nonce-a");
        let b = TcpRmaBackend::loopback("nonce-b");
        let ep_a = a.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let ep_b = b.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let hs_a = TcpRmaHandshake::decode(ep_a.local_handshake()).unwrap();
        let hs_b = TcpRmaHandshake::decode(ep_b.local_handshake()).unwrap();
        assert_ne!(hs_a.endpoint_nonce, hs_b.endpoint_nonce);
    }

    #[test]
    fn tcp_rma_rejects_unsupported_device_dmabuf() {
        let backend = TcpRmaBackend::loopback("dmabuf-reject");
        let mut buf = AlignedTestBuf::new(4096);
        let res = unsafe {
            backend.register_mr(
                0,
                buf.as_mut_ptr(),
                4096,
                MemKind::DeviceDmabuf { dmabuf_fd: 3 },
            )
        };
        assert!(matches!(res, Err(RdmaError::NoDevice(_))));
    }

    #[tokio::test]
    async fn responder_pairing_with_responder_rejected() {
        let backend_a = TcpRmaBackend::loopback("resp-a");
        let backend_b = TcpRmaBackend::loopback("resp-b");
        let resp_a = backend_a
            .prepare_endpoint(0, EndpointSide::Responder)
            .unwrap();
        let resp_b = backend_b
            .prepare_endpoint(0, EndpointSide::Responder)
            .unwrap();
        let blob_b = resp_b.local_handshake().to_vec();
        let res = resp_a.activate(&blob_b).await;
        assert!(matches!(res, Err(RdmaError::HandshakeRejected(_))));
    }

    #[tokio::test]
    async fn bidirectional_pipelined_rnr_drains_cleanly() {
        let a = TcpRmaBackend::loopback("rnr-pipe-a");
        let b = TcpRmaBackend::loopback("rnr-pipe-b");
        let (ep_a, ep_b) = connect_pair(&a, &b, 0).await.unwrap();
        let mut bufs: Vec<AlignedTestBuf> = (0..4).map(|_| AlignedTestBuf::new(131_072)).collect();
        let mrs: Vec<_> = bufs
            .iter_mut()
            .enumerate()
            .map(|(i, buf)| unsafe {
                (if i < 2 { &a } else { &b })
                    .register_mr(0, buf.as_mut_ptr(), buf.len(), MemKind::HostPinned)
                    .unwrap()
            })
            .collect();
        let mut futs = Vec::new();
        for (ep, src, dst) in [(&ep_a, &mrs[0], &mrs[3]), (&ep_b, &mrs[2], &mrs[1])] {
            for len in [16u32, 131_072u32] {
                futs.push(unsafe {
                    ep.post_write(RdmaWriteReq {
                        local_addr: src.addr(),
                        local_lkey: src.lkey(),
                        remote_addr: dst.addr(),
                        remote_rkey: dst.rkey(),
                        len,
                        imm_data: Some(1),
                    })
                });
            }
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(ep_a.wait_drained(), ep_b.wait_drained());
        })
        .await
        .expect("bidirectional pipelined RNR must drain within bounded window");
        assert!(!ep_a.is_alive() && !ep_b.is_alive());
        for fut in futs {
            let err = fut.await.unwrap_err();
            assert!(!matches!(err, RdmaError::InvalidToken(_)));
        }
    }

    #[tokio::test]
    async fn orphaned_responder_bootstrap_times_out_and_drains() {
        let client = TcpRmaBackend::loopback("timeout-c");
        let server = TcpRmaBackend::loopback("timeout-s");
        server.fault_hook().set_bootstrap_timeout_ms(50);

        let c_pending = client.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let s_pending = server.prepare_endpoint(0, EndpointSide::Responder).unwrap();
        let s_ep = s_pending
            .activate(c_pending.local_handshake())
            .await
            .unwrap();
        drop(c_pending);

        tokio::time::timeout(Duration::from_secs(2), s_ep.wait_drained())
            .await
            .expect("orphaned responder must time out and drain");
        assert!(!s_ep.is_alive());
    }

    #[tokio::test]
    async fn stalled_initiator_bootstrap_times_out() {
        let client = TcpRmaBackend::loopback("init-timeout-c");
        let server = TcpRmaBackend::loopback("init-timeout-s");
        client.fault_hook().set_bootstrap_timeout_ms(50);

        let c_pending = client.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        // Prepare responder listener so TCP connect succeeds into OS backlog, then never activate it.
        let s_pending = server.prepare_endpoint(0, EndpointSide::Responder).unwrap();
        let res = c_pending.activate(s_pending.local_handshake()).await;
        assert!(matches!(res, Err(RdmaError::HandshakeRejected(_))));
        drop(s_pending);
    }

    #[tokio::test]
    async fn reentrant_waker_clone_and_drop_do_not_deadlock_waiter_table() {
        use crate::completion::{CompletionFuture, WaiterTable};
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{RawWaker, RawWakerVTable, Waker};

        struct ReentrantData {
            table: Arc<WaiterTable>,
            on_clone_reenter: AtomicBool,
            on_drop_reenter: AtomicBool,
            cloned: AtomicBool,
            dropped: AtomicBool,
        }
        unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
            let arc = Arc::from_raw(ptr as *const ReentrantData);
            let cloned = arc.clone();
            std::mem::forget(arc);
            if cloned.on_clone_reenter.load(Ordering::Acquire) {
                cloned.table.fail_all_pending(&RdmaError::Cancelled);
            }
            cloned.cloned.store(true, Ordering::Release);
            RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
        }
        unsafe fn wake_by_val(ptr: *const ()) {
            drop_waker(ptr);
        }
        unsafe fn wake_by_ref(_ptr: *const ()) {}
        unsafe fn drop_waker(ptr: *const ()) {
            let arc = Arc::from_raw(ptr as *const ReentrantData);
            if arc.on_drop_reenter.load(Ordering::Acquire) {
                arc.table.fail_all_pending(&RdmaError::Cancelled);
            }
            arc.dropped.store(true, Ordering::Release);
        }
        static VTABLE: RawWakerVTable =
            RawWakerVTable::new(clone_waker, wake_by_val, wake_by_ref, drop_waker);

        let table = WaiterTable::new(1);

        // 1) Re-polling with a new waker drops the old waker outside the slot lock.
        let data1 = Arc::new(ReentrantData {
            table: table.clone(),
            on_clone_reenter: AtomicBool::new(false),
            on_drop_reenter: AtomicBool::new(true),
            cloned: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        });
        let wr_id1 = table.allocate(0).unwrap();
        let mut fut1 = CompletionFuture::pending(table.clone(), wr_id1, None);
        let waker1 = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(data1.clone()) as *const (),
                &VTABLE,
            ))
        };
        let mut cx1 = std::task::Context::from_waker(&waker1);
        assert!(Pin::new(&mut fut1).poll(&mut cx1).is_pending());
        // Keep `waker1` alive so `drop_waker` only fires when `poll(&mut cx2)` drops the old slot waker.
        let noop = futures_noop_waker();
        let mut cx2 = std::task::Context::from_waker(&noop);
        assert!(Pin::new(&mut fut1).poll(&mut cx2).is_pending());
        assert!(data1.dropped.load(Ordering::Acquire));
        assert!(fut1.await.is_err());
        data1.on_drop_reenter.store(false, Ordering::Release);
        drop(waker1);
        assert_eq!(table.in_flight_count(), 0);

        // 2) Dropping a pending CompletionFuture with an armed reentrant waker must not deadlock.
        let data2 = Arc::new(ReentrantData {
            table: table.clone(),
            on_clone_reenter: AtomicBool::new(false),
            on_drop_reenter: AtomicBool::new(true),
            cloned: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        });
        let wr_id2 = table.allocate(0).unwrap();
        let mut fut2 = CompletionFuture::pending(table.clone(), wr_id2, None);
        let waker2 = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(data2.clone()) as *const (),
                &VTABLE,
            ))
        };
        let mut cx3 = std::task::Context::from_waker(&waker2);
        assert!(Pin::new(&mut fut2).poll(&mut cx3).is_pending());
        drop(fut2);
        assert!(data2.dropped.load(Ordering::Acquire));
        data2.on_drop_reenter.store(false, Ordering::Release);
        drop(waker2);
        assert_eq!(table.in_flight_count(), 0);

        // 3) Cloning a reentrant waker during `poll_slot` must occur outside the slot lock.
        let data3 = Arc::new(ReentrantData {
            table: table.clone(),
            on_clone_reenter: AtomicBool::new(true),
            on_drop_reenter: AtomicBool::new(false),
            cloned: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        });
        let wr_id3 = table.allocate(0).unwrap();
        let mut fut3 = CompletionFuture::pending(table.clone(), wr_id3, None);
        let waker3 = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(data3.clone()) as *const (),
                &VTABLE,
            ))
        };
        let mut cx4 = std::task::Context::from_waker(&waker3);
        // `clone_waker` invokes `fail_all_pending`, transitioning the slot to `Completed(Err)`.
        assert!(Pin::new(&mut fut3).poll(&mut cx4).is_ready());
        assert!(data3.cloned.load(Ordering::Acquire));
        drop(waker3);
        assert_eq!(table.in_flight_count(), 0);
    }

    #[tokio::test]
    async fn reentrant_waker_on_recv_imm_does_not_deadlock() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{RawWaker, RawWakerVTable, Waker};

        struct RecvLockWakerData {
            ep: Arc<dyn RdmaEndpoint>,
            on_clone_reenter: AtomicBool,
            on_drop_reenter: AtomicBool,
            cloned: AtomicBool,
            dropped: AtomicBool,
        }
        unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
            let arc = Arc::from_raw(ptr as *const RecvLockWakerData);
            let cloned = arc.clone();
            std::mem::forget(arc);
            if cloned.on_clone_reenter.load(Ordering::Acquire) {
                // Synchronously acquire `recv_imm.lock()` via `post_recv_imm`.
                let _ = cloned.ep.post_recv_imm(1);
            }
            cloned.cloned.store(true, Ordering::Release);
            RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
        }
        unsafe fn wake_by_val(ptr: *const ()) {
            drop_waker(ptr);
        }
        unsafe fn wake_by_ref(_ptr: *const ()) {}
        unsafe fn drop_waker(ptr: *const ()) {
            let arc = Arc::from_raw(ptr as *const RecvLockWakerData);
            if arc.on_drop_reenter.load(Ordering::Acquire) {
                // Synchronously acquire `recv_imm.lock()` via `post_recv_imm`.
                let _ = arc.ep.post_recv_imm(1);
            }
            arc.dropped.store(true, Ordering::Release);
        }
        static VTABLE: RawWakerVTable =
            RawWakerVTable::new(clone_waker, wake_by_val, wake_by_ref, drop_waker);

        let a = TcpRmaBackend::loopback("imm-reenter-a");
        let b = TcpRmaBackend::loopback("imm-reenter-b");
        let (ep_a, ep_b) = connect_pair(&a, &b, 0).await.unwrap();
        let data = Arc::new(RecvLockWakerData {
            ep: ep_a.clone(),
            on_clone_reenter: AtomicBool::new(true),
            on_drop_reenter: AtomicBool::new(true),
            cloned: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        });
        let waker = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(data.clone()) as *const (),
                &VTABLE,
            ))
        };

        // 1) Initial poll triggers `clone_waker` -> `post_recv_imm` (synchronous `recv_imm.lock()`).
        let mut fut = ep_a.recv_imm();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        assert!(data.cloned.load(Ordering::Acquire));

        // 2) Re-poll with a different waker drops the old slot waker outside `recv_imm.lock()`.
        let noop = futures_noop_waker();
        let mut cx2 = std::task::Context::from_waker(&noop);
        assert!(Pin::new(&mut fut).poll(&mut cx2).is_pending());
        assert!(data.dropped.load(Ordering::Acquire));

        // 3) Re-arm with reentrant waker and drop the pending future -> cancels & drops outside lock.
        data.dropped.store(false, Ordering::Release);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        drop(fut);
        assert!(data.dropped.load(Ordering::Acquire));

        data.on_drop_reenter.store(false, Ordering::Release);
        drop(waker);
        ep_a.trigger_drain_and_close();
        ep_a.wait_drained().await;
        ep_b.trigger_drain_and_close();
        ep_b.wait_drained().await;
    }

    #[tokio::test]
    async fn mismatched_rail_index_handshake_rejected() {
        let client = TcpRmaBackend::new(
            "rail-client",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            2,
        );
        let server = TcpRmaBackend::new(
            "rail-server",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            2,
        );
        let c_pending = client.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let s_pending = server.prepare_endpoint(1, EndpointSide::Responder).unwrap();
        let c_blob = c_pending.local_handshake().to_vec();
        let s_blob = s_pending.local_handshake().to_vec();

        assert!(matches!(
            c_pending.activate(&s_blob).await,
            Err(RdmaError::HandshakeRejected(_))
        ));
        assert!(matches!(
            s_pending.activate(&c_blob).await,
            Err(RdmaError::HandshakeRejected(_))
        ));
    }

    #[tokio::test]
    async fn initiator_bootstrap_connect_refused_is_pre_transfer_fallback_eligible() {
        let client = TcpRmaBackend::loopback("refused-c");
        #[cfg(target_os = "linux")]
        let (_reserved_guard, closed_addr) = {
            // Keep an unlistening socket bound so no parallel test can reuse `closed_addr`.
            let reserved = tokio::net::TcpSocket::new_v4().unwrap();
            reserved
                .bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .unwrap();
            let addr = reserved.local_addr().unwrap();
            (Some(reserved), addr)
        };
        #[cfg(not(target_os = "linux"))]
        let (_reserved_guard, closed_addr): (Option<tokio::net::TcpSocket>, SocketAddr) = {
            // On macOS, unlistening bound sockets drop SYNs instead of sending RST, so use
            // reserved privileged port 1 which parallel unprivileged loopback tests cannot bind.
            (None, SocketAddr::from((Ipv4Addr::LOCALHOST, 1)))
        };

        let peer_blob = TcpRmaHandshake {
            listen_addr: closed_addr,
            rail_index: 0,
            endpoint_nonce: 42,
        }
        .encode()
        .unwrap();
        let c_pending = client.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let Err(err) = c_pending.activate(&peer_blob).await else {
            panic!("expected bootstrap connection failure");
        };
        drop(_reserved_guard);
        match &err {
            RdmaError::HandshakeRejected(msg) => {
                assert!(
                    msg.contains("initiator connect failed"),
                    "unexpected connect error message: {msg}"
                );
            }
            other => panic!("expected HandshakeRejected, got {other:?}"),
        }
        assert!(err.is_pre_transfer_fallback_eligible());
        assert!(!err.requires_progress_reconciliation());
    }

    #[tokio::test]
    async fn woken_recv_imm_drop_hands_off_to_remaining_waiter() {
        let client = TcpRmaBackend::loopback("handoff-c");
        let server = TcpRmaBackend::loopback("handoff-s");
        let rail = client.rails()[0].rail_index;
        let (ep_c, ep_s) = connect_pair(&client, &server, rail).await.unwrap();
        ep_c.post_recv_imm(4).unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), c_buf.len(), MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), s_buf.len(), MemKind::HostPinned)
                .unwrap()
        };

        // Register two polled waiters via distinct wakers, drop whichever received the initial
        // wake without consuming the event, and verify the surviving waiter is woken and gets it.
        let mut f_a = ep_c.recv_imm();
        let mut f_b = ep_c.recv_imm();
        let w_a_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let w_b_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct AtomicWaker(Arc<std::sync::atomic::AtomicBool>);
        unsafe fn aw_clone(p: *const ()) -> std::task::RawWaker {
            let arc = Arc::from_raw(p as *const AtomicWaker);
            let c = arc.clone();
            std::mem::forget(arc);
            std::task::RawWaker::new(Arc::into_raw(c) as *const (), &AW_VT)
        }
        unsafe fn aw_wake(p: *const ()) {
            let arc = Arc::from_raw(p as *const AtomicWaker);
            arc.0.store(true, std::sync::atomic::Ordering::Release);
        }
        unsafe fn aw_wake_ref(p: *const ()) {
            let arc = Arc::from_raw(p as *const AtomicWaker);
            arc.0.store(true, std::sync::atomic::Ordering::Release);
            std::mem::forget(arc);
        }
        unsafe fn aw_drop(p: *const ()) {
            drop(Arc::from_raw(p as *const AtomicWaker));
        }
        static AW_VT: std::task::RawWakerVTable =
            std::task::RawWakerVTable::new(aw_clone, aw_wake, aw_wake_ref, aw_drop);

        let w_a = unsafe {
            std::task::Waker::from_raw(std::task::RawWaker::new(
                Arc::into_raw(Arc::new(AtomicWaker(w_a_fired.clone()))) as *const (),
                &AW_VT,
            ))
        };
        let w_b = unsafe {
            std::task::Waker::from_raw(std::task::RawWaker::new(
                Arc::into_raw(Arc::new(AtomicWaker(w_b_fired.clone()))) as *const (),
                &AW_VT,
            ))
        };
        let mut cx_a = std::task::Context::from_waker(&w_a);
        let mut cx_b = std::task::Context::from_waker(&w_b);
        assert!(std::pin::Pin::new(&mut f_a).poll(&mut cx_a).is_pending());
        assert!(std::pin::Pin::new(&mut f_b).poll(&mut cx_b).is_pending());

        unsafe {
            ep_s.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4096,
                imm_data: Some(77),
            })
        }
        .await
        .unwrap();

        let a_woken = w_a_fired.load(std::sync::atomic::Ordering::Acquire);
        let b_woken = w_b_fired.load(std::sync::atomic::Ordering::Acquire);
        // Exactly one waiter is woken per single incoming event.
        assert_ne!(a_woken, b_woken);
        let surviving = if a_woken {
            drop(f_a);
            assert!(w_b_fired.load(std::sync::atomic::Ordering::Acquire));
            f_b
        } else {
            drop(f_b);
            assert!(w_a_fired.load(std::sync::atomic::Ordering::Acquire));
            f_a
        };
        let ev = tokio::time::timeout(Duration::from_secs(2), surviving)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev.seq_id, 77);
        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        ep_c.wait_drained().await;
        ep_s.wait_drained().await;
    }

    #[tokio::test]
    async fn rearming_recv_imm_waiter_does_not_starve_peer_waiters() {
        let client = TcpRmaBackend::loopback("fair-imm-c");
        let server = TcpRmaBackend::loopback("fair-imm-s");
        let rail = client.rails()[0].rail_index;
        let (ep_c, ep_s) = connect_pair(&client, &server, rail).await.unwrap();
        ep_c.post_recv_imm(64).unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), c_buf.len(), MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), s_buf.len(), MemKind::HostPinned)
                .unwrap()
        };

        struct CountWaker(Arc<std::sync::atomic::AtomicUsize>);
        unsafe fn cw_clone(p: *const ()) -> std::task::RawWaker {
            let arc = Arc::from_raw(p as *const CountWaker);
            let c = arc.clone();
            std::mem::forget(arc);
            std::task::RawWaker::new(Arc::into_raw(c) as *const (), &CW_VT)
        }
        unsafe fn cw_wake(p: *const ()) {
            let arc = Arc::from_raw(p as *const CountWaker);
            arc.0.fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        unsafe fn cw_wake_ref(p: *const ()) {
            let arc = Arc::from_raw(p as *const CountWaker);
            arc.0.fetch_add(1, std::sync::atomic::Ordering::Release);
            std::mem::forget(arc);
        }
        unsafe fn cw_drop(p: *const ()) {
            drop(Arc::from_raw(p as *const CountWaker));
        }
        static CW_VT: std::task::RawWakerVTable =
            std::task::RawWakerVTable::new(cw_clone, cw_wake, cw_wake_ref, cw_drop);

        let a_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let b_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let w_a = unsafe {
            std::task::Waker::from_raw(std::task::RawWaker::new(
                Arc::into_raw(Arc::new(CountWaker(a_hits.clone()))) as *const (),
                &CW_VT,
            ))
        };
        let w_b = unsafe {
            std::task::Waker::from_raw(std::task::RawWaker::new(
                Arc::into_raw(Arc::new(CountWaker(b_hits.clone()))) as *const (),
                &CW_VT,
            ))
        };
        let mut cx_a = std::task::Context::from_waker(&w_a);
        let mut cx_b = std::task::Context::from_waker(&w_b);

        let mut fut_a = ep_c.recv_imm();
        let mut fut_b = ep_c.recv_imm();
        assert!(std::pin::Pin::new(&mut fut_a).poll(&mut cx_a).is_pending());
        assert!(std::pin::Pin::new(&mut fut_b).poll(&mut cx_b).is_pending());

        for round in 0..10u32 {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(round),
                })
            }
            .await
            .unwrap();
            // Poll whichever task was woken and immediately rearm it on a fresh `recv_imm()`.
            if round % 2 == 0 {
                assert!(std::pin::Pin::new(&mut fut_a).poll(&mut cx_a).is_ready());
                fut_a = ep_c.recv_imm();
                assert!(std::pin::Pin::new(&mut fut_a).poll(&mut cx_a).is_pending());
            } else {
                assert!(std::pin::Pin::new(&mut fut_b).poll(&mut cx_b).is_ready());
                fut_b = ep_c.recv_imm();
                assert!(std::pin::Pin::new(&mut fut_b).poll(&mut cx_b).is_pending());
            }
        }
        assert_eq!(a_hits.load(std::sync::atomic::Ordering::Acquire), 5);
        assert_eq!(b_hits.load(std::sync::atomic::Ordering::Acquire), 5);

        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        ep_c.wait_drained().await;
        ep_s.wait_drained().await;
    }

    #[tokio::test]
    async fn mixed_large_bidirectional_reads_and_writes_do_not_deadlock() {
        let a = TcpRmaBackend::loopback("mixed-pipe-a");
        let b = TcpRmaBackend::loopback("mixed-pipe-b");
        let rail = a.rails()[0].rail_index;
        let (ep_a, ep_b) = connect_pair(&a, &b, rail).await.unwrap();

        const SZ: usize = 16 * 1024 * 1024;
        const OPS: usize = 6; // 96 MiB > 64 MiB read response budget per side
        let mut buf_a = AlignedTestBuf::new(SZ);
        let mut buf_b = AlignedTestBuf::new(SZ);
        buf_a.fill_range(0..SZ, 0x33);
        buf_b.fill_range(0..SZ, 0x44);

        let mr_a = unsafe {
            a.register_mr(rail, buf_a.as_mut_ptr(), SZ, MemKind::HostPinned)
                .unwrap()
        };
        let mr_b = unsafe {
            b.register_mr(rail, buf_b.as_mut_ptr(), SZ, MemKind::HostPinned)
                .unwrap()
        };

        let mut futs = Vec::with_capacity(OPS * 4);
        for _ in 0..OPS {
            futs.push(unsafe {
                ep_a.post_read(RdmaReadReq {
                    local_addr: mr_a.addr(),
                    local_lkey: mr_a.lkey(),
                    remote_addr: mr_b.addr(),
                    remote_rkey: mr_b.rkey(),
                    len: SZ as u32,
                })
            });
            futs.push(unsafe {
                ep_b.post_read(RdmaReadReq {
                    local_addr: mr_b.addr(),
                    local_lkey: mr_b.lkey(),
                    remote_addr: mr_a.addr(),
                    remote_rkey: mr_a.rkey(),
                    len: SZ as u32,
                })
            });
        }
        for _ in 0..OPS {
            futs.push(unsafe {
                ep_a.post_write(RdmaWriteReq {
                    local_addr: mr_a.addr(),
                    local_lkey: mr_a.lkey(),
                    remote_addr: mr_b.addr(),
                    remote_rkey: mr_b.rkey(),
                    len: SZ as u32,
                    imm_data: None,
                })
            });
            futs.push(unsafe {
                ep_b.post_write(RdmaWriteReq {
                    local_addr: mr_b.addr(),
                    local_lkey: mr_b.lkey(),
                    remote_addr: mr_a.addr(),
                    remote_rkey: mr_a.rkey(),
                    len: SZ as u32,
                    imm_data: None,
                })
            });
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            for fut in futs {
                fut.await.unwrap();
            }
        })
        .await
        .expect("mixed bidirectional 16MiB read/write pipeline must complete without deadlock");

        ep_a.trigger_drain_and_close();
        ep_b.trigger_drain_and_close();
        ep_a.wait_drained().await;
        ep_b.wait_drained().await;
    }

    #[tokio::test]
    async fn new_recv_imm_cannot_steal_notified_event_from_waiting_peer() {
        let client = TcpRmaBackend::loopback("reserve-imm-c");
        let server = TcpRmaBackend::loopback("reserve-imm-s");
        let rail = client.rails()[0].rail_index;
        let (ep_c, ep_s) = connect_pair(&client, &server, rail).await.unwrap();
        ep_c.post_recv_imm(32).unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), c_buf.len(), MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), s_buf.len(), MemKind::HostPinned)
                .unwrap()
        };

        let mut fut_a = ep_c.recv_imm();
        let mut fut_b = ep_c.recv_imm();
        let noop = futures_noop_waker();
        let mut cx = std::task::Context::from_waker(&noop);
        assert!(std::pin::Pin::new(&mut fut_a).poll(&mut cx).is_pending());
        assert!(std::pin::Pin::new(&mut fut_b).poll(&mut cx).is_pending());

        // Deliver two events while both waiters are parked: event 0 -> fut_a, event 1 -> fut_b.
        for seq in [10u32, 20u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }

        // Waiter A consumes event 0, then a brand-new `recv_imm()` polls before Waiter B wakes.
        let ev_a = fut_a.await.unwrap();
        assert_eq!(ev_a.seq_id, 10);
        let mut fut_intruder = ep_c.recv_imm();
        assert!(std::pin::Pin::new(&mut fut_intruder)
            .poll(&mut cx)
            .is_pending());

        // Waiter B must still exclusively receive event 1 (20), not lose it to `fut_intruder`.
        let ev_b = tokio::time::timeout(Duration::from_secs(2), fut_b)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev_b.seq_id, 20);

        // Next arriving event goes to `fut_intruder`.
        unsafe {
            ep_s.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4096,
                imm_data: Some(30),
            })
        }
        .await
        .unwrap();
        let ev_intruder = tokio::time::timeout(Duration::from_secs(2), fut_intruder)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev_intruder.seq_id, 30);

        // Single parked waiter gets event 40 reserved while event 50 enters `unreserved_queue`;
        // a brand-new `recv_imm()` consumes unreserved 50 and leaves reserved 40 for the waiter.
        let mut fut_parked = ep_c.recv_imm();
        assert!(std::pin::Pin::new(&mut fut_parked)
            .poll(&mut cx)
            .is_pending());
        for seq in [40u32, 50u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 50);
        assert_eq!(fut_parked.await.unwrap().seq_id, 40);

        // Handoff reservation must also remain protected from unreserved newcomer polling first.
        let mut h_a = ep_c.recv_imm();
        let h_b = ep_c.recv_imm();
        tokio::pin!(h_b);
        assert!(std::pin::Pin::new(&mut h_a).poll(&mut cx).is_pending());
        assert!(h_b.as_mut().poll(&mut cx).is_pending());
        unsafe {
            ep_s.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4096,
                imm_data: Some(80),
            })
        }
        .await
        .unwrap();
        // Waiter A got 80 and cancelled while h_b was still parked -> h_b inherits 80 via handoff;
        // then arriving 90 enters `unpinned_events` as surplus beyond `handoff_waiters`.
        drop(h_a);
        unsafe {
            ep_s.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4096,
                imm_data: Some(90),
            })
        }
        .await
        .unwrap();
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 90);
        assert_eq!(h_b.await.unwrap().seq_id, 80);

        // Waiters A & B reserve events 60 & 70, then B polls first: each must get its own event.
        let fut_first = ep_c.recv_imm();
        let fut_second = ep_c.recv_imm();
        tokio::pin!(fut_first);
        tokio::pin!(fut_second);
        assert!(fut_first.as_mut().poll(&mut cx).is_pending());
        assert!(fut_second.as_mut().poll(&mut cx).is_pending());
        for seq in [60u32, 70u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        assert_eq!(fut_second.await.unwrap().seq_id, 70);
        assert_eq!(fut_first.await.unwrap().seq_id, 60);

        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        ep_c.wait_drained().await;
        ep_s.wait_drained().await;
    }

    #[tokio::test]
    async fn continuous_peer_reads_do_not_starve_reverse_request() {
        let a = TcpRmaBackend::loopback("burst-starve-a");
        let b = TcpRmaBackend::loopback("burst-starve-b");
        let rail = a.rails()[0].rail_index;
        let (ep_a, ep_b) = connect_pair(&a, &b, rail).await.unwrap();

        let mut buf_a = AlignedTestBuf::new(65_536);
        let mut buf_b = AlignedTestBuf::new(65_536);
        buf_a.fill_range(0..65_536, 0x77);
        buf_b.fill_range(0..65_536, 0x88);
        let mr_a = unsafe {
            a.register_mr(rail, buf_a.as_mut_ptr(), 65_536, MemKind::HostPinned)
                .unwrap()
        };
        let mr_b = unsafe {
            b.register_mr(rail, buf_b.as_mut_ptr(), 65_536, MemKind::HostPinned)
                .unwrap()
        };

        struct OwnedReadBuf {
            mr: Arc<dyn RegisteredMr>,
            _buf: AlignedTestBuf,
        }
        let owner_a = Arc::new(OwnedReadBuf {
            mr: mr_a,
            _buf: buf_a,
        });
        let owner_b = Arc::new(OwnedReadBuf {
            mr: mr_b,
            _buf: buf_b,
        });

        // Sustain a continuous pipeline of 16 in-flight reads from `ep_b` so `ep_a`'s
        // `resp_rx` stays actively populated while `ep_a` issues a reverse read.
        let stop_feed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_clone = stop_feed.clone();
        let active_backlog = Arc::new(tokio::sync::Notify::new());
        let backlog_notify = active_backlog.clone();
        let ep_b_feed = ep_b.clone();
        let owner_a_feed = owner_a.clone();
        let owner_b_feed = owner_b.clone();
        let feed_handle = tokio::spawn(async move {
            let mut pipeline = std::collections::VecDeque::with_capacity(16);
            for _ in 0..16 {
                pipeline.push_back(unsafe {
                    ep_b_feed.post_read(RdmaReadReq {
                        local_addr: owner_b_feed.mr.addr(),
                        local_lkey: owner_b_feed.mr.lkey(),
                        remote_addr: owner_a_feed.mr.addr(),
                        remote_rkey: owner_a_feed.mr.rkey(),
                        len: 4096,
                    })
                });
            }
            let mut completed = 0usize;
            while !stop_clone.load(std::sync::atomic::Ordering::Acquire) {
                if let Some(fut) = pipeline.pop_front() {
                    if fut.await.is_err() {
                        break;
                    }
                    completed += 1;
                    if completed == 16 {
                        backlog_notify.notify_one();
                    }
                    pipeline.push_back(unsafe {
                        ep_b_feed.post_read(RdmaReadReq {
                            local_addr: owner_b_feed.mr.addr(),
                            local_lkey: owner_b_feed.mr.lkey(),
                            remote_addr: owner_a_feed.mr.addr(),
                            remote_rkey: owner_a_feed.mr.rkey(),
                            len: 4096,
                        })
                    });
                }
            }
            while let Some(fut) = pipeline.pop_front() {
                let _ = fut.await;
            }
        });

        let warmup_res =
            tokio::time::timeout(Duration::from_secs(5), active_backlog.notified()).await;
        let rev_res = if warmup_res.is_ok() {
            let rev = unsafe {
                ep_a.post_read(RdmaReadReq {
                    local_addr: owner_a.mr.addr() + 4096,
                    local_lkey: owner_a.mr.lkey(),
                    remote_addr: owner_b.mr.addr() + 4096,
                    remote_rkey: owner_b.mr.rkey(),
                    len: 4096,
                })
            };
            Some(tokio::time::timeout(Duration::from_secs(5), rev).await)
        } else {
            None
        };

        // Trigger both drains BEFORE awaiting `feed_handle` so a stalled read pipeline wakes
        // immediately rather than hanging on `fut.await`, then bound cleanup waits.
        stop_feed.store(true, std::sync::atomic::Ordering::Release);
        ep_a.trigger_drain_and_close();
        ep_b.trigger_drain_and_close();
        tokio::time::timeout(Duration::from_secs(5), ep_a.wait_drained())
            .await
            .expect("ep_a wait_drained must finish within bounded window");
        tokio::time::timeout(Duration::from_secs(5), ep_b.wait_drained())
            .await
            .expect("ep_b wait_drained must finish within bounded window");
        tokio::time::timeout(Duration::from_secs(5), feed_handle)
            .await
            .expect("feeder task must exit promptly after endpoint drain")
            .unwrap();

        warmup_res.expect("peer read backlog must warm up");
        rev_res
            .unwrap()
            .expect("reverse request must complete while peer read responses are still streaming")
            .unwrap();
        drop(owner_a);
        drop(owner_b);
    }

    #[tokio::test]
    async fn immediate_fence_makes_payload_visible_before_sender_completion() {
        let client = TcpRmaBackend::loopback("fence-c");
        let server = TcpRmaBackend::loopback("fence-s");
        client.fault_hook().set_ack_delay_ms(200);
        let rail = client.rails()[0].rail_index;
        let (ep_c, ep_s) = connect_pair(&client, &server, rail).await.unwrap();
        ep_c.post_recv_imm(4).unwrap();

        let mut c_buf = AlignedTestBuf::new(8192);
        let mut s_buf = AlignedTestBuf::new(8192);
        c_buf.fill_range(4429..8192, 0xCC);
        for idx in 0..4429 {
            s_buf.write_byte(idx, (idx % 251) as u8);
        }
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), c_buf.len(), MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), s_buf.len(), MemKind::HostPinned)
                .unwrap()
        };

        let mut send_fut = unsafe {
            ep_s.post_write(RdmaWriteReq {
                local_addr: s_mr.addr(),
                local_lkey: s_mr.lkey(),
                remote_addr: c_mr.addr(),
                remote_rkey: c_mr.rkey(),
                len: 4429,
                imm_data: Some(88),
            })
        };
        let noop = futures_noop_waker();
        let mut cx = std::task::Context::from_waker(&noop);
        assert!(std::pin::Pin::new(&mut send_fut).poll(&mut cx).is_pending());

        // Receiver sees `imm` + full data visibility while sender's ACK is still delayed in flight.
        let imm = tokio::time::timeout(Duration::from_secs(2), ep_c.recv_imm())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(imm.seq_id, 88);
        assert_eq!(c_buf.read_range(0..4429), s_buf.read_range(0..4429));
        assert!(c_buf.read_range(4429..8192).iter().all(|&b| b == 0xCC));
        assert!(std::pin::Pin::new(&mut send_fut).poll(&mut cx).is_pending());

        send_fut.await.unwrap();
        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        ep_c.wait_drained().await;
        ep_s.wait_drained().await;
    }

    #[tokio::test]
    async fn cancelled_reserved_recv_imm_preserves_arrival_order() {
        let client = TcpRmaBackend::loopback("order-imm-c");
        let server = TcpRmaBackend::loopback("order-imm-s");
        let rail = client.rails()[0].rail_index;
        let (ep_c, ep_s) = connect_pair(&client, &server, rail).await.unwrap();
        ep_c.post_recv_imm(16).unwrap();

        let mut c_buf = AlignedTestBuf::new(4096);
        let mut s_buf = AlignedTestBuf::new(4096);
        let c_mr = unsafe {
            client
                .register_mr(rail, c_buf.as_mut_ptr(), c_buf.len(), MemKind::HostPinned)
                .unwrap()
        };
        let s_mr = unsafe {
            server
                .register_mr(rail, s_buf.as_mut_ptr(), s_buf.len(), MemKind::HostPinned)
                .unwrap()
        };

        let noop = futures_noop_waker();
        let mut cx = std::task::Context::from_waker(&noop);

        // Case 1: Single parked waiter gets event 10 reserved, then event 20 goes to `imm_queue`.
        // Dropping the waiter must return 10 ahead of 20.
        let mut f1 = ep_c.recv_imm();
        assert!(std::pin::Pin::new(&mut f1).poll(&mut cx).is_pending());
        for seq in [10u32, 20u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        drop(f1);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 10);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 20);

        // Case 2: Multiple parked waiters reserve events (100, 200, 300) and cancel out-of-order.
        let mut fa = ep_c.recv_imm();
        let mut fb = ep_c.recv_imm();
        let mut fc = ep_c.recv_imm();
        assert!(std::pin::Pin::new(&mut fa).poll(&mut cx).is_pending());
        assert!(std::pin::Pin::new(&mut fb).poll(&mut cx).is_pending());
        assert!(std::pin::Pin::new(&mut fc).poll(&mut cx).is_pending());
        for seq in [100u32, 200u32, 300u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        drop(fb);
        drop(fc);
        drop(fa);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 100);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 200);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 300);

        // Case 3: Four parked waiters A..D; A & B reserve events 1000 and 2000; dropping B then A
        // must wake C & D and deliver [1000, 2000] in exact arrival order.
        let mut wa = ep_c.recv_imm();
        let mut wb = ep_c.recv_imm();
        let wc = ep_c.recv_imm();
        let wd = ep_c.recv_imm();
        tokio::pin!(wc);
        tokio::pin!(wd);
        assert!(std::pin::Pin::new(&mut wa).poll(&mut cx).is_pending());
        assert!(std::pin::Pin::new(&mut wb).poll(&mut cx).is_pending());
        assert!(wc.as_mut().poll(&mut cx).is_pending());
        assert!(wd.as_mut().poll(&mut cx).is_pending());
        for seq in [1000u32, 2000u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        drop(wb);
        drop(wa);
        let first = tokio::time::timeout(Duration::from_secs(2), wc)
            .await
            .unwrap()
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(2), wd)
            .await
            .unwrap()
            .unwrap();
        assert_eq!([first.seq_id, second.seq_id], [1000, 2000]);

        // Case 4: Waiters A, B, C parked; 3000 & 4000 reserve A & B (`pinned`); cancelling A hands
        // off 3000 to C without disturbing B's pinned reservation 4000.
        let mut p_a = ep_c.recv_imm();
        let p_b = ep_c.recv_imm();
        let p_c = ep_c.recv_imm();
        tokio::pin!(p_b);
        tokio::pin!(p_c);
        assert!(std::pin::Pin::new(&mut p_a).poll(&mut cx).is_pending());
        assert!(p_b.as_mut().poll(&mut cx).is_pending());
        assert!(p_c.as_mut().poll(&mut cx).is_pending());
        for seq in [3000u32, 4000u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        drop(p_a);
        assert_eq!(p_b.await.unwrap().seq_id, 4000);
        assert_eq!(p_c.await.unwrap().seq_id, 3000);

        // Case 5: Three parked waiters A, B, C; 5000 & 6000 reserve A & B; dropping B then A
        // hands 5000 to C and keeps 6000 in `unpinned_events` for the next receiver.
        let mut q_a = ep_c.recv_imm();
        let mut q_b = ep_c.recv_imm();
        let q_c = ep_c.recv_imm();
        tokio::pin!(q_c);
        assert!(std::pin::Pin::new(&mut q_a).poll(&mut cx).is_pending());
        assert!(std::pin::Pin::new(&mut q_b).poll(&mut cx).is_pending());
        assert!(q_c.as_mut().poll(&mut cx).is_pending());
        for seq in [5000u32, 6000u32] {
            unsafe {
                ep_s.post_write(RdmaWriteReq {
                    local_addr: s_mr.addr(),
                    local_lkey: s_mr.lkey(),
                    remote_addr: c_mr.addr(),
                    remote_rkey: c_mr.rkey(),
                    len: 4096,
                    imm_data: Some(seq),
                })
            }
            .await
            .unwrap();
        }
        drop(q_b);
        drop(q_a);
        assert_eq!(q_c.await.unwrap().seq_id, 5000);
        assert_eq!(ep_c.recv_imm().await.unwrap().seq_id, 6000);

        ep_c.trigger_drain_and_close();
        ep_s.trigger_drain_and_close();
        ep_c.wait_drained().await;
        ep_s.wait_drained().await;
    }

    #[tokio::test]
    async fn initiator_bind_ip_mismatch_is_not_ignored() {
        use std::net::{IpAddr, Ipv6Addr};
        let client = TcpRmaBackend::new(
            "v6-client",
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            1,
        );
        let server = TcpRmaBackend::loopback("v4-server");
        let c_pending = client.prepare_endpoint(0, EndpointSide::Initiator).unwrap();
        let s_pending = server.prepare_endpoint(0, EndpointSide::Responder).unwrap();
        let s_blob = s_pending.local_handshake().to_vec();
        let res = c_pending.activate(&s_blob).await;
        assert!(matches!(res, Err(RdmaError::HandshakeRejected(_))));
        drop(s_pending);
    }

    #[test]
    fn reentrant_error_display_and_drop_do_not_deadlock_waiter_table() {
        use crate::completion::{CompletionFuture, WaiterTable};
        use std::fmt;
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Debug)]
        struct WithReentrantDrop {
            table: Arc<WaiterTable>,
            dropped: Arc<AtomicBool>,
        }
        impl fmt::Display for WithReentrantDrop {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "reentrant drop err")
            }
        }
        impl std::error::Error for WithReentrantDrop {}
        impl Drop for WithReentrantDrop {
            fn drop(&mut self) {
                self.table.fail_all_pending(&RdmaError::Cancelled);
                self.dropped.store(true, Ordering::Release);
            }
        }

        #[derive(Debug)]
        struct WithReentrantDisplay {
            table: Arc<WaiterTable>,
            formatted: Arc<AtomicBool>,
        }
        impl fmt::Display for WithReentrantDisplay {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.table.fail_all_pending(&RdmaError::Cancelled);
                self.formatted.store(true, Ordering::Release);
                write!(f, "reentrant display err")
            }
        }
        impl std::error::Error for WithReentrantDisplay {}

        // 1) Dropping an unpolled completed future whose error Drop reenters `WaiterTable`.
        let table1 = WaiterTable::new(1);
        let id1 = table1.allocate(1).unwrap();
        let fut1 = CompletionFuture::pending(table1.clone(), id1, None);
        let dropped = Arc::new(AtomicBool::new(false));
        table1.complete(
            id1,
            Err(RdmaError::Io(std::io::Error::other(WithReentrantDrop {
                table: table1.clone(),
                dropped: dropped.clone(),
            }))),
        );
        drop(fut1);
        assert!(dropped.load(Ordering::Acquire));
        assert_eq!(table1.in_flight_count(), 0);

        // 2) Failing all pending waiters with an error whose Display impl reenters `WaiterTable`.
        let table2 = WaiterTable::new(1);
        let id2 = table2.allocate(1).unwrap();
        let fut2 = CompletionFuture::pending(table2.clone(), id2, None);
        let formatted = Arc::new(AtomicBool::new(false));
        table2.fail_all_pending(&RdmaError::Io(std::io::Error::other(
            WithReentrantDisplay {
                table: table2.clone(),
                formatted: formatted.clone(),
            },
        )));
        assert!(formatted.load(Ordering::Acquire));
        drop(fut2);
        assert_eq!(table2.in_flight_count(), 0);

        // 3) Abandoning an allocated slot after `fail_all_pending` transitioned it to `Completed`
        // must still reclaim the slot cleanly and drop the stored error outside locks.
        let table3 = WaiterTable::new(1);
        let id3 = table3.allocate(1).unwrap();
        table3.fail_all_pending(&RdmaError::Cancelled);
        table3.abandon_allocated(id3);
        assert_eq!(table3.in_flight_count(), 0);
        assert!(table3.allocate(1).is_ok());
    }

    #[tokio::test]
    async fn duplicate_completion_future_claim_is_rejected_without_lost_wakeup() {
        use crate::completion::{CompletionFuture, WaiterTable};
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{RawWaker, RawWakerVTable, Waker};

        struct FlagWaker(Arc<AtomicBool>);
        unsafe fn clone(p: *const ()) -> RawWaker {
            let arc = Arc::from_raw(p as *const FlagWaker);
            let cloned = arc.clone();
            std::mem::forget(arc);
            RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
        }
        unsafe fn wake(p: *const ()) {
            let arc = Arc::from_raw(p as *const FlagWaker);
            arc.0.store(true, Ordering::Release);
        }
        unsafe fn wake_by_ref(p: *const ()) {
            let arc = Arc::from_raw(p as *const FlagWaker);
            arc.0.store(true, Ordering::Release);
            std::mem::forget(arc);
        }
        unsafe fn drop_waker(p: *const ()) {
            drop(Arc::from_raw(p as *const FlagWaker));
        }
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

        let table = WaiterTable::new(1);
        let id = table.allocate(1).unwrap();
        let w1_fired = Arc::new(AtomicBool::new(false));
        let w2_fired = Arc::new(AtomicBool::new(false));
        let w1 = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(Arc::new(FlagWaker(w1_fired.clone()))) as *const (),
                &VTABLE,
            ))
        };
        let w2 = unsafe {
            Waker::from_raw(RawWaker::new(
                Arc::into_raw(Arc::new(FlagWaker(w2_fired.clone()))) as *const (),
                &VTABLE,
            ))
        };

        let mut fut1 = CompletionFuture::pending(table.clone(), id, None);
        let mut fut2 = CompletionFuture::pending(table.clone(), id, None);

        let mut cx1 = std::task::Context::from_waker(&w1);
        let mut cx2 = std::task::Context::from_waker(&w2);
        assert!(Pin::new(&mut fut1).poll(&mut cx1).is_pending());
        // Duplicate claim must return Ready(Err(InvalidToken)) immediately without overwriting w1.
        assert!(matches!(
            Pin::new(&mut fut2).poll(&mut cx2),
            std::task::Poll::Ready(Err(RdmaError::InvalidToken(_)))
        ));
        drop(fut2);

        table.complete(id, Ok(()));
        assert!(w1_fired.load(Ordering::Acquire));
        assert!(!w2_fired.load(Ordering::Acquire));
        fut1.await.unwrap();
        assert_eq!(table.in_flight_count(), 0);
    }

    fn futures_noop_waker() -> std::task::Waker {
        use std::task::{RawWaker, RawWakerVTable, Waker};
        unsafe fn clone(p: *const ()) -> RawWaker {
            RawWaker::new(p, &VTABLE)
        }
        unsafe fn noop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        // SAFETY: no-op vtable with null pointer.
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }
}
