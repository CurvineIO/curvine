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

//! Core RDMA backend, endpoint, and handshake preparation traits without `#[async_trait]`
//! overhead on the data-plane hot path.

use crate::completion::{CompletionFuture, DrainTrigger};
use crate::cq_reactor::CqReactorStats;
use crate::error::RdmaResult;
use crate::types::{
    BackendKind, BackendProbeReport, ImmEvent, MemKind, RailInfo, RdmaReadReq, RdmaWriteReq,
    RegisteredMr,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// Heap-boxed future used exclusively for cold control-plane connection transitions.
pub type ControlFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Role of a prepared endpoint participating in two-sided ORPC handshake exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointSide {
    /// Initiator side (e.g. Client connecting during `RdmaBootstrap`).
    Initiator,
    /// Responder side (e.g. Worker accepting during `RdmaBootstrap`).
    Responder,
}

/// Helper supertrait allowing object-safe `dyn RdmaEndpoint` helper futures without `#[async_trait]`.
pub trait AsDynEndpoint {
    fn as_dyn_endpoint(&self) -> &dyn RdmaEndpoint;
}

impl<T: RdmaEndpoint> AsDynEndpoint for T {
    fn as_dyn_endpoint(&self) -> &dyn RdmaEndpoint {
        self
    }
}

/// Zero-allocation, cancellation-safe future polling `RdmaEndpoint::poll_recv_imm_waiter`.
pub struct RecvImmFuture<'a> {
    endpoint: &'a dyn RdmaEndpoint,
    waiter_id: Option<u64>,
    completed: bool,
}

impl<'a> RecvImmFuture<'a> {
    pub fn new(endpoint: &'a dyn RdmaEndpoint) -> Self {
        Self {
            endpoint,
            waiter_id: None,
            completed: false,
        }
    }
}

impl Future for RecvImmFuture<'_> {
    type Output = RdmaResult<ImmEvent>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.endpoint.poll_recv_imm_waiter(&mut this.waiter_id, cx) {
            Poll::Ready(res) => {
                this.completed = true;
                this.waiter_id = None;
                Poll::Ready(res)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for RecvImmFuture<'_> {
    fn drop(&mut self) {
        if !self.completed {
            if let Some(id) = self.waiter_id.take() {
                self.endpoint.cancel_recv_imm_waiter(id);
            }
        }
    }
}

/// Zero-allocation, cancellation-safe future awaiting completion of `trigger_drain_and_close()`.
pub struct DrainFuture<'a> {
    endpoint: &'a dyn RdmaEndpoint,
    waiter_id: Option<u64>,
    completed: bool,
}

impl<'a> DrainFuture<'a> {
    pub fn new(endpoint: &'a dyn RdmaEndpoint) -> Self {
        Self {
            endpoint,
            waiter_id: None,
            completed: false,
        }
    }
}

impl Future for DrainFuture<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.endpoint.poll_drained_waiter(&mut this.waiter_id, cx) {
            Poll::Ready(()) => {
                this.completed = true;
                this.waiter_id = None;
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for DrainFuture<'_> {
    fn drop(&mut self) {
        if !self.completed {
            if let Some(id) = self.waiter_id.take() {
                self.endpoint.cancel_drained_waiter(id);
            }
        }
    }
}

/// Active RDMA point-to-point transport endpoint (RC QP or TCP RMA pair).
///
/// Data-plane submission (`post_write`, `post_read`, `post_recv_imm`) is synchronous and
/// non-blocking without `#[async_trait]`.
///
/// # Safety
/// Implementations uphold hardware DMA lifetime invariants required by `MrPool`:
/// - `post_read` / `post_write` completions must not resolve `Ok(())` until all NIC or
///   simulated memory reads and writes targeting both local and remote registered buffers for
///   that request have ceased (and been flushed to destination visibility before resolving).
/// - `post_read` / `post_write` failures where `err.is_pre_submission_quiescent()` guarantees zero
///   local or remote DMA/simulated memory access was started or remains active when resolved.
/// - `poll_drained_waiter` must not resolve `Poll::Ready(())` after `trigger_drain_and_close()`
///   until every in-flight or aborted local DMA/simulated memory access executed by or through
///   this endpoint (including outbound reads/writes on local buffers and inbound peer RMA
///   operations targeting local buffers received before close) has stopped accessing MR memory.
///   Remote peer buffers remain protected independently by peer-side ownership and peer endpoint
///   drain.
/// - Backends must enforce remote `rkey`/bounds validation (via NIC PD/rkey validation or
///   transport registry bounds checks). Out-of-bounds or mismatched-key requests must never
///   succeed and must never read/write memory outside authorized registered ranges (note:
///   packetized hardware RNICs validate each MTU packet individually and may commit leading
///   in-bounds packets before rejecting an overflowing trailing packet with `QpFatal`).
pub unsafe trait RdmaEndpoint: AsDynEndpoint + Send + Sync {
    fn id(&self) -> u64;
    fn endpoint_idx(&self) -> u32;
    fn rail_index(&self) -> u32;
    fn generation_tag(&self) -> u16;
    fn is_alive(&self) -> bool;
    fn local_handshake(&self) -> &[u8];

    /// Submits a raw one-sided RDMA WRITE (chained with `0B SEND_WITH_IMM` when `imm_data` is set).
    ///
    /// # Safety
    /// Caller must guarantee:
    /// - `[req.local_addr .. req.local_addr + req.len)` remains valid, initialized for source
    ///   reads, free of conflicting CPU/DMA aliases, and bound to active local checkout ownership
    ///   until the returned `CompletionFuture` resolves (cleanly or with an error satisfying
    ///   `err.is_pre_submission_quiescent()`) or **this** endpoint completes drain.
    /// - Either `(req.remote_addr .. req.remote_addr + req.len, req.remote_rkey)` refers to a
    ///   valid peer-registered MR slice free of conflicting aliases and kept bound to independent
    ///   peer-side checkout ownership until the `CompletionFuture` resolves cleanly (or returns
    ///   `err.is_pre_submission_quiescent()`) or the **peer** endpoint completes drain; OR (for
    ///   explicit invalid-token/out-of-bounds negative tests) the target range must not alias any
    ///   valid slice lacking peer access authorization, relying on backend remote validation.
    unsafe fn post_write(&self, req: RdmaWriteReq) -> CompletionFuture;

    /// Submits a raw one-sided RDMA READ.
    ///
    /// # Safety
    /// Caller must guarantee:
    /// - `[req.local_addr .. req.local_addr + req.len)` remains valid, free of conflicting CPU/DMA
    ///   aliases, and bound to active local checkout ownership until the returned `CompletionFuture`
    ///   resolves (cleanly or with `err.is_pre_submission_quiescent()`) or **this** endpoint
    ///   completes drain.
    /// - Either `(req.remote_addr .. req.remote_addr + req.len, req.remote_rkey)` refers to an
    ///   initialized peer-registered MR slice free of conflicting aliases and kept bound to
    ///   independent peer-side checkout ownership until the `CompletionFuture` resolves cleanly (or
    ///   returns `err.is_pre_submission_quiescent()`) or the **peer** endpoint completes drain; OR
    ///   (for explicit invalid-token/out-of-bounds negative tests) the target range must not alias
    ///   any valid slice lacking peer read authorization, relying on backend remote validation.
    unsafe fn post_read(&self, req: RdmaReadReq) -> CompletionFuture;

    /// Pre-posts `count` receive slots/WQEs for incoming `0B SEND_WITH_IMM` completions.
    fn post_recv_imm(&self, count: usize) -> RdmaResult<()>;

    /// Polls for the next received `ImmEvent`, associating registration with `waiter_id`.
    fn poll_recv_imm_waiter(
        &self,
        waiter_id: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<RdmaResult<ImmEvent>>;

    /// Unregisters a cancelled `recv_imm` waiter token.
    fn cancel_recv_imm_waiter(&self, waiter_id: u64);

    /// Returns an unboxed `RecvImmFuture` awaiting the next received `ImmEvent` without
    /// `Box::pin` future trait-object heap allocation (works on `dyn RdmaEndpoint`).
    ///
    /// Single-waiter polling avoids dynamic allocation; backends may dynamically expand auxiliary
    /// overflow state when multiple concurrent receivers poll simultaneously.
    fn recv_imm(&self) -> RecvImmFuture<'_> {
        RecvImmFuture::new(self.as_dyn_endpoint())
    }

    /// Triggers non-blocking error transition and drains all pending operations.
    fn trigger_drain_and_close(&self);

    /// Polls until all pending work requests have completed or been drained.
    fn poll_drained_waiter(&self, waiter_id: &mut Option<u64>, cx: &mut Context<'_>) -> Poll<()>;

    /// Unregisters a cancelled drain waiter token.
    fn cancel_drained_waiter(&self, waiter_id: u64);

    /// Returns an unboxed `DrainFuture` awaiting endpoint drain without blocking an OS thread
    /// or `Box::pin` future trait-object allocation (works on `dyn RdmaEndpoint`).
    fn wait_drained(&self) -> DrainFuture<'_> {
        DrainFuture::new(self.as_dyn_endpoint())
    }

    /// Returns a non-blocking drain trigger suitable for `MrSliceOwner::drop`.
    fn drain_trigger(&self) -> Arc<dyn DrainTrigger>;
}

/// Prepared endpoint holding local handshake parameters prior to receiving the peer's blob.
pub trait RdmaPendingEndpoint: Send {
    fn rail_index(&self) -> u32;
    fn local_handshake(&self) -> &[u8];

    /// Transitions this prepared endpoint to active RTS state using `peer_handshake`.
    fn activate(
        self: Box<Self>,
        peer_handshake: &[u8],
    ) -> ControlFuture<'static, RdmaResult<Arc<dyn RdmaEndpoint>>>;
}

/// Hardware or simulated RDMA backend provider (`verbs`, `libfabric`, or `tcp-rma`).
pub trait RdmaBackend: Send + Sync {
    fn kind(&self) -> BackendKind;
    fn name(&self) -> &str;
    fn rails(&self) -> &[RailInfo];
    fn probe(&self) -> RdmaResult<BackendProbeReport>;

    /// Optional cumulative CQ reactor statistics for Prometheus observability.
    fn cq_stats(&self) -> Option<CqReactorStats> {
        None
    }

    /// Registers a memory region on `rail_index`.
    ///
    /// # Safety
    /// - Caller must guarantee `[addr, addr + len)` remains valid, allocated, and unfreed until
    ///   checked deregistration succeeds (`RegisteredMr::try_deregister() -> Ok(())` or handle drop
    ///   where hardware teardown confirmed cleanly) and all active DMA or host-simulated accesses
    ///   targeting this MR have completed; if `try_deregister()` returns `Err`, the caller must
    ///   retain the backing allocation fail-closed rather than unmapping/freeing it.
    /// - Caller must ensure every subrange read by RDMA or host-simulated transfers (including
    ///   local source slices passed to `post_write` and remote slices exposed to a peer's
    ///   `post_read`) is initialized prior to starting or exposing those reads, so host-side
    ///   simulations constructing `&[u8]` slices never observe uninitialized memory.
    /// - Virtually aliased mappings of the same underlying physical or shared-memory pages within
    ///   one process (e.g., multiple `mmap` views over one `shm_fd` / `memfd`) MUST be registered
    ///   with `MemKind::HostShm { .. }`, not `MemKind::HostPinned`, so host-simulated transports
    ///   can serialize concurrent accesses across virtual aliases.
    /// - Caller must synchronize any concurrent host CPU writes/reads against concurrent RDMA
    ///   transfers targeting the same byte range.
    unsafe fn register_mr(
        &self,
        rail_index: u32,
        addr: *mut u8,
        len: usize,
        mem_kind: MemKind,
    ) -> RdmaResult<Arc<dyn RegisteredMr>>;

    /// Allocates local endpoint resources and produces a handshake blob for `RdmaBootstrap`.
    fn prepare_endpoint(
        &self,
        rail_index: u32,
        side: EndpointSide,
    ) -> RdmaResult<Box<dyn RdmaPendingEndpoint>>;
}
