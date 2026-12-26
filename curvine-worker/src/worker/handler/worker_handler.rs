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

use crate::worker::block::BlockStore;
use crate::worker::handler::BlockHandler;
use crate::worker::rdma::{RdmaConnState, RdmaWorkerPlane};
use crate::worker::replication::worker_replication_handler::WorkerReplicationHandler;
use crate::worker::task::TaskManager;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_model::{
    CompatibilityPolicy, CompatibilityVerdict, TransferKind, TransferTaskInfo, TransferTaskResult,
};
use curvine_proto::*;
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::{Builder, Message, RequestStatus, ResponseStatus};
use curvine_runtime::common::SerdeUtils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::FastMutex;
use log::info;
use std::sync::Arc;

/// Connection-level peer metadata for a data connection, resolved exactly once
/// from the first data-plane open frame.
#[derive(Clone, Debug, PartialEq)]
pub enum ConnectionPeer {
    /// No data-plane open frame inspected yet.
    Unknown,
    /// The client never reported component info (legacy/unknown peer).
    Legacy,
    /// The client's structured component info, recorded from the first
    /// data-plane open frame that carried it.
    Known(ComponentInfoProto),
}

impl ConnectionPeer {
    /// Whether the peer declared the given capability. Allocation-free, so it
    /// is safe on a hot path; `Unknown`/`Legacy` peers declare nothing.
    pub fn declares_capability(&self, feature: &str) -> bool {
        match self {
            ConnectionPeer::Known(info) => info.capabilities.iter().any(|c| c == feature),
            ConnectionPeer::Unknown | ConnectionPeer::Legacy => false,
        }
    }
}

pub struct WorkerHandler {
    pub store: BlockStore,
    pub handler: Arc<FastMutex<Option<(i64, BlockHandler)>>>,
    pub task_manager: Arc<TaskManager>,
    pub rt: Arc<Runtime>,
    pub replication_handler: WorkerReplicationHandler,
    /// Connection-level peer metadata, resolved once from the first data-plane
    /// open frame on this connection. After resolution (Known or Legacy) the
    /// worker stops parsing headers for peer metadata, so at most one frame
    /// per connection pays the decode cost — the business handlers decode the
    /// same headers anyway. The worker only records the version here (T9);
    /// protocol negotiation on top of it happens in the client-worker
    /// compatibility layer (T10).
    pub connection_peer: FastMutex<ConnectionPeer>,
    /// Compatibility policy applied to client peers on data this connection.
    /// Built once per worker from `worker.compatibility` config and shared
    /// with every per-connection handler through an `Arc` (no per-connection
    /// deep copy); diagnose by default so old clients are never rejected
    /// without explicit configuration.
    pub compatibility_policy: Arc<CompatibilityPolicy>,
    pub client_addr: String,
    pub rdma_plane: Option<Arc<RdmaWorkerPlane>>,
    pub rdma_conn: Arc<FastMutex<Option<Arc<RdmaConnState>>>>,
}

impl MessageHandler for WorkerHandler {
    type Error = FsError;

    fn is_sync(&self, msg: &Message) -> bool {
        if self.rdma_plane.is_none() || msg.request_status() != RequestStatus::Running {
            return true;
        }
        let code = RpcCode::from(msg.code());
        if !matches!(code, RpcCode::WriteBlock | RpcCode::ReadBlock) {
            return true;
        }
        if msg.header_len() == 0 || !msg.data.is_empty() {
            return true;
        }
        !msg.parse_header::<DataHeaderProto>()
            .is_ok_and(|h| h.rdma_token.is_some())
    }

    async fn async_handle(&self, msg: Message) -> FsResult<Message> {
        let code = RpcCode::from(msg.code());
        match code {
            RpcCode::WriteBlock => self.async_handle_rdma_write(msg).await,
            RpcCode::ReadBlock => self.async_handle_rdma_read(msg).await,
            _ => err_box!("Unsupported async worker RPC: {:?}", code),
        }
    }

    fn handle(&self, msg: &Message) -> FsResult<Message> {
        crate::fault_point! {
            sync,
            name: "worker.rpc.before_dispatch",
            description: "Before a Worker RPC is dispatched to its business handler",
            context: {
                "req_id" => msg.req_id(),
                "rpc_code" => msg.code() as i32,
                "request_status" => i8::from(msg.request_status()),
            },
            return_error: |fault| Err(FsError::common(fault.message)),
        }

        let code = RpcCode::from(msg.code());

        // Record the client's component info on this connection (best-effort;
        // running data frames carry no version payload and legacy clients omit
        // the field entirely). In enforce mode an incompatible peer is
        // rejected here, on the first data-plane open frame.
        self.record_peer_component_info(msg)?;

        match code {
            RpcCode::RdmaBootstrap => self.handle_rdma_bootstrap(msg),

            RpcCode::QueryWriteProgress => self.handle_query_write_progress(msg),

            RpcCode::SubmitTask => self.task_submit(msg),

            RpcCode::QueryTransferTask => self.query_transfer_task(msg),

            RpcCode::CancelJob => self.cancel_job(msg),

            RpcCode::SubmitBlockReplicationJob
            | RpcCode::SubmitFencedReplication
            | RpcCode::PrepareReplication
            | RpcCode::ReconcileReplication
            | RpcCode::WriteReplicationBlock => self.replication_handler.handle(msg),

            _ => {
                let mut handler = self.handler.lock();
                let h = self.get_handler(msg, &mut handler)?;
                let cancel_progress_key = if msg.request_status() == RequestStatus::Cancel {
                    match h {
                        BlockHandler::Writer(w) => w.rdma_progress_key(msg.req_id()),
                        _ => None,
                    }
                } else {
                    None
                };
                let res = h.handle(msg);

                // Retire the handler only on a successful Cancel/Complete. An
                // error reply keeps it so a retried Complete reaches the same
                // WriteHandler and its `aborted` latch (see the retention
                // tests below).
                if res
                    .as_ref()
                    .is_ok_and(|msg| msg.response_status() == ResponseStatus::Success)
                    && matches!(
                        msg.request_status(),
                        RequestStatus::Cancel | RequestStatus::Complete
                    )
                {
                    if let Some((block_id, nonce, req_id, gate)) = cancel_progress_key {
                        gate.abort("block write cancelled");
                        if let Some(plane) = self.rdma_plane.as_ref() {
                            plane
                                .progress_ring()
                                .mark_aborted((block_id, nonce, req_id));
                        }
                    }
                    let _ = handler.take();
                };

                res
            }
        }
    }
}

pub(crate) fn reject_rdma_data_header_fields(header: &DataHeaderProto) -> FsResult<()> {
    if header.rdma_token.is_some()
        || header.rdma_actual_len.is_some()
        || header.chunk_crc32c.is_some()
    {
        return err_box!("RDMA data header fields are not supported on the legacy TCP path");
    }
    Ok(())
}

impl WorkerHandler {
    /// Whether the RPC code belongs to the block data plane (the only codes
    /// whose open frames carry peer metadata). Transfer/task control RPCs are
    /// excluded so they never resolve the connection peer.
    fn is_data_plane_code(code: RpcCode) -> bool {
        matches!(
            code,
            RpcCode::WriteBlock
                | RpcCode::ReadBlock
                | RpcCode::WriteBlocksBatch
                | RpcCode::RdmaBootstrap
        )
    }

    fn is_connection_peer_frame(msg: &Message) -> bool {
        let code = RpcCode::from(msg.code());
        if !Self::is_data_plane_code(code) {
            return false;
        }
        match code {
            RpcCode::RdmaBootstrap => {
                matches!(
                    msg.request_status(),
                    RequestStatus::Open | RequestStatus::Rpc
                )
            }
            _ => msg.request_status() == RequestStatus::Open,
        }
    }

    /// Decide the connection peer state for a frame, without mutating
    /// anything. Returns `None` when the frame does not participate in peer
    /// resolution (running/commit frames, non-data-plane RPCs); otherwise the
    /// resolved state — `Known` when the open frame carried `component_info`,
    /// `Legacy` when it did not. Pure, so the one-time resolution behavior is
    /// unit-testable without a full `WorkerHandler`.
    fn resolve_connection_peer(msg: &Message) -> Option<ConnectionPeer> {
        // Resolution happens on the data-plane open frame (or initial
        // RdmaBootstrap RPC) only: it is the first frame a data connection
        // carries and the only one guaranteed to report peer metadata. Running
        // frames carry payload data and commit frames repeat metadata already
        // seen on open, so they never resolve.
        if !Self::is_connection_peer_frame(msg) {
            return None;
        }
        match Self::extract_component_info(msg) {
            Some(info) => Some(ConnectionPeer::Known(info)),
            None => Some(ConnectionPeer::Legacy),
        }
    }

    /// Extract the optional `component_info` a client attached to a data-plane
    /// request, based on the RPC code / request status pair that determines the
    /// wire message type. The client reports `component_info` on the open and
    /// commit frames only; running (data-carrying) frames use `DataHeaderProto`
    /// or `FilesBatchWriteRequest` (whose header can embed large file contents)
    /// and are deliberately skipped, so the hot path never decodes a large
    /// header just to read peer metadata.
    fn extract_component_info(msg: &Message) -> Option<ComponentInfoProto> {
        match (RpcCode::from(msg.code()), msg.request_status()) {
            (
                RpcCode::WriteBlock,
                RequestStatus::Open | RequestStatus::Complete | RequestStatus::Cancel,
            ) => msg
                .parse_header::<BlockWriteRequest>()
                .ok()
                .and_then(|req| req.component_info),
            (RpcCode::ReadBlock, RequestStatus::Open | RequestStatus::Complete) => msg
                .parse_header::<BlockReadRequest>()
                .ok()
                .and_then(|req| req.component_info),
            (RpcCode::WriteBlocksBatch, RequestStatus::Open) => msg
                .parse_header::<BlocksBatchWriteRequest>()
                .ok()
                .and_then(|req| req.component_info),
            (RpcCode::WriteBlocksBatch, RequestStatus::Complete | RequestStatus::Cancel) => msg
                .parse_header::<BlocksBatchCommitRequest>()
                .ok()
                .and_then(|req| req.component_info),
            (RpcCode::RdmaBootstrap, RequestStatus::Open | RequestStatus::Rpc) => msg
                .parse_header::<RdmaBootstrapRequest>()
                .ok()
                .and_then(|req| req.component_info),
            _ => None,
        }
    }

    /// Resolve and record the client's `component_info` for this connection,
    /// then evaluate the resolved peer against this worker's compatibility
    /// policy. Resolution happens exactly once, from the first data-plane open
    /// frame: a new client carries `component_info` on it (`Known`), a legacy
    /// client does not (`Legacy`). After resolution the worker never parses
    /// another header for peer metadata, so at most one frame per connection
    /// pays the decode cost (the business handlers decode the same headers
    /// anyway).
    ///
    /// Compatibility handling (T10):
    /// - `diagnose` (default): record a warning for incompatible peers and
    ///   allow the request, so old clients are never rejected without explicit
    ///   configuration;
    /// - `enforce`: reject the first data-plane open frame with an explicit
    ///   error. The evaluation is skipped entirely when the policy cannot be
    ///   acted upon (default diagnose with no bounds/blocklist and a legacy
    ///   peer that reported nothing), mirroring the master's hot-path
    ///   avoidance.
    fn record_peer_component_info(&self, msg: &Message) -> FsResult<()> {
        let mut peer = self.connection_peer.lock();
        if !matches!(*peer, ConnectionPeer::Unknown) {
            return Ok(());
        }
        let Some(resolved) = Self::resolve_connection_peer(msg) else {
            return Ok(());
        };
        // Evaluate the resolved peer (Known or Legacy) against the policy
        // BEFORE committing it to the connection. Diagnose mode logs a warning
        // for incompatible peers and allows the request; enforce mode rejects
        // the first open frame. Evaluating first keeps the rejection airtight:
        // an enforce-rejected peer is never committed, so a retried frame is
        // resolved and evaluated again and stays rejected. The evaluation is
        // skipped when it could not change the outcome (default diagnose, no
        // bounds/blocklist, legacy peer with no component info) to avoid log
        // spam on every legacy connection.
        let peer_is_known = matches!(&resolved, ConnectionPeer::Known(_));
        if self.compatibility_policy.should_evaluate(peer_is_known) {
            Self::evaluate_peer(&self.compatibility_policy, &resolved)?;
        }
        match resolved {
            ConnectionPeer::Known(info) => {
                info!(
                    "peer component info on data connection: component={}, release_version={}, protocol_version={:?}, min_protocol_version={:?}, capabilities={:?}",
                    info.component.as_deref().unwrap_or("unknown"),
                    info.release_version.as_deref().unwrap_or("unknown"),
                    info.protocol_version,
                    info.min_protocol_version,
                    info.capabilities,
                );
                *peer = ConnectionPeer::Known(info);
            }
            ConnectionPeer::Legacy => *peer = ConnectionPeer::Legacy,
            ConnectionPeer::Unknown => unreachable!("resolution always yields Known or Legacy"),
        }
        Ok(())
    }

    /// Evaluate a resolved connection peer against the worker's compatibility
    /// policy. `diagnose` (default) logs a warning and allows the request;
    /// `enforce` rejects with an explicit error describing the actual peer
    /// version, the expected bound and the upgrade suggestion. Pure, so the
    /// diagnose/enforce decision is unit-testable without a full
    /// `WorkerHandler`. `Unknown` peers never evaluate.
    fn evaluate_peer(policy: &CompatibilityPolicy, peer: &ConnectionPeer) -> FsResult<()> {
        let info = match peer {
            ConnectionPeer::Known(info) => Some(info),
            ConnectionPeer::Legacy => None,
            ConnectionPeer::Unknown => return Ok(()),
        };
        let verdict = policy.check_client(info);
        if verdict.is_compatible() {
            return Ok(());
        }
        if verdict.rejects(policy.mode) {
            return err_box!(
                "client rejected by compatibility policy: {}; {}",
                verdict.describe(),
                Self::rejection_hint(&verdict)
            );
        }
        log::warn!(
            "client peer on data connection incompatible (diagnose): {}",
            verdict.describe()
        );
        Ok(())
    }

    /// Operator guidance appended to a rejection error. Most verdicts are
    /// mode-dependent, so the hint points at the diagnose/enforce switch;
    /// blocked versions reject regardless of mode, so the hint must point at
    /// the blocklist instead of a mode change that would not help.
    fn rejection_hint(verdict: &CompatibilityVerdict) -> &'static str {
        match verdict {
            CompatibilityVerdict::Blocked(_) => {
                "remove the version from worker.compatibility.blocked_versions to allow it"
            }
            _ => "upgrade the client or set worker.compatibility.mode = \"diagnose\" to allow it",
        }
    }

    /// The component info recorded for the peer on this connection. `None`
    /// means the peer is unresolved or a legacy client that never reported
    /// component info on any request.
    pub fn peer_component_info(&self) -> Option<ComponentInfoProto> {
        match &*self.connection_peer.lock() {
            ConnectionPeer::Known(info) => Some(info.clone()),
            ConnectionPeer::Unknown | ConnectionPeer::Legacy => None,
        }
    }

    /// Capabilities declared by the peer on this connection, empty for
    /// unresolved or legacy clients. Feature-level negotiation token: a
    /// feature is enabled only when both the worker and the peer declare it.
    /// Returns a snapshot for observability; hot-path capability checks should
    /// use [`Self::peer_declares_capability`], which avoids this allocation.
    pub fn peer_capabilities(&self) -> Vec<String> {
        match &*self.connection_peer.lock() {
            ConnectionPeer::Known(info) => info.capabilities.clone(),
            ConnectionPeer::Unknown | ConnectionPeer::Legacy => Vec::new(),
        }
    }

    /// Whether the peer on this connection declared the given capability.
    /// Allocation-free: inspects the locked connection peer directly instead
    /// of cloning the capabilities vector, so it is safe on a hot path.
    pub fn peer_declares_capability(&self, feature: &str) -> bool {
        self.connection_peer.lock().declares_capability(feature)
    }

    fn get_handler<'a>(
        &self,
        msg: &Message,
        handler: &'a mut Option<(i64, BlockHandler)>,
    ) -> FsResult<&'a mut BlockHandler> {
        let code = RpcCode::from(msg.code());

        if msg.request_status() != RequestStatus::Open {
            if let Some((session_req_id, _)) = handler.as_ref() {
                if *session_req_id != msg.req_id() {
                    let expected = *session_req_id;
                    let _ = handler.take();
                    return err_box!(
                        "Session req_id mismatch, expected {}, actual {}",
                        expected,
                        msg.req_id()
                    );
                }
            }
        }

        let need_new_handler = match msg.request_status() {
            RequestStatus::Open => true,
            _ => handler
                .as_ref()
                .is_none_or(|(_, h)| !Self::handler_matches_code(h, code)),
        };

        if need_new_handler {
            let _ = handler.replace((
                msg.req_id(),
                BlockHandler::new(code, self.store.clone(), self.client_addr.clone())?,
            ));
        }

        match handler.as_mut() {
            None => err_box!("The request is not initialized"),
            Some((_, v)) => Ok(v),
        }
    }

    // Check if the current handler type matches the request code
    fn handler_matches_code(handler: &BlockHandler, code: RpcCode) -> bool {
        matches!(
            (handler, code),
            (BlockHandler::Writer(_), RpcCode::WriteBlock)
                | (BlockHandler::Reader(_), RpcCode::ReadBlock)
                | (BlockHandler::BatchWriter(_), RpcCode::WriteBlocksBatch)
                | (BlockHandler::BatchWriter(_), RpcCode::WriteBlock)
        )
    }

    fn handle_rdma_bootstrap(&self, msg: &Message) -> FsResult<Message> {
        let req: RdmaBootstrapRequest = msg.parse_header()?;
        let Some(plane) = self.rdma_plane.as_ref() else {
            let resp = RdmaBootstrapResponse {
                accepted: false,
                fallback_reason: Some("rdma is disabled or unavailable on worker".to_string()),
                worker_boot_epoch: 0,
                max_chunk_size: 0,
                max_inflight: 0,
                worker_rails: Vec::new(),
            };
            return Ok(Builder::success(msg).proto_header(resp).build());
        };
        let (resp, conn_opt) = self.rt.block_on(plane.bootstrap(&req));
        *self.rdma_conn.lock() = conn_opt;
        Ok(Builder::success(msg).proto_header(resp).build())
    }

    fn handle_query_write_progress(&self, msg: &Message) -> FsResult<Message> {
        let req: QueryWriteProgressRequest = msg.parse_header()?;
        let resp = match self.rdma_plane.as_ref() {
            Some(plane) => plane.query_write_progress(&req),
            None => QueryWriteProgressResponse {
                found: false,
                durable_pos: 0,
                last_seq_id: -1,
                aborted: false,
            },
        };
        Ok(Builder::success(msg).proto_header(resp).build())
    }

    async fn async_handle_rdma_write(&self, msg: Message) -> FsResult<Message> {
        let started = std::time::Instant::now();
        if !msg.data.is_empty() {
            return Ok(msg.error_ext(&FsError::invalid_argument(
                "RDMA WriteBlock running frame must carry empty TCP data payload",
            )));
        }
        let header: DataHeaderProto = match msg.parse_header() {
            Ok(h) => h,
            Err(e) => return Ok(msg.error_ext(&FsError::from(e))),
        };
        let Some(token) = header.rdma_token else {
            return Ok(msg.error_ext(&FsError::invalid_argument(
                "missing rdma_token in async WriteBlock frame",
            )));
        };
        let Some(plane) = self.rdma_plane.as_ref().map(Arc::clone) else {
            return Ok(msg.error_ext(&FsError::common("RDMA plane not available on worker")));
        };
        let conn = {
            let guard = self.rdma_conn.lock();
            match guard.as_ref() {
                Some(c) => Arc::clone(c),
                None => {
                    return Ok(msg.error_ext(&FsError::common(
                        "RDMA connection has not completed RdmaBootstrap",
                    )));
                }
            }
        };
        // Acquire block_id + sequence gate BEFORE `.await` and immediately drop mutex
        // so any subsequent resolve/MR/pull failure can abort `gate` cleanly without
        // deadlocking pipelined `StreamHandler` turns or allowing a blind `Complete`.
        let req_id = msg.req_id();
        let (block_id, gate) = {
            let mut guard = self.handler.lock();
            let res = match guard.as_mut() {
                Some((session_req_id, BlockHandler::Writer(w))) if *session_req_id == req_id => {
                    w.prepare_rdma_write(req_id, token.session_nonce, plane.progress_ring())
                }
                Some((session_req_id, BlockHandler::Writer(_))) => err_box!(
                    "Session req_id mismatch, expected {}, actual {}",
                    *session_req_id,
                    req_id
                ),
                Some(_) => err_box!("Invalid handler type for RDMA WriteBlock"),
                None => err_box!("The request is not initialized"),
            };
            match res {
                Ok(v) => v,
                Err(e) => return Ok(msg.error_ext(&e)),
            }
        };

        let (endpoint, remote_rkey) = match conn.resolve_token(&token) {
            Ok(pair) => pair,
            Err(e) => {
                gate.abort(e.to_string());
                return Ok(msg.error_ext(&e));
            }
        };

        let lease = match plane.mr_pool().acquire().await {
            Ok(l) => l,
            Err(e) => {
                let fs_err = FsError::common(format!("worker mr_pool acquire failed: {e}"));
                gate.abort(fs_err.to_string());
                return Ok(msg.error_ext(&fs_err));
            }
        };

        let pulled_res = unsafe {
            lease
                .read_from_remote(Arc::clone(&endpoint), token.addr, remote_rkey, token.len)
                .await
        };
        let pulled_lease = match pulled_res {
            Ok(l) => l,
            Err(e) => {
                curvine_metrics::RdmaMetrics::global().record_qp_error(&e.to_string());
                let fs_err = FsError::io(std::io::Error::other(format!(
                    "rdma read_from_remote failed: {e}"
                )));
                // Storage has not been touched for this slice: always abort the RDMA
                // sequence gate (unblocking pipelined `N+1` turns and rejecting a blind
                // `Complete`) while keeping `BlockWriteSession` open at `durable_pos`
                // and `ProgressRing.aborted = false` for QueryWriteProgress TCP resume.
                gate.abort(fs_err.to_string());
                return Ok(msg.error_ext(&fs_err));
            }
        };

        let len = token.len as usize;
        if let Some(expected_crc) = header.chunk_crc32c {
            let actual_crc = crc32c::crc32c(&pulled_lease.as_slice()[..len]);
            if actual_crc != expected_crc {
                let crc_err = FsError::common(format!(
                    "RDMA write chunk CRC32C mismatch at seq {}: expected 0x{:08x}, got 0x{:08x}",
                    token.seq_id, expected_crc, actual_crc
                ));
                drop(pulled_lease);
                plane
                    .progress_ring()
                    .mark_aborted((block_id, token.session_nonce, req_id));
                self.abort_rdma_write_session(req_id, "rdma crc32c mismatch", &crc_err)
                    .await;
                gate.abort(crc_err.to_string());
                return Ok(msg.error_ext(&crc_err));
            }
        }

        let turn_guard = match gate.acquire_turn(token.seq_id).await {
            Ok(g) => g,
            Err(e) => return Ok(msg.error_ext(&e)),
        };

        let bytes = match pulled_lease.into_bytes(len) {
            Ok(b) => b,
            Err(e) => {
                let fs_err = FsError::common(format!("mr_pool into_bytes failed: {e}"));
                plane
                    .progress_ring()
                    .mark_aborted((block_id, token.session_nonce, req_id));
                self.abort_rdma_write_session(req_id, "mr_pool into_bytes failed", &fs_err)
                    .await;
                drop(turn_guard);
                return Ok(msg.error_ext(&fs_err));
            }
        };

        let handler_arc = Arc::clone(&self.handler);
        let offset = header.offset;
        let flush = header.flush;
        let slice = DataSlice::Bytes(bytes);
        let write_outcome = self
            .rt
            .spawn_blocking(move || {
                let mut guard = handler_arc.lock();
                match guard.as_mut() {
                    Some((session_req_id, BlockHandler::Writer(w)))
                        if *session_req_id == req_id =>
                    {
                        w.session.write_rdma_chunk(req_id, offset, flush, &slice)
                    }
                    Some((session_req_id, BlockHandler::Writer(_))) => err_box!(
                        "Session req_id mismatch, expected {}, actual {}",
                        *session_req_id,
                        req_id
                    ),
                    Some(_) => err_box!("Invalid handler type for RDMA WriteBlock"),
                    None => err_box!("The request is not initialized"),
                }
            })
            .await;

        match write_outcome {
            Ok(Ok(durable_pos)) => {
                plane.progress_ring().advance_durable(
                    (block_id, token.session_nonce, req_id),
                    durable_pos,
                    token.seq_id as i32,
                );
                turn_guard.complete();
                let metrics = curvine_metrics::RdmaMetrics::global();
                metrics.record_bytes("write", "worker", len as u64);
                metrics.record_op_duration("write_fenced", started.elapsed().as_secs_f64());
                Ok(msg.success())
            }
            Ok(Err(e)) => {
                drop(turn_guard);
                plane
                    .progress_ring()
                    .mark_aborted((block_id, token.session_nonce, req_id));
                Ok(msg.error_ext(&e))
            }
            Err(join_err) => {
                drop(turn_guard);
                plane
                    .progress_ring()
                    .mark_aborted((block_id, token.session_nonce, req_id));
                let join_fs_err =
                    FsError::common(format!("rdma blocking write join error: {join_err}"));
                self.abort_rdma_write_session(
                    req_id,
                    "rdma blocking write join error",
                    &join_fs_err,
                )
                .await;
                Ok(msg.error_ext(&join_fs_err))
            }
        }
    }

    async fn abort_rdma_write_session(&self, req_id: i64, reason: &'static str, err: &FsError) {
        let handler_arc = Arc::clone(&self.handler);
        let err_copy = FsError::common(err.to_string());
        let _ = self
            .rt
            .spawn_blocking(move || {
                let mut guard = handler_arc.lock();
                if let Some((session_req_id, BlockHandler::Writer(w))) = guard.as_mut() {
                    if *session_req_id == req_id {
                        w.session.abort_rdma_write(req_id, reason, &err_copy);
                    }
                }
            })
            .await;
    }

    async fn async_handle_rdma_read(&self, msg: Message) -> FsResult<Message> {
        let started = std::time::Instant::now();
        if !msg.data.is_empty() {
            return Ok(msg.error_ext(&FsError::invalid_argument(
                "RDMA ReadBlock running frame must carry empty TCP data payload",
            )));
        }
        let header: DataHeaderProto = match msg.parse_header() {
            Ok(h) => h,
            Err(e) => return Ok(msg.error_ext(&FsError::from(e))),
        };
        let Some(token) = header.rdma_token else {
            return Ok(msg.error_ext(&FsError::invalid_argument(
                "missing rdma_token in async ReadBlock frame",
            )));
        };
        let Some(plane) = self.rdma_plane.as_ref().map(Arc::clone) else {
            return Ok(msg.error_ext(&FsError::common("RDMA plane not available on worker")));
        };
        let conn = {
            let guard = self.rdma_conn.lock();
            match guard.as_ref() {
                Some(c) => Arc::clone(c),
                None => {
                    return Ok(msg.error_ext(&FsError::common(
                        "RDMA connection has not completed RdmaBootstrap",
                    )));
                }
            }
        };
        let (endpoint, remote_rkey) = match conn.resolve_token(&token) {
            Ok(pair) => pair,
            Err(e) => return Ok(msg.error_ext(&e)),
        };

        let req_id = msg.req_id();
        {
            let mut guard = self.handler.lock();
            let check_res: FsResult<()> = match guard.as_mut() {
                Some((session_req_id, BlockHandler::Reader(r))) if *session_req_id == req_id => {
                    r.bind_rdma_nonce(req_id, token.session_nonce)
                }
                Some((session_req_id, BlockHandler::Reader(_))) => err_box!(
                    "Session req_id mismatch, expected {}, actual {}",
                    *session_req_id,
                    req_id
                ),
                Some(_) => err_box!("Invalid handler type for RDMA ReadBlock"),
                None => err_box!("The request is not initialized"),
            };
            if let Err(e) = check_res {
                return Ok(msg.error_ext(&e));
            }
        }

        let mut lease = match plane.mr_pool().acquire().await {
            Ok(l) => l,
            Err(e) => {
                return Ok(msg.error_ext(&FsError::common(format!(
                    "worker mr_pool acquire failed: {e}"
                ))));
            }
        };

        let handler_arc = Arc::clone(&self.handler);
        let offset = header.offset;
        let max_len = token.len as i32;
        let read_outcome = self
            .rt
            .spawn_blocking(move || {
                let mut guard = handler_arc.lock();
                match guard.as_mut() {
                    Some((session_req_id, BlockHandler::Reader(r)))
                        if *session_req_id == req_id =>
                    {
                        r.session.read_rdma_chunk(req_id, offset, max_len)
                    }
                    Some((session_req_id, BlockHandler::Reader(_))) => err_box!(
                        "Session req_id mismatch, expected {}, actual {}",
                        *session_req_id,
                        req_id
                    ),
                    Some(_) => err_box!("Invalid handler type for RDMA ReadBlock"),
                    None => err_box!("The request is not initialized"),
                }
            })
            .await;

        let (slice, is_last) = match read_outcome {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return Ok(msg.error_ext(&e)),
            Err(join_err) => {
                return Ok(msg.error_ext(&FsError::common(format!(
                    "rdma blocking read join error: {join_err}"
                ))));
            }
        };

        let actual_len = slice.len();
        if actual_len == 0 {
            let reply_header = DataHeaderProto {
                offset,
                flush: false,
                is_last: true,
                rdma_token: Some(token),
                rdma_actual_len: Some(0),
                chunk_crc32c: None,
            };
            return Ok(Builder::success(&msg).proto_header(reply_header).build());
        }
        if actual_len > token.len as usize {
            return Ok(msg.error_ext(&FsError::common(format!(
                "read length {} exceeded client token capacity {}",
                actual_len, token.len
            ))));
        }

        let payload_bytes = slice.as_slice();
        lease.as_mut_slice()[..actual_len].copy_from_slice(payload_bytes);
        let crc = crc32c::crc32c(&lease.as_slice()[..actual_len]);

        let (_frozen_bytes, remote_handle) = match lease.into_bytes_with_handle(actual_len) {
            Ok(v) => v,
            Err(e) => {
                return Ok(msg.error_ext(&FsError::common(format!("mr_pool freeze failed: {e}"))));
            }
        };
        let post_res = unsafe {
            remote_handle
                .post_write(
                    endpoint,
                    token.addr,
                    remote_rkey,
                    actual_len as u32,
                    Some(token.seq_id),
                )
                .await
        };
        if let Err(e) = post_res {
            curvine_metrics::RdmaMetrics::global().record_qp_error(&e.to_string());
            return Ok(msg.error_ext(&FsError::io(std::io::Error::other(format!(
                "rdma post_write failed: {e}"
            )))));
        }

        let metrics = curvine_metrics::RdmaMetrics::global();
        metrics.record_bytes("read", "worker", actual_len as u64);
        metrics.record_op_duration("read", started.elapsed().as_secs_f64());

        let reply_header = DataHeaderProto {
            offset,
            flush: false,
            is_last,
            rdma_token: Some(token),
            rdma_actual_len: Some(actual_len as u32),
            chunk_crc32c: Some(crc),
        };
        Ok(Builder::success(&msg).proto_header(reply_header).build())
    }

    pub fn task_submit(&self, msg: &Message) -> FsResult<Message> {
        let req: SubmitTaskRequest = msg.parse_header()?;
        let task_kind =
            match submit_task_kind(req.task_type, &self.task_manager.supported_task_kinds()) {
                Ok(task_kind) => task_kind,
                Err(response) => return Ok(Builder::success(msg).proto_header(response).build()),
            };
        let task: TransferTaskInfo = SerdeUtils::deserialize(&req.task_command)?;
        let task_id = task.task_id.clone();

        let submit = self.task_manager.submit_task_with_kind(task_kind, task)?;
        let response = SubmitTaskResponse {
            task_id,
            accepted: Some(submit.accepted),
            reject_reason: Some(submit.reject_reason),
            retryable: Some(submit.retryable),
            unsupported_kind: None,
        };

        Ok(Builder::success(msg).proto_header(response).build())
    }

    pub fn cancel_job(&self, msg: &Message) -> FsResult<Message> {
        let req: CancelJobRequest = msg.parse_header()?;
        self.task_manager.cancel_job(req.job_id)?;
        Ok(msg.success())
    }

    pub fn query_transfer_task(&self, msg: &Message) -> FsResult<Message> {
        let req: QueryTransferTaskRequest = msg.parse_header()?;
        let snapshot = self.task_manager.query_transfer_task(
            &req.job_id,
            &req.task_id,
            req.run_id,
            req.attempt_id,
            &req.worker_session_id,
        );

        let response = match snapshot {
            Some((progress, result)) => {
                let (result_inline, result_ref, result_size) =
                    TransferTaskResult::into_wire_fields(result);
                QueryTransferTaskResponse {
                    found: true,
                    state: transfer_task_state_code(progress.state),
                    progress: TransferProgressProto {
                        loaded_size: progress.loaded_size,
                        total_size: progress.total_size,
                        update_time: progress.update_time,
                        message: progress.message,
                        ..Default::default()
                    },
                    result_inline,
                    result_ref,
                    result_size,
                }
            }

            None => QueryTransferTaskResponse {
                found: false,
                state: TransferTaskStateProto::TransferTaskFailed.into(),
                progress: TransferProgressProto {
                    loaded_size: 0,
                    total_size: 0,
                    update_time: 0,
                    message: String::new(),
                    ..Default::default()
                },
                result_inline: None,
                result_ref: None,
                result_size: None,
            },
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }
}

fn submit_task_kind(
    value: i32,
    supported: &[TransferKind],
) -> Result<TransferKind, SubmitTaskResponse> {
    let kind = match TransferKindProto::from_i32(value) {
        Some(TransferKindProto::TransferLoad) => Some(TransferKind::Load),
        Some(TransferKindProto::TransferExport) => Some(TransferKind::Export),
        Some(TransferKindProto::TransferResync) => Some(TransferKind::Resync),
        _ => None,
    };
    kind.filter(|kind| supported.contains(kind))
        .ok_or_else(|| SubmitTaskResponse {
            task_id: String::new(), // The task payload was not decoded.
            accepted: Some(false),
            reject_reason: Some(format!("Unsupported task type: {value}")),
            retryable: Some(true),
            unsupported_kind: Some(true),
        })
}

fn transfer_task_state_code(state: curvine_model::WorkerTaskState) -> i32 {
    match state {
        curvine_model::WorkerTaskState::Pending | curvine_model::WorkerTaskState::UNKNOWN => {
            TransferTaskStateProto::TransferTaskPending.into()
        }
        curvine_model::WorkerTaskState::Loading => {
            TransferTaskStateProto::TransferTaskRunning.into()
        }
        curvine_model::WorkerTaskState::Completed => {
            TransferTaskStateProto::TransferTaskCompleted.into()
        }
        // Job-level PartialSuccess has no task-level counterpart; report as failed.
        curvine_model::WorkerTaskState::Failed | curvine_model::WorkerTaskState::PartialSuccess => {
            TransferTaskStateProto::TransferTaskFailed.into()
        }
        curvine_model::WorkerTaskState::Canceled => {
            TransferTaskStateProto::TransferTaskCanceled.into()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{submit_task_kind, BlockWriteRequest, ConnectionPeer, WorkerHandler};
    use curvine_fs_api::RpcCode;
    use curvine_model::TransferKind;
    use curvine_proto::{
        BlockReadRequest, BlocksBatchCommitRequest, BlocksBatchWriteRequest, ComponentInfoProto,
        DataHeaderProto, ExtendedBlockProto, FileTypeProto, FileWriteData, FilesBatchWriteRequest,
        QueryTransferTaskRequest, StorageTypeProto,
    };
    use curvine_proto::{
        QueryWriteProgressRequest, QueryWriteProgressResponse, RdmaBootstrapRequest,
        RdmaBootstrapResponse,
    };
    use curvine_rpc::message::{Builder, RequestStatus};
    use curvine_runtime::runtime::RpcRuntime;

    #[test]
    fn unsupported_submit_task_kinds_are_rejected_for_redispatch() {
        let supported = [TransferKind::Load];
        assert_eq!(submit_task_kind(1, &supported).unwrap(), TransferKind::Load);
        assert_eq!(
            submit_task_kind(2, &[TransferKind::Export]).unwrap(),
            TransferKind::Export
        );
        for value in [0, 2, 99] {
            let rejection = submit_task_kind(value, &supported).unwrap_err();
            assert_eq!(rejection.accepted, Some(false));
            assert_eq!(rejection.retryable, Some(true));
            assert_eq!(rejection.unsupported_kind, Some(true));
        }
    }

    fn sample_component_info() -> ComponentInfoProto {
        ComponentInfoProto {
            component: Some("client".to_string()),
            release_version: Some("0.4.0-alpha".to_string()),
            git_commit: Some("359fce7d982a15f09c3b4e0b2e62fee4229609dd".to_string()),
            git_tag: Some("v0.4.0-alpha".to_string()),
            git_branch: Some("main".to_string()),
            protocol_version: Some(1),
            min_protocol_version: Some(1),
            capabilities: vec!["short-circuit".to_string(), "batch-write".to_string()],
        }
    }

    fn sample_block() -> ExtendedBlockProto {
        ExtendedBlockProto {
            id: 42,
            block_size: 4 * 1024 * 1024,
            storage_type: StorageTypeProto::Mem as i32,
            file_type: FileTypeProto::File as i32,
            alloc_opts: None,
        }
    }

    fn build_msg(
        code: RpcCode,
        status: RequestStatus,
        header: impl prost::Message,
    ) -> curvine_rpc::message::Message {
        Builder::new()
            .code(code)
            .request(status)
            .req_id(1)
            .seq_id(1)
            .proto_header(header)
            .build()
    }

    #[test]
    fn extracts_component_info_from_block_write_open_and_commit() {
        let header = BlockWriteRequest {
            block: sample_block(),
            off: 0,
            block_size: 4 * 1024 * 1024,
            short_circuit: true,
            client_name: "client-1".to_string(),
            chunk_size: 1 << 20,
            pipeline_stream: vec![],
            component_info: Some(sample_component_info()),
        };

        let open = build_msg(RpcCode::WriteBlock, RequestStatus::Open, header.clone());
        assert_eq!(
            WorkerHandler::extract_component_info(&open),
            Some(sample_component_info())
        );

        let commit = build_msg(RpcCode::WriteBlock, RequestStatus::Complete, header);
        assert_eq!(
            WorkerHandler::extract_component_info(&commit),
            Some(sample_component_info())
        );
    }

    #[test]
    fn extracts_component_info_from_block_read_open() {
        let header = BlockReadRequest {
            id: 42,
            off: 0,
            len: 4096,
            chunk_size: 1 << 20,
            short_circuit: false,
            enable_read_ahead: true,
            read_ahead_len: 4 * 1024 * 1024,
            drop_cache_len: 1 << 20,
            component_info: Some(sample_component_info()),
        };
        let open = build_msg(RpcCode::ReadBlock, RequestStatus::Open, header);
        assert_eq!(
            WorkerHandler::extract_component_info(&open),
            Some(sample_component_info())
        );
    }

    #[test]
    fn extracts_component_info_from_batch_frames() {
        let batch_open = BlocksBatchWriteRequest {
            blocks: vec![sample_block()],
            off: 0,
            block_size: 4 * 1024 * 1024,
            req_id: 7,
            seq_id: 1,
            chunk_size: 1 << 20,
            short_circuit: true,
            client_name: "client-1".to_string(),
            component_info: Some(sample_component_info()),
        };
        let open = build_msg(RpcCode::WriteBlocksBatch, RequestStatus::Open, batch_open);
        assert_eq!(
            WorkerHandler::extract_component_info(&open),
            Some(sample_component_info())
        );

        // Running frames carry file contents in the header and are never
        // parsed for peer metadata (peer cache is filled by open/commit
        // frames); the client omits component_info here, so extraction must
        // be None.
        let files_batch = FilesBatchWriteRequest {
            files: vec![FileWriteData {
                path: "/dir/a".to_string(),
                content: b"hello".to_vec(),
            }],
            req_id: 7,
            seq_id: 2,
            component_info: None,
        };
        let running = build_msg(
            RpcCode::WriteBlocksBatch,
            RequestStatus::Running,
            files_batch,
        );
        assert_eq!(WorkerHandler::extract_component_info(&running), None);

        let batch_commit = BlocksBatchCommitRequest {
            blocks: vec![sample_block()],
            off: 0,
            block_size: 4 * 1024 * 1024,
            req_id: 7,
            seq_id: 1,
            cancel: false,
            component_info: Some(sample_component_info()),
        };
        let complete = build_msg(
            RpcCode::WriteBlocksBatch,
            RequestStatus::Complete,
            batch_commit,
        );
        assert_eq!(
            WorkerHandler::extract_component_info(&complete),
            Some(sample_component_info())
        );
    }

    #[test]
    fn running_data_frames_carry_no_component_info() {
        // Running frames use DataHeaderProto (write/read data or batch flush)
        // and carry no component info; extraction must be None so the worker
        // does not spam the connection cache on the hot path.
        let header = DataHeaderProto {
            offset: 0,
            flush: false,
            is_last: false,
            ..Default::default()
        };
        let running = build_msg(RpcCode::WriteBlock, RequestStatus::Running, header);
        assert_eq!(WorkerHandler::extract_component_info(&running), None);
    }

    #[test]
    fn legacy_client_without_component_info_extracts_none() {
        // Old client: no component_info on the reserved 1000+ range. The
        // worker records nothing and treats the peer as legacy/unknown.
        let header = BlockWriteRequest {
            block: sample_block(),
            off: 0,
            block_size: 4 * 1024 * 1024,
            short_circuit: true,
            client_name: "legacy-client".to_string(),
            chunk_size: 1 << 20,
            pipeline_stream: vec![],
            component_info: None,
        };
        let open = build_msg(RpcCode::WriteBlock, RequestStatus::Open, header);
        assert_eq!(WorkerHandler::extract_component_info(&open), None);
    }

    #[test]
    fn non_data_plane_messages_extract_none() {
        // Task / transfer control messages are outside the data plane; they
        // must not touch the connection peer cache.
        let header = QueryTransferTaskRequest {
            job_id: "job-1".to_string(),
            task_id: "task-1".to_string(),
            run_id: 0,
            attempt_id: 0,
            worker_session_id: String::new(),
        };
        let msg = build_msg(RpcCode::QueryTransferTask, RequestStatus::Open, header);
        assert_eq!(WorkerHandler::extract_component_info(&msg), None);
    }

    #[test]
    fn resolves_peer_from_data_plane_open_frames() {
        // New client: the first write-block open frame carries component_info
        // and resolves the connection peer to Known.
        let header = BlockWriteRequest {
            block: sample_block(),
            off: 0,
            block_size: 4 * 1024 * 1024,
            short_circuit: true,
            client_name: "client-1".to_string(),
            chunk_size: 1 << 20,
            pipeline_stream: vec![],
            component_info: Some(sample_component_info()),
        };
        let open = build_msg(RpcCode::WriteBlock, RequestStatus::Open, header);
        assert_eq!(
            WorkerHandler::resolve_connection_peer(&open),
            Some(ConnectionPeer::Known(sample_component_info()))
        );

        // Batch open carries component_info too.
        let batch_open = BlocksBatchWriteRequest {
            blocks: vec![sample_block()],
            off: 0,
            block_size: 4 * 1024 * 1024,
            req_id: 7,
            seq_id: 1,
            chunk_size: 1 << 20,
            short_circuit: true,
            client_name: "client-1".to_string(),
            component_info: Some(sample_component_info()),
        };
        let open = build_msg(RpcCode::WriteBlocksBatch, RequestStatus::Open, batch_open);
        assert_eq!(
            WorkerHandler::resolve_connection_peer(&open),
            Some(ConnectionPeer::Known(sample_component_info()))
        );

        // RdmaBootstrap carries component_info on initial handshake RPC too.
        let bootstrap = RdmaBootstrapRequest {
            client_name: "client-1".to_string(),
            backend: "tcp-rma".to_string(),
            client_boot_epoch: 1,
            client_rails: vec![],
            component_info: Some(sample_component_info()),
        };
        let bootstrap_rpc = build_msg(
            RpcCode::RdmaBootstrap,
            RequestStatus::Rpc,
            bootstrap.clone(),
        );
        assert_eq!(
            WorkerHandler::resolve_connection_peer(&bootstrap_rpc),
            Some(ConnectionPeer::Known(sample_component_info()))
        );
        let bootstrap_legacy = build_msg(
            RpcCode::RdmaBootstrap,
            RequestStatus::Rpc,
            RdmaBootstrapRequest {
                component_info: None,
                ..bootstrap
            },
        );
        assert_eq!(
            WorkerHandler::resolve_connection_peer(&bootstrap_legacy),
            Some(ConnectionPeer::Legacy)
        );
    }

    #[test]
    fn resolves_legacy_peer_from_open_frame_without_component_info() {
        // Legacy client: the first write-block open frame has no component_info
        // and resolves the connection peer to Legacy exactly once.
        let header = BlockWriteRequest {
            block: sample_block(),
            off: 0,
            block_size: 4 * 1024 * 1024,
            short_circuit: true,
            client_name: "legacy-client".to_string(),
            chunk_size: 1 << 20,
            pipeline_stream: vec![],
            component_info: None,
        };
        let open = build_msg(RpcCode::WriteBlock, RequestStatus::Open, header);
        assert_eq!(
            WorkerHandler::resolve_connection_peer(&open),
            Some(ConnectionPeer::Legacy)
        );
    }

    #[test]
    fn running_and_commit_frames_never_resolve_peer() {
        // Running frames (DataHeaderProto / FilesBatchWriteRequest) and commit
        // frames carry no peer metadata and must not resolve the connection,
        // so the worker never decodes payload-bearing headers for peer info.
        let running = build_msg(
            RpcCode::WriteBlock,
            RequestStatus::Running,
            DataHeaderProto {
                offset: 0,
                flush: false,
                is_last: false,
                ..Default::default()
            },
        );
        assert_eq!(WorkerHandler::resolve_connection_peer(&running), None);

        let files_batch = FilesBatchWriteRequest {
            files: vec![FileWriteData {
                path: "/dir/a".to_string(),
                content: b"hello".to_vec(),
            }],
            req_id: 7,
            seq_id: 2,
            component_info: None,
        };
        let running = build_msg(
            RpcCode::WriteBlocksBatch,
            RequestStatus::Running,
            files_batch,
        );
        assert_eq!(WorkerHandler::resolve_connection_peer(&running), None);

        let commit = build_msg(
            RpcCode::WriteBlock,
            RequestStatus::Complete,
            BlockWriteRequest {
                block: sample_block(),
                off: 0,
                block_size: 4 * 1024 * 1024,
                short_circuit: false,
                client_name: "client-1".to_string(),
                chunk_size: 1 << 20,
                pipeline_stream: vec![],
                component_info: None,
            },
        );
        assert_eq!(WorkerHandler::resolve_connection_peer(&commit), None);
    }

    #[test]
    fn non_data_plane_rpcs_never_resolve_peer() {
        // Task / transfer control RPCs are outside the data plane and must not
        // touch the connection peer resolution.
        let header = QueryTransferTaskRequest {
            job_id: "job-1".to_string(),
            task_id: "task-1".to_string(),
            run_id: 0,
            attempt_id: 0,
            worker_session_id: String::new(),
        };
        let msg = build_msg(RpcCode::QueryTransferTask, RequestStatus::Open, header);
        assert_eq!(WorkerHandler::resolve_connection_peer(&msg), None);
    }

    // ---- T10: per-connection peer compatibility evaluation ----

    use curvine_model::{CompatibilityMode, CompatibilityPolicy};
    use curvine_sys::version::ReleaseVersion;

    fn version(v: &str) -> ReleaseVersion {
        ReleaseVersion::parse(v).unwrap()
    }

    fn client_info(release_version: &str, protocol_version: u32) -> ComponentInfoProto {
        ComponentInfoProto {
            component: Some("client".to_string()),
            release_version: Some(release_version.to_string()),
            git_commit: Some("abc".to_string()),
            git_tag: Some(String::new()),
            git_branch: Some("main".to_string()),
            protocol_version: Some(protocol_version),
            min_protocol_version: Some(protocol_version),
            capabilities: vec!["batch-write".to_string()],
        }
    }

    fn default_policy() -> CompatibilityPolicy {
        CompatibilityPolicy::default()
    }

    #[test]
    fn compatible_peer_is_allowed_under_default_policy() {
        // Default worker policy (diagnose, no bounds): a new client that
        // reports a compatible protocol version is accepted in both modes.
        let policy = default_policy();
        let peer = ConnectionPeer::Known(client_info("0.4.0-alpha", 1));
        assert!(WorkerHandler::evaluate_peer(&policy, &peer).is_ok());
        // Even under enforce, the default policy carries no bounds, so nothing
        // is rejected.
        let enforce = CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            ..default_policy()
        };
        assert!(WorkerHandler::evaluate_peer(&enforce, &peer).is_ok());
    }

    #[test]
    fn protocol_mismatch_is_warned_in_diagnose_and_rejected_in_enforce() {
        // 协议不匹配: a client speaking protocol 2 against a worker that only
        // supports protocol 1.
        let policy = default_policy();
        let peer = ConnectionPeer::Known(client_info("0.4.0", 2));
        // diagnose: allowed (only a warning is logged).
        assert!(WorkerHandler::evaluate_peer(&policy, &peer).is_ok());
        // enforce: rejected with an explicit error describing the mismatch.
        let enforce = CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            ..default_policy()
        };
        let err = WorkerHandler::evaluate_peer(&enforce, &peer).unwrap_err();
        assert!(err.to_string().contains("protocol version 2"));
        assert!(err.to_string().contains("diagnose"));
    }

    #[test]
    fn old_client_version_is_warned_in_diagnose_and_rejected_in_enforce() {
        // 旧 client: an explicitly configured min_client_version rejects an
        // older client only in enforce mode; diagnose allows it with a
        // warning.
        let policy = CompatibilityPolicy {
            mode: CompatibilityMode::Diagnose,
            min_client_version: Some(version("0.2.0")),
            ..default_policy()
        };
        let old_client = ConnectionPeer::Known(client_info("0.1.5", 1));
        assert!(WorkerHandler::evaluate_peer(&policy, &old_client).is_ok());

        let enforce = CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            min_client_version: Some(version("0.2.0")),
            ..default_policy()
        };
        let err = WorkerHandler::evaluate_peer(&enforce, &old_client).unwrap_err();
        assert!(err.to_string().contains("0.1.5"));
        assert!(err.to_string().contains("0.2.0"));
    }

    #[test]
    fn legacy_peer_is_allowed_in_diagnose_and_rejected_in_enforce() {
        // 新 worker + 旧 client: a legacy client that never reported
        // component_info is allowed under diagnose (the default) and rejected
        // only when the worker is explicitly configured to enforce.
        let policy = default_policy();
        assert!(WorkerHandler::evaluate_peer(&policy, &ConnectionPeer::Legacy).is_ok());

        let enforce = CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            ..default_policy()
        };
        let err = WorkerHandler::evaluate_peer(&enforce, &ConnectionPeer::Legacy).unwrap_err();
        assert!(err.to_string().contains("no component version info"));
    }

    #[test]
    fn blocked_version_is_always_rejected_regardless_of_mode() {
        // Blocked versions are an explicit operator backstop: rejected even in
        // diagnose mode. The rejection hint must point at the blocklist, not
        // at the diagnose/enforce switch (which would not help for Blocked).
        let policy = CompatibilityPolicy {
            blocked_versions: vec![version("0.2.5")],
            ..default_policy()
        };
        let blocked = ConnectionPeer::Known(client_info("0.2.5", 1));
        let err = WorkerHandler::evaluate_peer(&policy, &blocked).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("blocked"));
        assert!(
            msg.contains("blocked_versions"),
            "blocked rejection should point at the blocklist: {msg}"
        );
        assert!(
            !msg.contains("diagnose"),
            "blocked rejection must not suggest switching to diagnose: {msg}"
        );

        let enforce = CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            blocked_versions: vec![version("0.2.5")],
            ..default_policy()
        };
        assert!(WorkerHandler::evaluate_peer(&enforce, &blocked).is_err());
    }

    #[test]
    fn unknown_peer_never_evaluates() {
        let policy = default_policy();
        assert!(WorkerHandler::evaluate_peer(&policy, &ConnectionPeer::Unknown).is_ok());
    }

    #[test]
    fn peer_capability_check_is_allocation_free_and_accurate() {
        // Capability negotiation: a feature is declared only when the peer
        // actually lists it; legacy/unknown peers declare nothing.
        let peer = ConnectionPeer::Known(client_info("0.4.0", 1));
        assert!(peer.declares_capability("batch-write"));
        assert!(!peer.declares_capability("short-circuit"));
        assert!(!ConnectionPeer::Legacy.declares_capability("batch-write"));
        assert!(!ConnectionPeer::Unknown.declares_capability("batch-write"));
    }

    // `WriteHandler::aborted` only refuses a retried Complete if `handle()` keeps the
    // handler after an error reply; these tests pin that retention rule on the wire path.

    use crate::worker::{Worker, WorkerService};
    use curvine_config::{ClusterConf, WorkerConf};
    use curvine_error::{FsError, FsResult};
    use curvine_io::DataSlice;
    use curvine_model::{ExtendedBlock, FileType, ProtoUtils, StorageType};
    use curvine_rpc::handler::{HandlerService, MessageHandler};
    use curvine_rpc::message::Message;
    use curvine_runtime::runtime::AsyncRuntime;
    use std::sync::Arc;

    fn worker_handler(name: &str) -> FsResult<WorkerHandler> {
        let conf = ClusterConf {
            format_worker: true,
            worker: WorkerConf {
                dir_reserved: "0".to_string(),
                data_dir: vec![format!("[MEM:1KB]../testing/worker-handler-{name}")],
                ..WorkerConf::default()
            },
            ..ClusterConf::default()
        };
        // Initialize metrics/config explicitly; must not depend on test order.
        let _worker = Worker::with_conf(conf.clone())?;
        let rt = Arc::new(AsyncRuntime::new("worker-handler-test", 1, 1));
        let service = WorkerService::with_conf(&conf, rt, "test-session".to_string())
            .map_err(FsError::from)?;
        Ok(service.get_message_handler(None))
    }

    fn write_frame_with_req(
        block: &ExtendedBlock,
        status: RequestStatus,
        req_id: i64,
        seq_id: i32,
    ) -> Message {
        Builder::new()
            .code(RpcCode::WriteBlock)
            .request(status)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(block.clone()),
                off: 0,
                block_size: 1024,
                short_circuit: false,
                client_name: "test".to_string(),
                chunk_size: 1024,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .data(DataSlice::Empty)
            .build()
    }

    fn write_frame(block: &ExtendedBlock, status: RequestStatus, seq_id: i32) -> Message {
        write_frame_with_req(block, status, 1, seq_id)
    }

    fn has_handler(worker: &WorkerHandler) -> bool {
        worker.handler.lock().is_some()
    }

    /// Send one frame and decode the reply the way the client does: a
    /// `BlockHandler` error is carried as an `Error`-status reply, not an `Err`.
    fn send(worker: &WorkerHandler, frame: &Message) -> FsResult<()> {
        worker.handle(frame)?.check_error_ext::<FsError>()
    }

    /// Complete -> Err -> Complete on one connection: the retry must land on
    /// the handler that latched `aborted`, and be refused for that reason.
    #[test]
    fn retried_complete_after_error_reaches_the_same_handler_and_is_refused() -> FsResult<()> {
        let worker = worker_handler("complete-retry-same-handler")?;
        // len 1024 with nothing written: finalize sees a length mismatch on a
        // fresh block, aborts (removes) it and latches `aborted` on the handler.
        let block = ExtendedBlock::new(71, 1024, StorageType::Disk, FileType::File);

        send(&worker, &write_frame(&block, RequestStatus::Open, 1))?;
        assert!(has_handler(&worker));

        let first = send(&worker, &write_frame(&block, RequestStatus::Complete, 2)).unwrap_err();
        assert!(
            first.to_string().contains("length mismatch"),
            "the first Complete must fail on the mismatch itself, got: {first}"
        );
        assert!(
            has_handler(&worker),
            "an error reply must keep the handler so the retry reaches the aborted latch"
        );

        // Same handler: refused by intent. A fresh handler would fail on the missing open.
        let retry = send(&worker, &write_frame(&block, RequestStatus::Complete, 3)).unwrap_err();
        assert!(
            retry
                .to_string()
                .contains("aborted and cannot be committed"),
            "the retried Complete must hit the aborted handler, got: {retry}"
        );
        assert!(has_handler(&worker));

        // Cancel on the closed handler is Ok and retires it.
        send(&worker, &write_frame(&block, RequestStatus::Cancel, 4))?;
        assert!(
            !has_handler(&worker),
            "a successful Cancel must retire the handler"
        );
        Ok(())
    }

    /// The other half of the rule: a successful Complete retires the handler,
    /// so the next frame on the connection starts from a fresh one.
    #[test]
    fn successful_complete_retires_the_handler() -> FsResult<()> {
        let worker = worker_handler("complete-success-retires")?;
        // len 0 with nothing written: finalize length check passes.
        let block = ExtendedBlock::new(72, 0, StorageType::Disk, FileType::File);

        send(&worker, &write_frame(&block, RequestStatus::Open, 1))?;
        assert!(has_handler(&worker));

        send(&worker, &write_frame(&block, RequestStatus::Complete, 2))?;
        assert!(
            !has_handler(&worker),
            "a successful Complete must retire the handler"
        );
        Ok(())
    }

    /// A non-Open frame with a different req_id must drop the active handler
    /// (releasing its lease) and return an error, rather than letting another
    /// session touch or leave behind the previous session's handler.
    #[test]
    fn non_open_frame_with_mismatched_req_id_drops_handler_and_errors() -> FsResult<()> {
        let worker = worker_handler("mismatched-req-id-drops-handler")?;
        let block = ExtendedBlock::new(73, 1024, StorageType::Disk, FileType::File);

        send(
            &worker,
            &write_frame_with_req(&block, RequestStatus::Open, 10, 1),
        )?;
        assert!(has_handler(&worker));

        let err = send(
            &worker,
            &write_frame_with_req(&block, RequestStatus::Running, 99, 2),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Session req_id mismatch"),
            "expected session req_id mismatch error, got: {err}"
        );
        assert!(
            !has_handler(&worker),
            "mismatched non-Open frame must drop the active handler"
        );
        Ok(())
    }

    #[test]
    fn disabled_rdma_control_rpcs_preserve_session_and_peer_state() -> FsResult<()> {
        let worker = worker_handler("rdma-control-isolated")?;

        // An RdmaBootstrap without component_info when RDMA is disabled resolves
        // ConnectionPeer as Legacy and replies accepted=false without failing RPC.
        let bootstrap = build_msg(
            RpcCode::RdmaBootstrap,
            RequestStatus::Rpc,
            RdmaBootstrapRequest {
                client_name: "client-1".to_string(),
                backend: "tcp-rma".to_string(),
                client_boot_epoch: 1,
                client_rails: vec![],
                component_info: None,
            },
        );
        let resp_msg = worker.handle(&bootstrap)?;
        resp_msg.check_error_ext::<FsError>()?;
        let boot_resp: RdmaBootstrapResponse = resp_msg.parse_header()?;
        assert!(!boot_resp.accepted);
        assert_eq!(*worker.connection_peer.lock(), ConnectionPeer::Legacy);

        // Subsequent Open on a connection with enforce+component_info still enforces compatibility.
        let mut enforced = worker_handler("rdma-control-enforce")?;
        enforced.compatibility_policy = Arc::new(CompatibilityPolicy {
            mode: CompatibilityMode::Enforce,
            min_client_version: Some(version("99.0.0")),
            ..default_policy()
        });
        let block = ExtendedBlock::new(74, 0, StorageType::Disk, FileType::File);
        let boot_with_info = build_msg(
            RpcCode::RdmaBootstrap,
            RequestStatus::Rpc,
            RdmaBootstrapRequest {
                client_name: "client-1".to_string(),
                backend: "tcp-rma".to_string(),
                client_boot_epoch: 1,
                client_rails: vec![],
                component_info: Some(sample_component_info()),
            },
        );
        assert!(enforced.handle(&boot_with_info).is_err());

        let open = build_msg(
            RpcCode::WriteBlock,
            RequestStatus::Open,
            BlockWriteRequest {
                block: curvine_model::ProtoUtils::extend_block_to_pb(block.clone()),
                off: 0,
                block_size: 0,
                short_circuit: false,
                client_name: "client-1".to_string(),
                chunk_size: 1024,
                pipeline_stream: vec![],
                component_info: Some(sample_component_info()),
            },
        );
        send(&worker, &open)?;
        assert!(has_handler(&worker));

        let query = Builder::new()
            .code(RpcCode::QueryWriteProgress)
            .request(RequestStatus::Rpc)
            .req_id(9999)
            .seq_id(1)
            .proto_header(QueryWriteProgressRequest {
                block_id: block.id,
                session_nonce: 42,
                req_id: 1,
            })
            .build();
        let qreply = worker.handle(&query)?;
        qreply.check_error_ext::<FsError>()?;
        let qresp: QueryWriteProgressResponse = qreply.parse_header()?;
        assert!(!qresp.found);
        assert_eq!(qresp.durable_pos, 0);
        assert_eq!(qresp.last_seq_id, -1);
        assert!(!qresp.aborted);
        assert!(
            has_handler(&worker),
            "QueryWriteProgress with different req_id must not drop active write session"
        );

        send(
            &worker,
            &write_frame_with_req(&block, RequestStatus::Complete, open.req_id(), 2),
        )?;
        assert!(!has_handler(&worker));
        Ok(())
    }

    #[test]
    fn rdma_data_plane_write_read_and_progress_reconcile_end_to_end() -> FsResult<()> {
        use crate::worker::rdma::RdmaWorkerPlane;
        use curvine_proto::{RdmaRailEndpointProto, RdmaRemoteTokenProto};
        use curvine_rdma::{
            BackendKind, EndpointSide, MrPool, MrPoolConfig, RdmaBackend, TcpRmaBackend,
        };
        use std::net::{IpAddr, Ipv4Addr};

        let conf = ClusterConf {
            format_worker: true,
            worker: WorkerConf {
                dir_reserved: "0".to_string(),
                data_dir: vec!["[MEM:64MB]../testing/worker-handler-rdma-e2e".to_string()],
                ..WorkerConf::default()
            },
            ..ClusterConf::default()
        };
        let _worker = Worker::with_conf(conf.clone())?;
        let rt = Arc::new(AsyncRuntime::new("worker-rdma-e2e", 2, 2));
        let service = WorkerService::with_conf(&conf, rt.clone(), "test-session".to_string())
            .map_err(FsError::from)?;

        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let worker_backend = Arc::new(TcpRmaBackend::new("w-e2e", lo, lo, 1));
        let mut mr_cfg = MrPoolConfig::new(4 * 1024 * 1024, 1024 * 1024);
        mr_cfg.hugepage = false;
        let worker_pool = Arc::new(MrPool::new(worker_backend.as_ref(), mr_cfg.clone()).unwrap());
        let plane = RdmaWorkerPlane::from_components(
            BackendKind::TcpRma,
            worker_backend,
            worker_pool,
            1024 * 1024,
            4,
            false,
        )
        .map_err(FsError::from)?;

        let mut handler = service.get_message_handler(None);
        handler
            .store
            .set_rdma_mr_pool_bytes(plane.mr_pool_total_bytes());
        handler.rdma_plane = Some(Arc::clone(&plane));
        let handler = Arc::new(handler);

        // Client side backend & pool.
        let client_backend = Arc::new(TcpRmaBackend::new("c-e2e", lo, lo, 1));
        let client_pool = Arc::new(MrPool::new(client_backend.as_ref(), mr_cfg).unwrap());
        let client_pending = client_backend
            .prepare_endpoint(0, EndpointSide::Initiator)
            .unwrap();
        let c_rail = client_backend.rails()[0].clone();

        let boot_msg = build_msg(
            RpcCode::RdmaBootstrap,
            RequestStatus::Rpc,
            RdmaBootstrapRequest {
                client_name: "client-rdma".to_string(),
                backend: "tcp-rma".to_string(),
                client_boot_epoch: 100,
                client_rails: vec![RdmaRailEndpointProto {
                    rail_index: Some(0),
                    device_name: Some(c_rail.device_name),
                    link_layer: Some(1),
                    numa_node: c_rail.numa_node,
                    subnet_prefix: Some(c_rail.gid.to_vec()),
                    handshake_blob: Some(client_pending.local_handshake().to_vec()),
                }],
                component_info: Some(sample_component_info()),
            },
        );
        assert!(handler.is_sync(&boot_msg));
        let boot_reply = handler.handle(&boot_msg)?;
        boot_reply.check_error_ext::<FsError>()?;
        let boot_resp: RdmaBootstrapResponse = boot_reply.parse_header()?;
        assert!(boot_resp.accepted);
        let client_ep = rt
            .block_on(
                client_pending
                    .activate(boot_resp.worker_rails[0].handshake_blob.as_deref().unwrap()),
            )
            .unwrap();

        let block_len = 8192 + 1234i64;
        let block = ExtendedBlock::new(88, 0, StorageType::Mem, FileType::File);
        let write_req_id = 500i64;
        let session_nonce = 0xfeed_face_cafe_beefu64;

        let open_w = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Open)
            .req_id(write_req_id)
            .seq_id(0)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(block.clone()),
                off: 0,
                block_size: 1024 * 1024,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 1024 * 1024,
                pipeline_stream: Vec::new(),
                component_info: Some(sample_component_info()),
            })
            .build();
        assert!(handler.is_sync(&open_w));
        send(&handler, &open_w)?;

        // Prepare two client slices: slice 0 (8192B), slice 1 (1234B) and submit seq 1 out of order!
        let payload0: Vec<u8> = (0..8192usize).map(|i| (i % 251) as u8).collect();
        let payload1: Vec<u8> = (0..1234usize).map(|i| ((i * 3) % 251) as u8).collect();

        let mut lease0 = rt.block_on(client_pool.acquire()).unwrap();
        lease0.as_mut_slice()[..8192].copy_from_slice(&payload0);
        let (_b0, h0) = lease0.into_bytes_with_handle(8192).unwrap();
        let op0 = h0.begin_remote(Arc::clone(&client_ep)).unwrap();
        let tok0 = unsafe { op0.remote_token_for_read(session_nonce, 0).unwrap() };

        let mut lease1 = rt.block_on(client_pool.acquire()).unwrap();
        lease1.as_mut_slice()[..1234].copy_from_slice(&payload1);
        let (_b1, h1) = lease1.into_bytes_with_handle(1234).unwrap();
        let op1 = h1.begin_remote(Arc::clone(&client_ep)).unwrap();
        let tok1 = unsafe { op1.remote_token_for_read(session_nonce, 1).unwrap() };

        let make_write_msg = |seq: i32, off: i64, tok: curvine_rdma::RemoteToken, crc: u32| {
            Builder::new()
                .code(RpcCode::WriteBlock)
                .request(RequestStatus::Running)
                .req_id(write_req_id)
                .seq_id(seq)
                .proto_header(DataHeaderProto {
                    offset: off,
                    flush: true,
                    is_last: false,
                    rdma_token: Some(RdmaRemoteTokenProto {
                        addr: tok.addr,
                        len: tok.len,
                        session_nonce: tok.session_nonce,
                        seq_id: tok.seq_id,
                        rail_rkeys: tok
                            .rail_rkeys
                            .iter()
                            .map(|r| curvine_proto::RdmaRailRkeyProto {
                                rail_index: r.rail_index,
                                rkey: r.rkey,
                            })
                            .collect(),
                        preferred_rail: tok.preferred_rail,
                    }),
                    rdma_actual_len: None,
                    chunk_crc32c: Some(crc),
                })
                .build()
        };

        let m1 = make_write_msg(1, 8192, tok1, crc32c::crc32c(&payload1));
        let m0 = make_write_msg(0, 0, tok0, crc32c::crc32c(&payload0));
        assert!(!handler.is_sync(&m0));
        assert!(!handler.is_sync(&m1));

        rt.block_on(async {
            let h_a = Arc::clone(&handler);
            let t1 = tokio::spawn(async move { h_a.async_handle(m1).await });
            tokio::task::yield_now().await;
            let r0 = handler.async_handle(m0).await.unwrap();
            r0.check_error_ext::<FsError>().unwrap();
            let r1 = t1.await.unwrap().unwrap();
            r1.check_error_ext::<FsError>().unwrap();
        });
        op0.finish();
        op1.finish();

        // QueryWriteProgress reflects durable position & sequence id.
        let qp_msg = Builder::new()
            .code(RpcCode::QueryWriteProgress)
            .request(RequestStatus::Rpc)
            .req_id(write_req_id)
            .seq_id(2)
            .proto_header(QueryWriteProgressRequest {
                block_id: block.id,
                session_nonce,
                req_id: write_req_id,
            })
            .build();
        assert!(handler.is_sync(&qp_msg));
        let qp_reply = handler.handle(&qp_msg)?;
        qp_reply.check_error_ext::<FsError>()?;
        let qp: QueryWriteProgressResponse = qp_reply.parse_header()?;
        assert!(qp.found);
        assert_eq!(qp.durable_pos, block_len);
        assert_eq!(qp.last_seq_id, 1);
        assert!(!qp.aborted);

        // Commit written block.
        let mut commit_block = block.clone();
        commit_block.len = block_len;
        let commit_w = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Complete)
            .req_id(write_req_id)
            .seq_id(3)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(commit_block),
                off: 0,
                block_size: 1024 * 1024,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 1024 * 1024,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        send(&handler, &commit_w)?;

        // Read back via RDMA push-write (`RDMA_WRITE` + `0B SEND_WITH_IMM`) with short tail!
        let read_req_id = 600i64;
        let open_r = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Open)
            .req_id(read_req_id)
            .seq_id(0)
            .proto_header(BlockReadRequest {
                id: block.id,
                off: 0,
                len: block_len,
                chunk_size: 1024 * 1024,
                short_circuit: false,
                enable_read_ahead: false,
                read_ahead_len: 0,
                drop_cache_len: 0,
                component_info: None,
            })
            .build();
        send(&handler, &open_r)?;

        client_ep.post_recv_imm(2).unwrap();
        let recv_lease = rt.block_on(client_pool.acquire()).unwrap();
        let remote_write_lease = recv_lease
            .expose_for_remote_write(Arc::clone(&client_ep), 1024 * 1024, session_nonce, 7)
            .unwrap();
        let rtok = unsafe { remote_write_lease.token() }.clone();
        let read_run = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Running)
            .req_id(read_req_id)
            .seq_id(7)
            .proto_header(DataHeaderProto {
                offset: 0,
                flush: false,
                is_last: false,
                rdma_token: Some(RdmaRemoteTokenProto {
                    addr: rtok.addr,
                    len: rtok.len,
                    session_nonce: rtok.session_nonce,
                    seq_id: rtok.seq_id,
                    rail_rkeys: rtok
                        .rail_rkeys
                        .iter()
                        .map(|r| curvine_proto::RdmaRailRkeyProto {
                            rail_index: r.rail_index,
                            rkey: r.rkey,
                        })
                        .collect(),
                    preferred_rail: rtok.preferred_rail,
                }),
                rdma_actual_len: None,
                chunk_crc32c: None,
            })
            .build();
        assert!(!handler.is_sync(&read_run));

        let read_reply = rt.block_on(handler.async_handle(read_run))?;
        read_reply.check_error_ext::<FsError>()?;
        let reply_hdr: DataHeaderProto = read_reply.parse_header()?;
        assert_eq!(reply_hdr.rdma_actual_len, Some(block_len as u32));
        assert!(reply_hdr.is_last);

        let imm = rt.block_on(client_ep.recv_imm()).unwrap();
        assert_eq!(imm.seq_id, 7);
        let received_bytes = unsafe { remote_write_lease.assume_remote_write_finished() }
            .into_bytes(block_len as usize)
            .unwrap();
        assert_eq!(&received_bytes[..8192], payload0.as_slice());
        assert_eq!(&received_bytes[8192..], payload1.as_slice());
        assert_eq!(
            reply_hdr.chunk_crc32c,
            Some(crc32c::crc32c(&received_bytes))
        );

        // Mismatched session_nonce within the same ReadBlock session must be rejected.
        let bad_nonce_lease = rt.block_on(client_pool.acquire()).unwrap();
        let bad_nonce_remote = bad_nonce_lease
            .expose_for_remote_write(Arc::clone(&client_ep), 4096, session_nonce ^ 1, 9)
            .unwrap();
        let bad_rtok = unsafe { bad_nonce_remote.token() }.clone();
        let bad_read_run = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Running)
            .req_id(read_req_id)
            .seq_id(9)
            .proto_header(DataHeaderProto {
                offset: 0,
                flush: false,
                is_last: false,
                rdma_token: Some(RdmaRemoteTokenProto {
                    addr: bad_rtok.addr,
                    len: bad_rtok.len,
                    session_nonce: bad_rtok.session_nonce,
                    seq_id: bad_rtok.seq_id,
                    rail_rkeys: bad_rtok
                        .rail_rkeys
                        .iter()
                        .map(|r| curvine_proto::RdmaRailRkeyProto {
                            rail_index: r.rail_index,
                            rkey: r.rkey,
                        })
                        .collect(),
                    preferred_rail: bad_rtok.preferred_rail,
                }),
                rdma_actual_len: None,
                chunk_crc32c: None,
            })
            .build();
        let bad_read_err = rt
            .block_on(handler.async_handle(bad_read_run))?
            .check_error_ext::<FsError>()
            .unwrap_err();
        assert!(bad_read_err.to_string().contains("session_nonce mismatch"));
        // Server rejected before any RDMA_WRITE DMA; disarm remote lease without draining `client_ep`.
        let untouched = unsafe { bad_nonce_remote.assume_remote_write_finished() };
        drop(untouched);

        let close_r = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Complete)
            .req_id(read_req_id)
            .seq_id(8)
            .build();
        send(&handler, &close_r)?;
        drop((_b0, _b1, received_bytes));

        // Also test failing write_rdma_chunk + Cancel progress preservation:
        let fail_block = ExtendedBlock::new(89, 0, StorageType::Mem, FileType::File);
        let fail_req_id = 700i64;
        let fail_nonce = 0x1234_5678_9abc_def0u64;
        let open_f = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Open)
            .req_id(fail_req_id)
            .seq_id(0)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(fail_block.clone()),
                off: 0,
                block_size: 8192,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 8192,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        send(&handler, &open_f)?;
        let mut fl0 = rt.block_on(client_pool.acquire()).unwrap();
        fl0.as_mut_slice()[..4096].fill(0xAB);
        let (_fb0, fh0) = fl0.into_bytes_with_handle(4096).unwrap();
        let fop0 = fh0.begin_remote(Arc::clone(&client_ep)).unwrap();
        let ftok0 = unsafe { fop0.remote_token_for_read(fail_nonce, 0).unwrap() };
        let fm0 = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(fail_req_id)
            .seq_id(0)
            .proto_header(DataHeaderProto {
                offset: 0,
                flush: false,
                is_last: false,
                rdma_token: Some(RdmaRemoteTokenProto {
                    addr: ftok0.addr,
                    len: ftok0.len,
                    session_nonce: ftok0.session_nonce,
                    seq_id: ftok0.seq_id,
                    rail_rkeys: ftok0
                        .rail_rkeys
                        .iter()
                        .map(|r| curvine_proto::RdmaRailRkeyProto {
                            rail_index: r.rail_index,
                            rkey: r.rkey,
                        })
                        .collect(),
                    preferred_rail: ftok0.preferred_rail,
                }),
                rdma_actual_len: None,
                chunk_crc32c: None,
            })
            .build();
        rt.block_on(handler.async_handle(fm0))?
            .check_error_ext::<FsError>()?;
        fop0.finish();
        drop(_fb0);

        // Cancel must record aborted=true in ProgressRing even though session closes.
        let cancel_f = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Cancel)
            .req_id(fail_req_id)
            .seq_id(1)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(fail_block.clone()),
                off: 0,
                block_size: 8192,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 8192,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        send(&handler, &cancel_f)?;
        let qf_msg = Builder::new()
            .code(RpcCode::QueryWriteProgress)
            .request(RequestStatus::Rpc)
            .req_id(fail_req_id)
            .seq_id(2)
            .proto_header(QueryWriteProgressRequest {
                block_id: fail_block.id,
                session_nonce: fail_nonce,
                req_id: fail_req_id,
            })
            .build();
        let qf_reply = handler.handle(&qf_msg)?;
        let qf: QueryWriteProgressResponse = qf_reply.parse_header()?;
        assert!(qf.found);
        assert!(qf.aborted);
        assert_eq!(qf.durable_pos, 4096);

        // Storage write failure inside write_rdma_chunk must also abort session so Complete fails.
        let oob_block = ExtendedBlock::new(90, 0, StorageType::Mem, FileType::File);
        let oob_req_id = 701i64;
        let oob_nonce = 0x5566_7788u64;
        let open_oob = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Open)
            .req_id(oob_req_id)
            .seq_id(0)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(oob_block.clone()),
                off: 0,
                block_size: 4096,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 4096,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        send(&handler, &open_oob)?;
        let mut ol0 = rt.block_on(client_pool.acquire()).unwrap();
        ol0.as_mut_slice()[..4096].fill(0xCD);
        let (_ob0, oh0) = ol0.into_bytes_with_handle(4096).unwrap();
        let oop0 = oh0.begin_remote(Arc::clone(&client_ep)).unwrap();
        let otok0 = unsafe { oop0.remote_token_for_read(oob_nonce, 0).unwrap() };
        let bad_off_msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(oob_req_id)
            .seq_id(0)
            .proto_header(DataHeaderProto {
                offset: 8192,
                flush: false,
                is_last: false,
                rdma_token: Some(RdmaRemoteTokenProto {
                    addr: otok0.addr,
                    len: otok0.len,
                    session_nonce: otok0.session_nonce,
                    seq_id: otok0.seq_id,
                    rail_rkeys: otok0
                        .rail_rkeys
                        .iter()
                        .map(|r| curvine_proto::RdmaRailRkeyProto {
                            rail_index: r.rail_index,
                            rkey: r.rkey,
                        })
                        .collect(),
                    preferred_rail: otok0.preferred_rail,
                }),
                rdma_actual_len: None,
                chunk_crc32c: None,
            })
            .build();
        assert!(rt
            .block_on(handler.async_handle(bad_off_msg))?
            .check_error_ext::<FsError>()
            .is_err());
        oop0.finish();
        drop(_ob0);
        let oob_q = Builder::new()
            .code(RpcCode::QueryWriteProgress)
            .request(RequestStatus::Rpc)
            .req_id(oob_req_id)
            .seq_id(1)
            .proto_header(QueryWriteProgressRequest {
                block_id: oob_block.id,
                session_nonce: oob_nonce,
                req_id: oob_req_id,
            })
            .build();
        let oob_q_resp: QueryWriteProgressResponse = handler.handle(&oob_q)?.parse_header()?;
        assert!(oob_q_resp.found && oob_q_resp.aborted);
        let commit_oob = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Complete)
            .req_id(oob_req_id)
            .seq_id(2)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(ExtendedBlock {
                    len: 0,
                    ..oob_block.clone()
                }),
                off: 0,
                block_size: 4096,
                short_circuit: false,
                client_name: "client-rdma".to_string(),
                chunk_size: 4096,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        assert!(send(&handler, &commit_oob).is_err());
        let _ = send(
            &handler,
            &Builder::new()
                .code(RpcCode::WriteBlock)
                .request(RequestStatus::Cancel)
                .req_id(oob_req_id)
                .seq_id(3)
                .proto_header(BlockWriteRequest {
                    block: ProtoUtils::extend_block_to_pb(ExtendedBlock {
                        len: 0,
                        ..oob_block
                    }),
                    off: 0,
                    block_size: 4096,
                    short_circuit: false,
                    client_name: "client-rdma".to_string(),
                    chunk_size: 4096,
                    pipeline_stream: Vec::new(),
                    component_info: None,
                })
                .build(),
        );

        rt.block_on(async {
            client_ep.trigger_drain_and_close();
            client_ep.wait_drained().await;
            if let Some(c) = handler.rdma_conn.lock().take() {
                c.close_all();
            }
        });
        Ok(())
    }
}
