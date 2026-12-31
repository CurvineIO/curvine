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
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::worker::handler::ReadHandler;
use crate::worker::replication::worker_replication_handler::WorkerReplicationHandler;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::worker::storage::PositionalRead;
use crate::worker::task::TaskManager;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::worker::Worker;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_io::{IOError, IOResult};
use curvine_model::{
    CompatibilityPolicy, CompatibilityVerdict, TransferKind, TransferTaskInfo, TransferTaskResult,
};
use curvine_proto::*;
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::{Builder, Message, RequestStatus, ResponseStatus};
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_rpc::server::{CompioConnectionIo, CompioDispatch, CompioFileReport};
use curvine_runtime::common::SerdeUtils;
use curvine_runtime::runtime::Runtime;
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

/// What a Compio shard keeps for one connection between requests.
#[cfg(all(feature = "compio-net", target_os = "linux"))]
#[derive(Default)]
pub struct CompioReadState {
    /// A linked splice read whose response is being sent.
    linked: Option<LinkedRead>,
}

/// The read cursor moves once the whole response of this read has been sent.
#[cfg(all(feature = "compio-net", target_os = "linux"))]
struct LinkedRead {
    request: Message,
    read: PositionalRead,
    /// What became of the file, which is read while the response is sent.
    file: CompioFileReport,
}

pub struct WorkerHandler {
    pub store: BlockStore,
    pub handler: FastMutex<Option<(i64, BlockHandler)>>,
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
    /// Compatibility policy applied to client peers on this data connection.
    /// Built once per worker from `worker.compatibility` config and shared
    /// with every per-connection handler through an `Arc` (no per-connection
    /// deep copy); diagnose by default so old clients are never rejected
    /// without explicit configuration.
    pub compatibility_policy: Arc<CompatibilityPolicy>,
    pub client_addr: String,
}

impl MessageHandler for WorkerHandler {
    type Error = FsError;
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    type CompioState = CompioReadState;
    #[cfg(not(all(feature = "compio-net", target_os = "linux")))]
    type CompioState = ();

    fn handle(&self, msg: &Message) -> FsResult<Message> {
        self.before_dispatch(msg)?;
        let code = RpcCode::from(msg.code());

        match code {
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
                    let _ = handler.take();
                };

                res
            }
        }
    }

    /// Block reads are served on the connection's shard; everything else goes to
    /// `handle` on the Tokio runtime.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    async fn compio_handle(
        &self,
        msg: Message,
        io: &CompioConnectionIo,
        state: &mut CompioReadState,
    ) -> FsResult<CompioDispatch> {
        if RpcCode::from(msg.code()) != RpcCode::ReadBlock {
            // Only from a client that reuses a read connection for something
            // else. It may replace the read session, whose file is then stale.
            io.clear_file();
            Worker::get_metrics()?.compio_forwarded_requests.inc();
            return Ok(CompioDispatch::Forward(msg));
        }
        let reply = match msg.request_status() {
            RequestStatus::Running => self.read_on_shard(msg, io, state).await,
            status => self
                .session_on_shard(&msg, status, io)
                .map(CompioDispatch::Handled),
        };
        // A request of another session ends this one, whose file must not stay
        // open. After any other error the session goes on.
        if reply.is_err() && self.handler.lock().is_none() {
            io.clear_file();
        }
        reply
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn compio_complete(&self, sent: &IOResult<()>, state: &mut CompioReadState) -> IOResult<()> {
        let Some(linked) = state.linked.take() else {
            return Ok(());
        };
        self.finish_linked_read(linked, sent)
            .map_err(|error| IOError::create(error.to_string()))
    }

    /// The file of a linked read could not be read. The client gets the error,
    /// and the session goes on, as after any other failed read.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn compio_abort_pending(&self, error: &IOError, state: &mut CompioReadState) -> IOResult<()> {
        let Some(linked) = state.linked.take() else {
            return Ok(());
        };
        let record = || -> FsResult<()> {
            Worker::get_metrics()?
                .compio_linked_splice_read_failures
                .inc();
            self.with_reader(&linked.request, |reader| {
                reader.record_file_error(error);
                Ok(())
            })
        };
        record().map_err(|error| IOError::create(error.to_string()))
    }
}

impl WorkerHandler {
    /// What every request passes before its business handler.
    fn before_dispatch(&self, msg: &Message) -> FsResult<()> {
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

        // Record the client's component info on this connection (best-effort;
        // running data frames carry no version payload and legacy clients omit
        // the field entirely). In enforce mode an incompatible peer is
        // rejected here, on the first data-plane open frame.
        self.record_peer_component_info(msg)
    }

    /// Open, complete or cancel a read session on the shard thread. These do no
    /// data I/O, but opening looks the block up and opens its file.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn session_on_shard(
        &self,
        msg: &Message,
        status: RequestStatus,
        io: &CompioConnectionIo,
    ) -> FsResult<Message> {
        if status == RequestStatus::Open {
            io.clear_file();
        }
        let response = self.handle(msg)?;
        if response.response_status() != ResponseStatus::Success {
            return Ok(response);
        }
        if status == RequestStatus::Open {
            if let Some(file) = self.with_reader(msg, |reader| reader.local_file())? {
                io.attach_file(file);
                Worker::get_metrics()?.compio_read_sessions.inc();
            }
        } else {
            io.clear_file();
        }
        Ok(response)
    }

    /// One chunk of the open session, read or spliced on the shard's ring. The
    /// session lock is not held across the file I/O.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    async fn read_on_shard(
        &self,
        request: Message,
        io: &CompioConnectionIo,
        state: &mut CompioReadState,
    ) -> FsResult<CompioDispatch> {
        let msg = &request;
        self.before_dispatch(msg)?;
        let read = self.with_reader(msg, |reader| reader.plan_read(msg))?;
        // Not the wait for the shard's limits, which would look like a slow disk.
        let used_us = || io.last_read_time().as_micros() as u64;

        let mut failed = None;
        if io.splice_enabled() && read.is_splicable() {
            let response = msg.success();
            let (offset, len) = (read.device_offset(), read.device_len());
            let linked = io.linked_splice_enabled();
            let staged = if linked {
                io.link_local_file(&response, offset, len).await
            } else {
                io.splice_local_file(&response, offset, len).await
            };
            match staged {
                Ok(Some(spliced)) => {
                    if spliced.from_cache() {
                        Worker::get_metrics()?.compio_cached_splice_read_count.inc();
                    }
                    // A linked response reads the file while it is sent. Any
                    // other one, also from `link_local_file`, has read it.
                    match spliced.file_report() {
                        Some(file) => {
                            state.linked = Some(LinkedRead {
                                request,
                                read,
                                file,
                            })
                        }
                        None => self.with_reader(msg, |reader| {
                            reader.finish_sent_read(msg, read, used_us(), true)
                        })?,
                    }
                    return Ok(CompioDispatch::Splice(spliced));
                }
                Ok(None) => Worker::get_metrics()?.compio_splice_read_fallbacks.inc(),
                Err(error) => failed = Some(error),
            }
        }

        // A range in the sparse tail, or one already verified, has no bytes to
        // read, but its response still counts against the byte budget.
        let data = match failed {
            Some(error) => Err(error),
            None => {
                io.read_local_file(read.device_offset(), read.device_len(), read.response_len())
                    .await
            }
        };
        let response =
            self.with_reader(msg, |reader| reader.finish_read(msg, read, data, used_us()))?;
        Ok(CompioDispatch::Handled(response))
    }

    /// The second half of a linked read, once its response has been sent or
    /// has failed to be.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn finish_linked_read(&self, linked: LinkedRead, sent: &IOResult<()>) -> FsResult<()> {
        let metrics = Worker::get_metrics()?;
        if sent.is_err() {
            // The peer is gone, so the disk is not to blame.
            metrics.compio_linked_splice_read_failures.inc();
            return Ok(());
        }
        let file = linked.file.get();
        let buffered = file.is_some_and(|file| file.buffered);
        // Without the wait for the peer, which would look like a slow disk.
        let used_us = file.map_or(0, |file| file.time.as_micros() as u64);
        self.with_reader(&linked.request, |reader| {
            reader.finish_sent_read(&linked.request, linked.read, used_us, !buffered)
        })?;
        if buffered {
            metrics.compio_splice_read_fallbacks.inc();
        } else {
            metrics.compio_linked_splice_read_count.inc();
        }
        Ok(())
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn with_reader<T>(
        &self,
        msg: &Message,
        f: impl FnOnce(&mut ReadHandler) -> FsResult<T>,
    ) -> FsResult<T> {
        let mut session = self.handler.lock();
        if msg.request_status() == RequestStatus::Open {
            // `handle` has just installed the session; do not replace it.
            return match session.as_mut() {
                Some((_, BlockHandler::Reader(reader))) => f(reader),
                _ => err_box!("no read session is open"),
            };
        }
        match self.get_handler(msg, &mut session)? {
            BlockHandler::Reader(reader) => f(reader),
            _ => err_box!("no read session is open"),
        }
    }

    /// Whether the RPC code belongs to the block data plane (the only codes
    /// whose open frames carry peer metadata). Transfer/task control RPCs are
    /// excluded so they never resolve the connection peer.
    fn is_data_plane_code(code: RpcCode) -> bool {
        matches!(
            code,
            RpcCode::WriteBlock | RpcCode::ReadBlock | RpcCode::WriteBlocksBatch
        )
    }

    /// Decide the connection peer state for a frame, without mutating
    /// anything. Returns `None` when the frame does not participate in peer
    /// resolution (running/commit frames, non-data-plane RPCs); otherwise the
    /// resolved state — `Known` when the open frame carried `component_info`,
    /// `Legacy` when it did not. Pure, so the one-time resolution behavior is
    /// unit-testable without a full `WorkerHandler`.
    fn resolve_connection_peer(msg: &Message) -> Option<ConnectionPeer> {
        // Resolution happens on the data-plane open frame only: it is the
        // first frame a data connection carries and the only one guaranteed to
        // report peer metadata. Running frames carry payload data and commit
        // frames repeat metadata already seen on open, so they never resolve.
        if msg.request_status() != RequestStatus::Open
            || !Self::is_data_plane_code(RpcCode::from(msg.code()))
        {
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
    use curvine_rpc::message::{Builder, RequestStatus};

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

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    #[test]
    fn a_linked_read_is_committed_only_once_its_response_is_sent() -> FsResult<()> {
        use super::{CompioReadState, LinkedRead};
        use crate::worker::Worker;
        use curvine_io::{IOError, IOResult};
        use curvine_rpc::server::{CompioFileRead, CompioFileReport};
        use std::time::Duration;

        let worker = worker_handler("linked-commit")?;
        let block = ExtendedBlock::new(81, 64, StorageType::Disk, FileType::File);
        send(&worker, &write_frame(&block, RequestStatus::Open, 1))?;
        let data = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(1)
            .seq_id(2)
            .data(DataSlice::Buffer(vec![7u8; 64].as_slice().into()))
            .build();
        send(&worker, &data)?;
        send(&worker, &write_frame(&block, RequestStatus::Complete, 3))?;

        let read_frame = |status: RequestStatus| {
            Builder::new()
                .code(RpcCode::ReadBlock)
                .request(status)
                .req_id(5)
                .seq_id(1)
        };
        let open = read_frame(RequestStatus::Open)
            .proto_header(BlockReadRequest {
                id: 81,
                len: 64,
                chunk_size: 16,
                ..Default::default()
            })
            .build();
        send(&worker, &open)?;
        let running = read_frame(RequestStatus::Running).build();
        let plan = || worker.with_reader(&running, |reader| reader.plan_read(&running));
        let dir = worker.with_reader(&running, |reader| {
            Ok(reader.context.as_ref().unwrap().dir_id.to_string())
        })?;

        let metrics = Worker::get_metrics()?;
        let counts = || {
            [
                metrics.compio_linked_splice_read_failures.get(),
                metrics.read_error_count.with_label_values(&[&dir]).get(),
                metrics.compio_linked_splice_read_count.get(),
                metrics.compio_splice_read_fallbacks.get(),
            ]
        };
        // Ends the next read, and returns what was counted for it.
        type End<'a> = &'a dyn Fn(&mut CompioReadState) -> IOResult<()>;
        let end_read = |buffered: bool, end: End| -> FsResult<[_; 4]> {
            let file = CompioFileReport::default();
            file.set(CompioFileRead {
                time: Duration::from_micros(7),
                buffered,
            })
            .unwrap();
            let mut state = CompioReadState {
                linked: Some(LinkedRead {
                    request: read_frame(RequestStatus::Running).build(),
                    read: plan()?,
                    file,
                }),
            };
            let before = counts();
            end(&mut state).unwrap();
            assert!(state.linked.is_none());
            let after = counts();
            Ok(std::array::from_fn(|i| after[i] - before[i]))
        };

        let sent = |state: &mut _| worker.compio_complete(&Ok(()), state);
        let not_sent =
            |state: &mut _| worker.compio_complete(&Err(IOError::create("not sent")), state);
        let unreadable =
            |state: &mut _| worker.compio_abort_pending(&IOError::create("EIO"), state);

        // The peer is gone: counted, and the disk is not blamed.
        assert_eq!(end_read(false, &not_sent)?, [1, 0, 0, 0]);
        assert_eq!(plan()?.device_offset(), 0, "the cursor moved");
        // The file failed.
        assert_eq!(end_read(false, &unreadable)?, [1, 1, 0, 0]);
        assert_eq!(plan()?.device_offset(), 0, "the cursor moved");

        assert_eq!(end_read(false, &sent)?, [0, 0, 1, 0]);
        assert_eq!(plan()?.device_offset(), 16);
        // Sent from a buffer, as the file could not be spliced.
        assert_eq!(end_read(true, &sent)?, [0, 0, 0, 1]);
        assert_eq!(plan()?.device_offset(), 32);
        Ok(())
    }
}
