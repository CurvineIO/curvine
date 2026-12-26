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
use crate::worker::replication::worker_replication_handler::WorkerReplicationHandler;
use crate::worker::task::TaskManager;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_model::{
    CompatibilityPolicy, CompatibilityVerdict, TransferKind, TransferTaskInfo, TransferTaskResult,
};
use curvine_proto::*;
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::{Builder, Message, RequestStatus, ResponseStatus};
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

    // Keep the existing synchronous before_dispatch fault point (including
    // its blocking delay) on the old path in fault-injection builds.
    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    fn is_sync(&self, msg: &Message) -> bool {
        !self.store.has_file_io_ring()
            || !Self::is_owned_read_frame(msg)
            || !matches!(self.handler.lock().as_ref(), Some((id, BlockHandler::Reader(reader))) if *id == msg.req_id() && reader.can_read_owned())
    }

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    async fn async_handle(&self, msg: Message) -> FsResult<Message> {
        if !Self::is_owned_read_frame(&msg) {
            return err_box!("not an owned read frame");
        }
        let active = {
            let mut slot = self.handler.lock();
            slot.take_if(|handler| matches!(handler, (id, BlockHandler::Reader(reader)) if *id == msg.req_id() && reader.can_read_owned()))
        };
        let Some((id, BlockHandler::Reader(mut reader))) = active else {
            return err_box!("no active owned read session");
        };

        // The worker uses StreamHandler: it awaits this reply and sends it
        // before dispatching another frame. A cancelled stream drops the
        // session; the executor still drains any accepted read.
        let result = reader.read_owned(&msg).await;
        let _ = self
            .handler
            .lock()
            .replace((id, BlockHandler::Reader(reader)));
        Ok(result.unwrap_or_else(|err| msg.error_ext(&err)))
    }

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    fn buffered_batch_limit(&self, request: &Message) -> usize {
        if self.store.has_file_io_ring() && Self::is_owned_read_frame(request) {
            if let Some((id, BlockHandler::Reader(reader))) = self.handler.lock().as_ref() {
                if *id == request.req_id() {
                    return reader.buffered_batch_limit(request);
                }
            }
        }
        1
    }

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    async fn handle_buffered_batch(&self, requests: Vec<Message>) -> Vec<Message> {
        let active = self.handler.lock().take_if(
            |handler| matches!(handler, (id, BlockHandler::Reader(reader)) if requests.iter().all(|request| request.req_id() == *id) && reader.can_read_owned()),
        );
        let Some((id, BlockHandler::Reader(mut reader))) = active else {
            return requests
                .iter()
                .map(|request| request.error_ext(&FsError::common("no active owned read session")))
                .collect();
        };
        let responses = reader.read_buffered_batch(&requests).await;
        self.handler
            .lock()
            .replace((id, BlockHandler::Reader(reader)));
        responses
    }

    #[cfg(target_os = "linux")]
    fn handle_mut(&self, msg: &mut Message) -> FsResult<Message> {
        #[cfg(test)]
        if self.store.copied_tcp_write_control {
            return self.handle(msg);
        }
        if self.store.has_file_io_ring()
            && RpcCode::from(msg.code()) == RpcCode::WriteBlock
            && msg.request_status() == RequestStatus::Running
            && matches!(msg.data, curvine_io::DataSlice::Buffer(_))
        {
            // The TCP receiver produces BytesMut. Freeze before the borrowed
            // handler boundary so staging can share the allocation with Compio.
            msg.data = std::mem::replace(&mut msg.data, curvine_io::DataSlice::Empty).freeze();
        }
        self.handle(msg)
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
                // write handler and observes any latched abort or rollback.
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
}

impl WorkerHandler {
    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    fn is_owned_read_frame(msg: &Message) -> bool {
        RpcCode::from(msg.code()) == RpcCode::ReadBlock
            && msg.request_status() == RequestStatus::Running
            && msg.header_len() == 0
            && msg.data.is_empty()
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
        let status = msg.request_status();

        if status != RequestStatus::Open {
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

        // WriteBlock Running is the batch flush alias, not a way to close a
        // batch. Reject before dispatch or replacement so neither handler can
        // act on the batch's pending blocks using a single-block frame.
        if code == RpcCode::WriteBlock
            && matches!(handler.as_ref(), Some((_, BlockHandler::BatchWriter(_))))
            && matches!(status, RequestStatus::Complete | RequestStatus::Cancel)
        {
            return err_box!("use WriteBlocksBatch to complete or cancel a batch write");
        }

        let matches_active = handler
            .as_ref()
            .is_some_and(|(_, active)| Self::handler_matches_code(active, code, status));
        // A continuation must not replace a live batch or staged writer.
        // An Open can still start a new stream; stateless terminal handling
        // on idle connections is unchanged.
        if status != RequestStatus::Open
            && handler.is_some()
            && !matches_active
            && (code == RpcCode::WriteBlocksBatch
                || matches!(handler.as_ref(), Some((_, BlockHandler::BatchWriter(_))))
                || matches!(handler.as_ref(), Some((_, BlockHandler::Writer(writer))) if writer.file.as_ref().is_some_and(|file| file.is_owned())))
        {
            return err_box!(
                "request {:?}/{:?} does not match the active handler",
                code,
                status
            );
        }

        if status == RequestStatus::Open || !matches_active {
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
    fn handler_matches_code(handler: &BlockHandler, code: RpcCode, status: RequestStatus) -> bool {
        matches!(
            (handler, code, status),
            (BlockHandler::Writer(_), RpcCode::WriteBlock, _)
                | (BlockHandler::Reader(_), RpcCode::ReadBlock, _)
                | (BlockHandler::BatchWriter(_), RpcCode::WriteBlocksBatch, _)
                | (
                    BlockHandler::BatchWriter(_),
                    RpcCode::WriteBlock,
                    RequestStatus::Running
                )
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
        worker_handler_with_uring(name, false)
    }

    fn worker_handler_with_uring(name: &str, enable_io_uring: bool) -> FsResult<WorkerHandler> {
        let conf = ClusterConf {
            format_worker: true,
            worker: WorkerConf {
                dir_reserved: "0".to_string(),
                data_dir: vec![format!("[MEM:1KB]../testing/worker-handler-{name}")],
                enable_io_uring,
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

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    fn check_owned_read_dispatch(enable_io_uring: bool) -> FsResult<()> {
        use super::BlockHandler;
        use curvine_runtime::runtime::RpcRuntime;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let worker = worker_handler_with_uring(
            if enable_io_uring {
                "owned-read-ring"
            } else {
                "owned-read-default"
            },
            enable_io_uring,
        )?;
        if enable_io_uring {
            // This control asserts completed ring reads, not the inline
            // page-cache path that intentionally skips the ring.
            worker.store.disable_cached_reads_for_test();
        }
        let data = b"abcdefghijk";
        let mut block = ExtendedBlock::new(74, 128, StorageType::Mem, FileType::File);
        let meta = worker.store.open_block(&block)?;
        let mut writer = worker.store.open_writer(&meta, 0)?;
        writer.write_region(&DataSlice::bytes(bytes::Bytes::from_static(data)))?;
        writer.flush()?;
        drop(writer);
        block.len = data.len() as i64;
        worker.store.finalize_block(&block)?;

        let ring_read_bytes = Arc::new(AtomicUsize::new(0));
        worker.store.observe_uring_bytes({
            let ring_read_bytes = ring_read_bytes.clone();
            move |read, _| {
                ring_read_bytes.fetch_add(read, Ordering::Relaxed);
            }
        });
        let open_frame = |chunk_size, enable_read_ahead| {
            Builder::new()
                .code(RpcCode::ReadBlock)
                .request(RequestStatus::Open)
                .req_id(1)
                .proto_header(BlockReadRequest {
                    id: block.id,
                    off: 2,
                    len: block.len,
                    chunk_size,
                    enable_read_ahead,
                    read_ahead_len: 128,
                    ..Default::default()
                })
                .build()
        };
        let open = open_frame(3, false);
        assert!(worker.is_sync(&open));
        send(&worker, &open)?;
        {
            let mut handler = worker.handler.lock();
            let Some((_, BlockHandler::Reader(reader))) = handler.as_mut() else {
                panic!("read open did not install a reader");
            };
            // Worker::get_conf() is process-wide. Set the session policy before
            // Open, where it decides whether to pin a descriptor for owned I/O.
            for (sendfile, read_ahead, chunk_size) in
                [(true, false, 3), (false, true, 3), (false, false, 2 << 20)]
            {
                reader.enable_send_file = sendfile;
                reader.open(&open_frame(chunk_size, read_ahead))?;
                assert!(!reader.can_read_owned());
                assert!(!reader
                    .file
                    .as_mut()
                    .unwrap()
                    .as_local_mut()
                    .unwrap()
                    .has_owned_positional_reader());
            }
            reader.enable_send_file = false;
            reader.open(&open)?;
        }

        // Neither a stale async frame nor a stale synchronous seek may
        // consume bytes from the session now using this connection.
        for seek in [false, true] {
            let mut stale = Builder::new()
                .code(RpcCode::ReadBlock)
                .request(RequestStatus::Running)
                .req_id(2);
            if seek {
                stale = stale.proto_header(DataHeaderProto {
                    offset: 7,
                    ..Default::default()
                });
            }
            let stale = stale.build();
            assert!(worker.is_sync(&stale));
            let error = worker.handle(&stale).unwrap_err();
            assert!(error.to_string().contains("Session req_id mismatch"));
            assert!(!has_handler(&worker));
            assert_eq!(ring_read_bytes.load(Ordering::Relaxed), 0);
            send(&worker, &open)?;
            let mut handler = worker.handler.lock();
            let Some((_, BlockHandler::Reader(reader))) = handler.as_mut() else {
                panic!("read open did not install a reader");
            };
            reader.enable_send_file = false;
            reader.open(&open)?;
        }

        let mut expected_ring_bytes = 0;
        for (offset, force_blocking, expected) in [
            (None, false, &b"cde"[..]),
            (None, true, &b"fgh"[..]),
            (Some(1), false, &b"bcd"[..]),
            (None, false, &b"efg"[..]),
            (None, false, &b"hij"[..]),
            (None, false, &b"k"[..]),
        ] {
            let mut req = Builder::new()
                .code(RpcCode::ReadBlock)
                .request(RequestStatus::Running)
                .req_id(1);
            if let Some(offset) = offset {
                req = req.proto_header(DataHeaderProto {
                    offset,
                    ..Default::default()
                });
            }
            let req = req.build();
            let sync = !enable_io_uring || offset.is_some();
            assert_eq!(
                worker.is_sync(&req),
                sync,
                "ring fallback must not pass the ring arm"
            );
            let owned = !sync && !force_blocking;
            let response = if owned {
                worker.rt.block_on(worker.async_handle(req))?
            } else {
                worker.handle(&req)?
            };
            response.check_error_ext::<FsError>()?;
            assert_eq!(matches!(response.data, DataSlice::Bytes(_)), owned);
            assert_eq!(response.data.as_slice(), expected);
            if owned {
                expected_ring_bytes += expected.len();
            }
            assert_eq!(
                ring_read_bytes.load(Ordering::Relaxed),
                expected_ring_bytes,
                "synchronous reads must not submit ring I/O"
            );
        }
        // Reopen the same range and check the byte/sequence boundaries when three
        // requests already reside in the receive buffer.
        if enable_io_uring {
            {
                let mut handlers = worker.handler.lock();
                let Some((_, BlockHandler::Reader(reader))) = handlers.as_mut() else {
                    unreachable!()
                };
                reader.open(&open)?;
            }
            let frame = |seq| {
                Builder::new()
                    .code(RpcCode::ReadBlock)
                    .request(RequestStatus::Running)
                    .req_id(1)
                    .seq_id(seq)
                    .build()
            };
            assert_eq!(worker.buffered_batch_limit(&frame(1)), 3);
            let replies = worker
                .rt
                .block_on(worker.handle_buffered_batch((1..=3).map(frame).collect()));
            assert_eq!(replies.len(), 3);
            for (i, (reply, expected)) in replies.iter().zip(b"cdefghijk".chunks(3)).enumerate() {
                assert!(reply.is_success());
                assert_eq!(reply.seq_id(), i as i32 + 1);
                assert_eq!(reply.data.as_slice(), expected);
            }
            assert_eq!(worker.buffered_batch_limit(&frame(4)), 1);
            let mut handlers = worker.handler.lock();
            let Some((_, BlockHandler::Reader(reader))) = handlers.as_mut() else {
                unreachable!()
            };
            reader.open(&open_frame(128 * 1024, false))?;
            assert_eq!(reader.buffered_batch_limit(&frame(1)), 1);
            reader.open(&open)?;
            let path = reader.file.as_ref().unwrap().path();
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)?
                .set_len(5)?;
            drop(handlers);

            // A short combined read must still return its readable first frame.
            let replies = worker
                .rt
                .block_on(worker.handle_buffered_batch((1..=3).map(frame).collect()));
            assert_eq!(replies.len(), 3);
            assert!(replies[0].is_success());
            assert_eq!(replies[0].data.as_slice(), b"cde");
            assert!(!replies[1].is_success());
            assert!(!replies[2].is_success());
            assert_eq!(
                ring_read_bytes.load(Ordering::Relaxed),
                expected_ring_bytes + 12
            );
        }
        let complete = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Complete)
            .req_id(1)
            .build();
        assert!(worker.is_sync(&complete));
        send(&worker, &complete)?;
        assert!(!has_handler(&worker));
        Ok(())
    }

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    #[test]
    fn default_read_dispatch_stays_blocking() -> FsResult<()> {
        check_owned_read_dispatch(false)
    }

    #[cfg(all(target_os = "linux", not(feature = "fault-injection")))]
    #[test]
    #[ignore = "requires a real io_uring executor; fallback must not pass"]
    fn real_owned_read_dispatch_preserves_cursor_and_blocking_seek() -> FsResult<()> {
        check_owned_read_dispatch(true)
    }

    #[test]
    fn write_block_terminal_frames_leave_batch_writer_intact() -> FsResult<()> {
        let worker = worker_handler("batch-flush-alias")?;
        let block = ExtendedBlock::new(73, 0, StorageType::Mem, FileType::File);
        let block_proto = ProtoUtils::extend_block_to_pb(block.clone());
        send(
            &worker,
            &build_msg(
                RpcCode::WriteBlocksBatch,
                RequestStatus::Open,
                BlocksBatchWriteRequest {
                    blocks: vec![block_proto.clone()],
                    block_size: 4,
                    req_id: 1,
                    chunk_size: 4,
                    ..Default::default()
                },
            ),
        )?;
        for status in [RequestStatus::Complete, RequestStatus::Cancel] {
            let error = send(&worker, &write_frame(&block, status, 2)).unwrap_err();
            assert!(error.to_string().contains("use WriteBlocksBatch"));
        }
        for status in [RequestStatus::Running, RequestStatus::Complete] {
            let wrong_code = build_msg(RpcCode::ReadBlock, status, DataHeaderProto::default());
            let error = send(&worker, &wrong_code).unwrap_err();
            assert!(error
                .to_string()
                .contains("does not match the active handler"));
        }

        send(
            &worker,
            &build_msg(
                RpcCode::WriteBlock,
                RequestStatus::Running,
                DataHeaderProto {
                    flush: true,
                    ..Default::default()
                },
            ),
        )?;
        send(
            &worker,
            &build_msg(
                RpcCode::WriteBlocksBatch,
                RequestStatus::Complete,
                BlocksBatchCommitRequest {
                    blocks: vec![block_proto],
                    block_size: 4,
                    req_id: 1,
                    ..Default::default()
                },
            ),
        )?;
        assert!(worker.store.get_block(block.id)?.is_final());
        assert!(!has_handler(&worker));
        Ok(())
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
        let wrong_code = build_msg(
            RpcCode::WriteBlocksBatch,
            RequestStatus::Running,
            FilesBatchWriteRequest::default(),
        );
        assert!(send(&worker, &wrong_code).is_err());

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
}
