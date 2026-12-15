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

use std::sync::Arc;

use curvine_config::ClusterConf;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::RpcCode;
use curvine_model::{
    TransferCommand, TransferKind, TransferState, TransferTaskReportInfo, TransferTaskResult,
    WorkerTaskProgress, WorkerTaskState,
};
use curvine_net::net::NodeAddr;
use curvine_proto::{
    CancelTransferRequest, CancelTransferResponse, GetTransferStatusRequest,
    GetTransferStatusResponse, ListTransferTenantsRequest, ListTransferTenantsResponse,
    ListTransfersRequest, ListTransfersResponse, RetryTransferRequest,
    SetTransferConcurrencyTargetRequest, SetTransferConcurrencyTargetResponse,
    SubmitTransferRequest, SubmitTransferResponse, SyncTransferWorkerRequest,
    SyncTransferWorkerResponse, TransferConcurrencyRequest, TransferConcurrencyResponse,
    TransferProgressProto, TransferTaskReportRequest, TransferTaskReportResponse,
    WatchTransferRequest, WatchTransferResponse,
};
use curvine_rpc::client::ClusterConnector;
use curvine_runtime::runtime::Runtime;

use curvine_client_core::file::FsContext;

const TRANSFER_PROTOCOL_VERSION: u32 = 1;
const TRANSFER_FILES_PROTOCOL_VERSION: u32 = 2;

#[derive(Clone)]
pub struct TransferClient {
    connector: Arc<ClusterConnector>,
}

impl TransferClient {
    pub fn with_context(context: &Arc<FsContext>) -> FsResult<Self> {
        Self::with_endpoints(
            context.conf().client_rpc_conf(),
            context.clone_runtime(),
            transfer_endpoints(context),
        )
    }

    pub fn with_endpoint(context: &Arc<FsContext>, endpoint: impl Into<String>) -> FsResult<Self> {
        Self::with_report_endpoints(context, vec![endpoint.into()])
    }

    pub fn with_report_endpoints(
        context: &Arc<FsContext>,
        endpoints: Vec<String>,
    ) -> FsResult<Self> {
        Self::with_endpoints(
            context.conf().client_rpc_conf(),
            context.clone_runtime(),
            endpoints,
        )
    }

    pub fn with_rt(conf: &ClusterConf, rt: Arc<Runtime>) -> FsResult<Self> {
        Self::with_endpoints(
            conf.client_rpc_conf(),
            rt,
            transfer_endpoints_from_conf(conf),
        )
    }

    fn with_endpoints(
        conf: curvine_rpc::client::ClientConf,
        rt: Arc<Runtime>,
        endpoints: Vec<String>,
    ) -> FsResult<Self> {
        let connector = ClusterConnector::with_rt(conf, rt);
        for endpoint in endpoints {
            connector.add_node(NodeAddr::from_str(endpoint)?)?;
        }
        Ok(Self {
            connector: Arc::new(connector),
        })
    }

    pub async fn load_hint_limit(&self) -> FsResult<Option<usize>> {
        let reply = self
            .list(None, None, None, None, None, Some(1), None)
            .await?;
        Ok(reply.supports_batch_load.unwrap_or(false).then(|| {
            usize::try_from(reply.max_load_hints.unwrap_or(u64::MAX))
                .unwrap_or(usize::MAX)
                .max(1)
        }))
    }

    pub async fn submit_load_hints(
        &self,
        request: curvine_proto::SubmitLoadHintsRequest,
    ) -> FsResult<curvine_proto::SubmitLoadHintsResponse> {
        self.connector
            .proto_rpc::<_, _, FsError>(RpcCode::SubmitLoadHints, request)
            .await
    }

    pub async fn submit(&self, command: TransferCommand) -> FsResult<SubmitTransferResponse> {
        let req = SubmitTransferRequest {
            kind: transfer_kind_code(command.kind),
            source_path: command.source_path.clone(),
            target_path: command.target_path.clone(),
            client_request_id: command.client_request_id.clone(),
            submitter: command.submitter.clone(),
            tenant: command.tenant.clone(),
            command: serde_json::to_vec(&command).map_err(|e| FsError::common(e.to_string()))?,
            protocol_version: Some(if command.files.is_empty() {
                TRANSFER_PROTOCOL_VERSION
            } else {
                TRANSFER_FILES_PROTOCOL_VERSION
            }),
        };
        self.connector
            .proto_rpc::<_, SubmitTransferResponse, FsError>(RpcCode::SubmitTransfer, req)
            .await
    }

    pub async fn status(&self, job_id: impl AsRef<str>) -> FsResult<GetTransferStatusResponse> {
        self.status_page(job_id, None, None).await
    }

    /// Status without enumerating tasks: enough for job-level polling.
    pub async fn status_summary(
        &self,
        job_id: impl AsRef<str>,
    ) -> FsResult<GetTransferStatusResponse> {
        let req = GetTransferStatusRequest {
            job_id: job_id.as_ref().to_string(),
            page_size: None,
            page_token: None,
            include_tasks: Some(false),
        };
        self.connector
            .proto_rpc::<_, GetTransferStatusResponse, FsError>(RpcCode::GetTransferStatus, req)
            .await
    }

    pub async fn retry(&self, job_id: impl AsRef<str>) -> FsResult<SubmitTransferResponse> {
        let req = RetryTransferRequest {
            job_id: job_id.as_ref().to_string(),
        };
        self.connector
            .proto_rpc::<_, SubmitTransferResponse, FsError>(RpcCode::RetryTransfer, req)
            .await
    }

    pub async fn status_page(
        &self,
        job_id: impl AsRef<str>,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<GetTransferStatusResponse> {
        let req = GetTransferStatusRequest {
            job_id: job_id.as_ref().to_string(),
            page_size,
            page_token,
            include_tasks: None,
        };
        self.connector
            .proto_rpc::<_, GetTransferStatusResponse, FsError>(RpcCode::GetTransferStatus, req)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn list(
        &self,
        kind: Option<TransferKind>,
        state: Option<TransferState>,
        submitter: Option<String>,
        tenant: Option<String>,
        path: Option<String>,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<ListTransfersResponse> {
        let req = ListTransfersRequest {
            kind: kind.map(transfer_kind_code),
            state: state.map(transfer_state_code),
            page_size,
            page_token,
            submitter,
            tenant,
            path,
        };
        self.connector
            .proto_rpc::<_, ListTransfersResponse, FsError>(RpcCode::ListTransfers, req)
            .await
    }

    pub async fn list_tenants(
        &self,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<ListTransferTenantsResponse> {
        let req = ListTransferTenantsRequest {
            page_size,
            page_token,
        };
        self.connector
            .proto_rpc::<_, ListTransferTenantsResponse, FsError>(RpcCode::ListTransferTenants, req)
            .await
    }

    pub async fn watch(
        &self,
        job_id: impl AsRef<str>,
        since_updated_at: Option<u64>,
        page_size: Option<u32>,
        page_token: Option<String>,
    ) -> FsResult<WatchTransferResponse> {
        let req = WatchTransferRequest {
            job_id: job_id.as_ref().to_string(),
            since_updated_at,
            page_size,
            page_token,
        };
        self.connector
            .proto_rpc::<_, WatchTransferResponse, FsError>(RpcCode::WatchTransfer, req)
            .await
    }

    pub async fn cancel(
        &self,
        job_id: impl AsRef<str>,
        run_id: Option<u64>,
    ) -> FsResult<CancelTransferResponse> {
        let req = CancelTransferRequest {
            job_id: job_id.as_ref().to_string(),
            run_id,
        };
        self.connector
            .proto_rpc::<_, CancelTransferResponse, FsError>(RpcCode::CancelTransfer, req)
            .await
    }

    pub async fn report_task(
        &self,
        job_id: impl AsRef<str>,
        task_id: impl AsRef<str>,
        info: &TransferTaskReportInfo,
        progress: WorkerTaskProgress,
    ) -> FsResult<bool> {
        self.report_task_with_result(job_id, task_id, info, progress, None)
            .await
    }

    pub async fn report_task_with_result(
        &self,
        job_id: impl AsRef<str>,
        task_id: impl AsRef<str>,
        info: &TransferTaskReportInfo,
        progress: WorkerTaskProgress,
        result: Option<TransferTaskResult>,
    ) -> FsResult<bool> {
        let (result_inline, result_ref, result_size) = TransferTaskResult::into_wire_fields(result);
        let req = TransferTaskReportRequest {
            job_id: job_id.as_ref().to_string(),
            run_id: info.run_id,
            task_id: task_id.as_ref().to_string(),
            attempt_id: info.attempt_id,
            worker_id: info.worker_id,
            worker_session_id: info.worker_session_id.clone(),
            state: transfer_task_state_code(progress.state),
            progress: TransferProgressProto {
                loaded_size: progress.loaded_size,
                total_size: progress.total_size,
                update_time: progress.update_time,
                message: progress.message,
                total_files: None,
                loaded_files: None,
                skipped_files: None,
                skipped_size: None,
            },
            protocol_version: Some(TRANSFER_PROTOCOL_VERSION),
            result_inline,
            result_ref,
            result_size,
        };
        let response = self
            .connector
            .proto_rpc::<_, TransferTaskReportResponse, FsError>(RpcCode::ReportTransferTask, req)
            .await?;
        Ok(response.accepted)
    }

    /// Report this worker's transfer admission state and receive its quota.
    pub async fn sync_worker(
        &self,
        req: SyncTransferWorkerRequest,
    ) -> FsResult<SyncTransferWorkerResponse> {
        self.connector
            .proto_rpc::<_, SyncTransferWorkerResponse, FsError>(RpcCode::SyncTransferWorker, req)
            .await
    }

    /// Read the cluster-wide transfer budget; a request with fields set
    /// changes those limits first.
    pub async fn concurrency(
        &self,
        req: TransferConcurrencyRequest,
    ) -> FsResult<TransferConcurrencyResponse> {
        self.connector
            .proto_rpc::<_, TransferConcurrencyResponse, FsError>(RpcCode::TransferConcurrency, req)
            .await
    }

    /// Debugging aid, not configuration: set the budget the probe is at,
    /// once. The answer carries the state of the budget after that.
    pub async fn set_concurrency_target(
        &self,
        req: SetTransferConcurrencyTargetRequest,
    ) -> FsResult<SetTransferConcurrencyTargetResponse> {
        self.connector
            .proto_rpc::<_, SetTransferConcurrencyTargetResponse, FsError>(
                RpcCode::SetTransferConcurrencyTarget,
                req,
            )
            .await
    }
}

fn transfer_endpoints(context: &Arc<FsContext>) -> Vec<String> {
    transfer_endpoints_from_conf(context.conf())
}

fn transfer_endpoints_from_conf(conf: &ClusterConf) -> Vec<String> {
    if !conf.transfer.endpoints.is_empty() {
        return conf.transfer.endpoints.clone();
    }
    // Embedded transfer runs inside the master, so the master RPC endpoint is
    // the transfer endpoint when no dedicated transfer endpoints are set.
    conf.master_nodes()
        .into_iter()
        .map(|node| node.to_string())
        .collect()
}

fn transfer_kind_code(kind: TransferKind) -> i32 {
    kind as i32
}

fn transfer_state_code(state: TransferState) -> i32 {
    state as i32
}

fn transfer_task_state_code(state: WorkerTaskState) -> i32 {
    match state {
        WorkerTaskState::Pending | WorkerTaskState::UNKNOWN => 1,
        WorkerTaskState::Loading => 2,
        WorkerTaskState::Completed => 3,
        // Job-level PartialSuccess has no task-level counterpart; report as failed.
        WorkerTaskState::Failed | WorkerTaskState::PartialSuccess => 4,
        WorkerTaskState::Canceled => 5,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_transfer_endpoints_target_the_master_rpc_address() {
        let mut conf = ClusterConf::default();
        conf.master.hostname = "master-01.example".to_string();
        conf.master.rpc_port = 8995;
        conf.client.master_addrs.clear();

        assert!(conf.transfer.endpoints.is_empty());
        assert_eq!(
            transfer_endpoints_from_conf(&conf),
            vec!["master-01.example:8995"]
        );
    }

    #[test]
    fn empty_transfer_endpoints_follow_all_configured_masters() {
        let mut conf = ClusterConf::default();
        conf.client.master_addrs = vec![
            curvine_net::net::InetAddr::new("master-01.example", 8995),
            curvine_net::net::InetAddr::new("master-02.example", 8995),
        ];

        assert_eq!(
            transfer_endpoints_from_conf(&conf),
            vec!["master-01.example:8995", "master-02.example:8995"]
        );
    }

    #[test]
    fn configured_transfer_endpoints_are_used_as_is() {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![
            "transfer-01.example:9010".to_string(),
            "transfer-02.example:9010".to_string(),
        ];

        assert_eq!(
            transfer_endpoints_from_conf(&conf),
            vec!["transfer-01.example:9010", "transfer-02.example:9010"]
        );
    }

    #[test]
    fn configured_endpoints_are_returned_unchanged() {
        let mut conf = ClusterConf::default();
        conf.transfer.hostname = "transfer-0".to_string();
        let endpoints = vec!["t1:8997".to_string(), "t2:8998".to_string()];
        conf.transfer.endpoints = endpoints.clone();
        assert_eq!(transfer_endpoints_from_conf(&conf), endpoints);
    }

    #[test]
    fn every_task_state_maps_to_its_report_code() {
        let expected = [
            (WorkerTaskState::UNKNOWN, 1),
            (WorkerTaskState::Pending, 1),
            (WorkerTaskState::Loading, 2),
            (WorkerTaskState::Completed, 3),
            (WorkerTaskState::Failed, 4),
            (WorkerTaskState::Canceled, 5),
            // Job-level only: the transfer service hears it as a failure.
            (WorkerTaskState::PartialSuccess, 4),
        ];
        for (state, code) in expected {
            assert_eq!(transfer_task_state_code(state), code, "{state:?}");
        }
    }
}
