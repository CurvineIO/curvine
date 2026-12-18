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

use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_model::{TransferState, TransferTaskCounts};
use curvine_proto::{
    CancelTransferRequest, CancelTransferResponse, GetTransferStatusRequest,
    GetTransferStatusResponse, ListTransferTenantsRequest, ListTransfersRequest,
    RetryTransferRequest, SetTransferConcurrencyTargetRequest, SubmitTransferRequest,
    SubmitTransferResponse, SyncTransferWorkerRequest, TransferConcurrencyRequest,
    TransferTaskReportRequest, TransferTaskReportResponse, WatchTransferRequest,
    WatchTransferResponse,
};
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::{Builder, Message};

use crate::transfer::{progress_to_proto, task_summary_to_proto, TransferService, TransferStore};

pub struct TransferHandler<S> {
    service: TransferService<S>,
}

impl<S> TransferHandler<S>
where
    S: TransferStore,
{
    pub fn new(service: TransferService<S>) -> Self {
        Self { service }
    }

    fn submit_transfer(&self, msg: &Message) -> FsResult<Message> {
        let req: SubmitTransferRequest = msg.parse_header()?;
        let job = self.service.submit_transfer(req)?;
        let response = SubmitTransferResponse {
            job_id: job.job_id,
            run_id: job.run_id,
            state: transfer_state_code(job.state),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn get_transfer_status(&self, msg: &Message) -> FsResult<Message> {
        let req: GetTransferStatusRequest = msg.parse_header()?;
        let (job, task_summary, tasks, next_page_token) = if req.include_tasks.unwrap_or(true) {
            self.service
                .get_transfer_status(&req.job_id, req.page_size, req.page_token)?
        } else {
            // Status-only poll: the job summary is enough; skip listing and
            // sorting every task.
            (
                self.service.get_transfer_metadata(&req.job_id)?,
                TransferTaskCounts::default(),
                Vec::new(),
                None,
            )
        };
        let response = GetTransferStatusResponse {
            job_id: job.job_id,
            run_id: job.run_id,
            state: transfer_state_code(job.state),
            progress: progress_to_proto(job.summary),
            tasks,
            next_page_token,
            kind: Some(job.kind as i32),
            source_path: Some(job.source_path),
            target_path: Some(job.target_path),
            submitter: Some(job.submitter),
            tenant: Some(job.tenant),
            created_at: Some(job.created_at),
            updated_at: Some(job.updated_at),
            owner: Some(job.owner),
            lease_epoch: Some(job.lease_epoch),
            lease_expire_at: Some(job.lease_expire_at),
            cv_metadata_epoch: job.cv_metadata_epoch,
            task_summary: req
                .include_tasks
                .unwrap_or(true)
                .then(|| task_summary_to_proto(task_summary)),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn retry_transfer(&self, msg: &Message) -> FsResult<Message> {
        let req: RetryTransferRequest = msg.parse_header()?;
        let job = self.service.retry_transfer(&req.job_id)?;
        let response = SubmitTransferResponse {
            job_id: job.job_id,
            run_id: job.run_id,
            state: transfer_state_code(job.state),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn list_transfers(&self, msg: &Message) -> FsResult<Message> {
        let req: ListTransfersRequest = msg.parse_header()?;
        let response = self.service.list_transfers(req)?;
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn list_transfer_tenants(&self, msg: &Message) -> FsResult<Message> {
        let req: ListTransferTenantsRequest = msg.parse_header()?;
        let response = self.service.list_tenant_summaries(req)?;
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn watch_transfer(&self, msg: &Message) -> FsResult<Message> {
        let req: WatchTransferRequest = msg.parse_header()?;
        let (job, task_summary, tasks, next_page_token, changed) = self.service.watch_transfer(
            &req.job_id,
            req.since_updated_at,
            req.page_size,
            req.page_token,
        )?;
        let response = WatchTransferResponse {
            job_id: job.job_id,
            run_id: job.run_id,
            state: transfer_state_code(job.state),
            progress: progress_to_proto(job.summary),
            tasks,
            next_page_token,
            updated_at: job.updated_at,
            changed,
            kind: Some(job.kind as i32),
            source_path: Some(job.source_path),
            target_path: Some(job.target_path),
            owner: Some(job.owner),
            lease_epoch: Some(job.lease_epoch),
            lease_expire_at: Some(job.lease_expire_at),
            cv_metadata_epoch: job.cv_metadata_epoch,
            task_summary: Some(task_summary_to_proto(task_summary)),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn cancel_transfer(&self, msg: &Message) -> FsResult<Message> {
        let req: CancelTransferRequest = msg.parse_header()?;
        let state = self.service.request_cancel(&req.job_id, req.run_id)?;
        let response = CancelTransferResponse {
            job_id: req.job_id,
            state: transfer_state_code(state),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn report_task(&self, msg: &Message) -> FsResult<Message> {
        let req: TransferTaskReportRequest = msg.parse_header()?;
        let accepted = self.service.report_task(req)?;
        let response = TransferTaskReportResponse { accepted };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn sync_worker(&self, msg: &Message) -> FsResult<Message> {
        let req: SyncTransferWorkerRequest = msg.parse_header()?;
        let response = self.service.sync_worker(req)?;
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn concurrency(&self, msg: &Message) -> FsResult<Message> {
        let req: TransferConcurrencyRequest = msg.parse_header()?;
        let response = self.service.concurrency_status(req)?;
        Ok(Builder::success(msg).proto_header(response).build())
    }

    fn set_concurrency_target(&self, msg: &Message) -> FsResult<Message> {
        let req: SetTransferConcurrencyTargetRequest = msg.parse_header()?;
        let response = self.service.set_concurrency_target(req)?;
        Ok(Builder::success(msg).proto_header(response).build())
    }
}

impl<S> MessageHandler for TransferHandler<S>
where
    S: TransferStore,
{
    type Error = FsError;

    fn handle(&self, msg: &Message) -> FsResult<Message> {
        match RpcCode::from(msg.code()) {
            RpcCode::SubmitTransfer => self.submit_transfer(msg),
            RpcCode::SubmitLoadHints => {
                let response = self.service.submit_load_hints(msg.parse_header()?)?;
                Ok(Builder::success(msg).proto_header(response).build())
            }
            RpcCode::GetTransferStatus => self.get_transfer_status(msg),
            RpcCode::RetryTransfer => self.retry_transfer(msg),
            RpcCode::ListTransfers => self.list_transfers(msg),
            RpcCode::WatchTransfer => self.watch_transfer(msg),
            RpcCode::CancelTransfer => self.cancel_transfer(msg),
            RpcCode::ReportTransferTask => self.report_task(msg),
            RpcCode::ListTransferTenants => self.list_transfer_tenants(msg),
            RpcCode::SyncTransferWorker => self.sync_worker(msg),
            RpcCode::TransferConcurrency => self.concurrency(msg),
            RpcCode::SetTransferConcurrencyTarget => self.set_concurrency_target(msg),
            code => Err(FsError::common(format!(
                "Unsupported transfer rpc code {}",
                code
            ))),
        }
    }
}

fn transfer_state_code(state: TransferState) -> i32 {
    state as i32
}
