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

use crate::master::RpcContext;
use crate::worker::replication::worker_replication_manager::WorkerReplicationManager;
use curvine_core_error::ErrorImpl;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_proto::{
    PrepareReplicationRequest, ReconcileReplicationRequest, SubmitBlockReplicationRequest,
    SubmitBlockReplicationResponse,
};
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::Message;
use log::warn;

#[derive(Clone)]
pub struct WorkerReplicationHandler {
    manager: WorkerReplicationManager,
}

impl WorkerReplicationHandler {
    pub fn new(manager: &WorkerReplicationManager) -> Self {
        Self {
            manager: manager.clone(),
        }
    }

    pub fn accept_job(&self, ctx: &mut RpcContext<'_>) -> FsResult<Message> {
        let req: SubmitBlockReplicationRequest = ctx.parse_header()?;
        if RpcCode::from(ctx.msg.code()) == RpcCode::SubmitFencedReplication
            && (req.target_token.is_none()
                || req.attempt_id.is_none()
                || req.job_timeout_ms.is_none())
        {
            return curvine_core_error::err_box!(
                "fenced replication requires token, attempt and deadline"
            );
        }
        let attempt_id = req.attempt_id.clone();
        let response = match self.manager.accept_job(req.into()) {
            Ok(_) => SubmitBlockReplicationResponse {
                success: true,
                message: None,
                attempt_id,
            },
            Err(e) => SubmitBlockReplicationResponse {
                success: false,
                message: e.to_string().into(),
                attempt_id,
            },
        };
        ctx.response(response)
    }
}

impl MessageHandler for WorkerReplicationHandler {
    type Error = FsError;
    type CompioState = ();

    fn handle(&self, msg: &Message) -> FsResult<Message> {
        let code = RpcCode::from(msg.code());

        let mut rpc_context = RpcContext::new(msg);
        let ctx = &mut rpc_context;

        let response = match code {
            RpcCode::SubmitBlockReplicationJob | RpcCode::SubmitFencedReplication => {
                self.accept_job(ctx)
            }
            RpcCode::PrepareReplication => {
                let req: PrepareReplicationRequest = ctx.parse_header()?;
                let block_id = req.block_id;
                let response = self.manager.target.prepare(req)?;
                crate::fault_point! {
                    sync,
                    name: "worker.replication.prepared",
                    description: "after reserving the target but before returning its token",
                    context: {"block_id" => block_id},
                    return_error: |fault| curvine_core_error::err_box!("{}", fault.message),
                }
                let _ = block_id;
                ctx.response(response)
            }
            RpcCode::ReconcileReplication => {
                let req: ReconcileReplicationRequest = ctx.parse_header()?;
                let block_id = req.block_id;
                let released = req.release;
                let response = self.manager.target.reconcile(req)?;
                if released && response.storage_type.is_some() {
                    self.manager.queue_finalized_replica_report(block_id);
                }
                crate::fault_point! {
                    sync,
                    name: "worker.replication.reconciled",
                    description: "after revoking the target but before returning cleanup evidence",
                    context: {"block_id" => block_id},
                    return_error: |fault| curvine_core_error::err_box!("{}", fault.message),
                }
                let _ = block_id;
                ctx.response(response)
            }
            RpcCode::WriteReplicationBlock => self.manager.target.write(msg),
            _ => Err(FsError::Common(ErrorImpl::with_source(
                format!("Unsupported operation: {:?}", code).into(),
            ))),
        };

        // Record the request processing status
        if let Err(ref e) = response {
            warn!("Request {:?} failed: {}", code, e);
        }

        response
    }
}
