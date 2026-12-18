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

use crate::master::replication::master_replication_manager::MasterReplicationManager;
use crate::master::RpcContext;
use curvine_core_error::CommonResult;
use curvine_core_error::ErrorImpl;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_proto::{ReportBlockReplicationRequest, ReportBlockReplicationResponse};
use curvine_rpc::handler::MessageHandler;
use curvine_rpc::message::Message;
use log::warn;
use std::sync::Arc;

#[derive(Clone)]
pub struct MasterReplicationHandler {
    manager: Arc<MasterReplicationManager>,
}

impl MasterReplicationHandler {
    pub fn new(manager: Arc<MasterReplicationManager>) -> Self {
        Self { manager }
    }

    pub(crate) fn is_active_target(&self, block_id: i64, worker_id: u32) -> bool {
        self.manager.is_active_target(block_id, worker_id)
    }

    pub fn report_under_replicated_blocks(
        &self,
        worker_id: u32,
        block_ids: Vec<i64>,
    ) -> CommonResult<()> {
        self.manager
            .report_under_replicated_blocks(worker_id, block_ids)
    }

    pub fn report_replication_result(&self, ctx: &mut RpcContext<'_>) -> FsResult<Message> {
        let req: ReportBlockReplicationRequest = ctx.parse_header()?;
        // todo: error handling
        let response = match self.manager.finish_replicated_block(req) {
            Ok(_) => ReportBlockReplicationResponse {
                success: true,
                message: None,
            },
            Err(e) => ReportBlockReplicationResponse {
                success: false,
                message: e.to_string().into(),
            },
        };
        ctx.response(response)
    }
}

impl MessageHandler for MasterReplicationHandler {
    type Error = FsError;

    fn handle(&self, msg: &Message) -> FsResult<Message> {
        let code = RpcCode::from(msg.code());

        // Create RpcContext
        let mut rpc_context = RpcContext::new(msg);
        let ctx = &mut rpc_context;

        let response = match code {
            RpcCode::ReportBlockReplicationResult => self.report_replication_result(ctx),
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
