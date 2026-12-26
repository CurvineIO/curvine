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
use crate::worker::handler::ReadContext;
use crate::worker::session::BlockReadSession;
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsResult;
use curvine_proto::{BlockReadResponse, DataHeaderProto};
use curvine_rpc::message::{Builder, Message, RequestStatus};

pub struct ReadHandler {
    pub(crate) session: BlockReadSession,
    pub(crate) rdma_nonce: Option<u64>,
}

impl ReadHandler {
    pub const MAX_READ_AHEAD: i64 = BlockReadSession::MAX_READ_AHEAD;

    pub fn new(store: BlockStore) -> CommonResult<Self> {
        Ok(Self {
            session: BlockReadSession::new(store)?,
            rdma_nonce: None,
        })
    }

    pub(crate) fn bind_rdma_nonce(&mut self, req_id: i64, session_nonce: u64) -> FsResult<()> {
        self.session.check_open_req_id(req_id)?;
        match self.rdma_nonce {
            Some(bound) if bound == session_nonce => Ok(()),
            Some(bound) => err_box!(
                "rdma read session_nonce mismatch on req_id {}: expected {}, actual {}",
                req_id,
                bound,
                session_nonce
            ),
            None => {
                self.rdma_nonce = Some(session_nonce);
                Ok(())
            }
        }
    }

    pub fn open(&mut self, msg: &Message) -> FsResult<Message> {
        self.rdma_nonce = None;
        let opened = self.session.open(ReadContext::from_req(msg)?)?;
        let response = BlockReadResponse {
            id: opened.id,
            len: opened.len,
            path: opened.path,
            storage_type: opened.storage_type.into(),
        };
        Ok(Builder::success(msg).proto_header(response).build())
    }

    pub fn read(&mut self, msg: &Message) -> FsResult<Message> {
        let region = self.session.read_chunk(|| {
            if msg.header_len() == 0 {
                return Ok(None);
            }
            let header: DataHeaderProto = msg.parse_header()?;
            super::worker_handler::reject_rdma_data_header_fields(&header)?;
            Ok(Some(header.offset))
        })?;
        Ok(msg.success_with_data(None, region))
    }

    pub fn complete(&mut self, msg: &Message) -> FsResult<Message> {
        self.session.complete(msg.req_id())?;
        Ok(msg.success())
    }

    pub fn handle(&mut self, msg: &Message) -> FsResult<Message> {
        let request_status = msg.request_status();

        match request_status {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read(msg),

            RequestStatus::Complete => self.complete(msg),

            _ => err_box!("Unsupported request type"),
        }
    }
}
