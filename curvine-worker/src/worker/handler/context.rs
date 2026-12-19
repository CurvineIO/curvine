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

pub use crate::worker::session::{DirWriteMetrics, ReadContext, WriteContext};
use curvine_error::FsResult;
use curvine_model::ProtoUtils;
use curvine_proto::{BlockReadRequest, BlockWriteRequest, ExtendedBlockProto};
use curvine_rpc::message::Message;

impl WriteContext {
    pub fn from_req(msg: &Message) -> FsResult<Self> {
        let req: BlockWriteRequest = msg.parse_header()?;
        Ok(Self::from_block(
            req.block,
            msg.req_id(),
            req.chunk_size,
            req.short_circuit,
            req.off,
            req.block_size,
        ))
    }

    pub(super) fn from_block(
        block: ExtendedBlockProto,
        req_id: i64,
        chunk_size: i32,
        short_circuit: bool,
        off: i64,
        block_size: i64,
    ) -> Self {
        Self {
            block: ProtoUtils::extend_block_from_pb(block),
            req_id,
            chunk_size,
            short_circuit,
            off,
            block_size,
            dir_id: 0,
            dir_metrics: None,
        }
    }
}

impl ReadContext {
    pub fn from_req(msg: &Message) -> FsResult<Self> {
        let req: BlockReadRequest = msg.parse_header()?;
        let context = Self {
            block_id: req.id,
            chunk_size: req.chunk_size,
            req_id: msg.req_id(),
            short_circuit: req.short_circuit,
            off: req.off,
            len: req.len,
            enable_read_ahead: req.enable_read_ahead,
            read_ahead_len: req.read_ahead_len,
            drop_cache_len: req.drop_cache_len,
            dir_id: 0,
        };

        Ok(context)
    }
}
