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

#![allow(clippy::too_many_arguments)]

use crate::block::{
    BlockClientPool, BlockReadContext, CreateBatchBlockContext, CreateBlockContext,
};
use crate::file::FsContext;
use curvine_config::ClientConf;
use curvine_core_error::ErrorExt;
use curvine_core_error::{try_option_ref, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_model::ProtoUtils;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_proto::{
    BlockReadRequest, BlockReadResponse, BlockWriteRequest, BlockWriteResponse,
    BlocksBatchCommitRequest, BlocksBatchWriteRequest, BlocksBatchWriteResponse,
    ComponentInfoProto, DataHeaderProto, FileWriteData, FilesBatchWriteRequest,
};
use curvine_rpc::client::RpcClient;
use curvine_rpc::message::{Builder, Message, RequestStatus};
use curvine_runtime::common::LocalTime;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub struct BlockClient {
    replication_token: Option<(i64, String)>,
    client: Option<RpcClient>,
    // RPC idleness does not mean that a worker write lease has ended.
    // Set before opening/mutating a session, clear only after terminal success.
    write_session_pending: AtomicBool,
    client_name: String,
    timeout: Duration,
    pool: Option<Arc<BlockClientPool>>,
    worker_addr: WorkerAddress,
    uptime: u64,
    /// This client's structured component version, attached to data-plane
    /// requests on the reserved 1000+ range so workers can identify the peer
    /// per connection. Constant for the process, built once per client and
    /// cloned into each request. Legacy workers ignore the unknown field.
    component_info: ComponentInfoProto,
}

impl BlockClient {
    pub fn new(client: RpcClient, worker_addr: WorkerAddress, context: &FsContext) -> Self {
        Self {
            replication_token: None,
            client: Some(client),
            write_session_pending: AtomicBool::new(false),
            client_name: context.clone_client_name(),
            timeout: context.conf.client.data_timeout(),
            pool: None,
            worker_addr,
            uptime: LocalTime::mills(),
            component_info: ProtoUtils::component_version_to_pb(
                &curvine_sys::version::component_version("client"),
            ),
        }
    }

    pub fn set_pool(&mut self, pool: Arc<BlockClientPool>) {
        self.pool.replace(pool);
        self.uptime = LocalTime::mills();
    }

    pub fn clear_pool(&mut self) {
        self.pool.take();
    }

    pub fn worker_addr(&self) -> &WorkerAddress {
        &self.worker_addr
    }

    pub fn pool(&self) -> &Option<Arc<BlockClientPool>> {
        &self.pool
    }

    pub fn uptime(&self) -> u64 {
        self.uptime
    }

    pub fn set_uptime(&mut self) {
        self.uptime = LocalTime::mills();
    }

    pub fn is_active(&self) -> bool {
        self.client
            .as_ref()
            .is_some_and(|client| client.is_active())
    }

    /// Ready for a new pool owner: live, with no outstanding raw responses
    /// and no write session awaiting an acknowledged Complete/Cancel.
    pub fn is_reusable(&self) -> bool {
        !self.write_session_pending.load(Ordering::Relaxed)
            && self
                .client
                .as_ref()
                .is_some_and(|client| client.is_reusable())
    }

    // Local disk tasks use the same lease state as remote/batch RPC writers.
    // Relaxed atomics supply interior mutability for the existing &self interface;
    // it does not make a raw connection safe for concurrent operations.
    pub(crate) fn begin_write_session(&self) {
        self.write_session_pending.store(true, Ordering::Relaxed);
    }

    fn finish_write_session(
        &self,
        response: &Message,
        code: RpcCode,
        status: RequestStatus,
    ) -> FsResult<()> {
        if response.code() != i8::from(code) || response.request_status() != status {
            return Err(FsError::common(
                "Worker did not acknowledge the terminal write operation",
            ));
        }
        self.write_session_pending.store(false, Ordering::Relaxed);
        Ok(())
    }

    pub fn with_replication_token(mut self, block_id: i64, token: String) -> Self {
        self.replication_token = Some((block_id, token));
        self
    }

    /// Send one running read request without waiting; see [`Self::receive_read`].
    pub async fn send_read(
        &self,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> FsResult<()> {
        let client = try_option_ref!(self.client);
        let builder = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id);
        let msg = match header {
            Some(header) => builder.proto_header(header).build(),
            None => builder.build(),
        };
        if let Err(err) = client.timeout_send(self.timeout, msg).await {
            client.set_closed();
            return Err(FsError::from(err));
        }
        Ok(())
    }

    /// Receive the data for the oldest read sent with [`Self::send_read`].
    pub async fn receive_read(&self, req_id: i64, seq_id: i32) -> FsResult<DataSlice> {
        let client = try_option_ref!(self.client);
        let rep = match client.timeout_receive(self.timeout, req_id, seq_id).await {
            Ok(rep) => rep,
            Err(err) => {
                client.set_closed();
                return Err(FsError::from(err));
            }
        };
        match rep.check_error_ext::<FsError>() {
            Ok(_) => Ok(rep.data),
            Err(e) => Err(e.ctx(format!("rpc failed to worker {}", self.worker_addr))),
        }
    }

    fn wrap_replication(&self, mut msg: Message) -> Message {
        if let Some((block_id, token)) = &self.replication_token {
            if RpcCode::from(msg.code()) == RpcCode::WriteBlock {
                let envelope = curvine_proto::ReplicationWriteRequest {
                    block_id: *block_id,
                    token: token.clone(),
                    header: msg.header.take().map(|h| h.to_vec()).unwrap_or_default(),
                };
                msg.protocol.code = RpcCode::WriteReplicationBlock.into();
                msg = Builder::protocol(msg.protocol)
                    .proto_header(envelope)
                    .data(msg.data)
                    .build();
            }
        }
        msg
    }

    pub async fn rpc(&self, msg: Message) -> FsResult<Message> {
        let client = try_option_ref!(self.client);
        let rep_msg = match client
            .timeout_rpc(self.timeout, self.wrap_replication(msg))
            .await
        {
            Ok(rep_msg) => rep_msg,
            Err(err) => {
                client.set_closed();
                return Err(FsError::from(err));
            }
        };
        match rep_msg.check_error_ext::<FsError>() {
            Ok(_) => Ok(rep_msg),
            Err(e) => Err(e.ctx(format!("rpc failed to worker {}", self.worker_addr))),
        }
    }

    pub async fn write_block(
        &self,
        blk: &ExtendedBlock,
        off: i64,
        block_size: i64,
        req_id: i64,
        seq_id: i32,
        chunk_size: i32,
        short_circuit: bool,
        pipeline_stream: Vec<WorkerAddress>,
    ) -> FsResult<CreateBlockContext> {
        self.begin_write_session();
        let pipeline_stream = pipeline_stream
            .iter()
            .map(ProtoUtils::worker_address_to_pb)
            .collect();
        let header = BlockWriteRequest {
            block: ProtoUtils::extend_block_to_pb(blk.clone()),
            off,
            block_size,
            short_circuit,
            client_name: self.client_name.to_string(),
            chunk_size,
            pipeline_stream,
            component_info: Some(self.component_info.clone()),
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Open)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();

        let rep = self.rpc(msg).await?;
        let rep_header: BlockWriteResponse = rep.parse_header()?;

        let context = CreateBlockContext {
            id: rep_header.id,
            off: rep_header.off,
            block_size: rep_header.block_size,
            storage_type: StorageType::from(rep_header.storage_type),
            path: rep_header.path,
        };

        Ok(context)
    }

    pub async fn write_data(
        &self,
        buf: DataSlice,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> CommonResult<()> {
        self.begin_write_session();
        self.rpc(Self::data_frame(buf, req_id, seq_id, header))
            .await?;
        Ok(())
    }

    fn data_frame(
        buf: DataSlice,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> Message {
        let mut builder = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id)
            .data(buf);

        if let Some(header) = header {
            builder = builder.proto_header(header);
        }

        builder.build()
    }

    pub(super) async fn write_group(
        &mut self,
        chunks: Vec<DataSlice>,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> FsResult<()> {
        self.begin_write_session();
        // Cancellation or an error drops the socket with its outstanding reply.
        let client = self
            .client
            .take()
            .ok_or_else(|| FsError::common("write connection is closed"))?;
        let frame =
            self.wrap_replication(Self::data_frame(DataSlice::Empty, req_id, seq_id, header));
        let (client, reply) = client.rpc_gathered(self.timeout, &frame, &chunks).await?;
        reply
            .check_error_ext::<FsError>()
            .map_err(|e| e.ctx(format!("rpc failed to worker {}", self.worker_addr)))?;
        self.client = Some(client);
        Ok(())
    }

    pub async fn write_flush(&self, pos: i64, req_id: i64, seq_id: i32) -> CommonResult<()> {
        self.begin_write_session();
        let header = DataHeaderProto {
            offset: pos,
            flush: true,
            is_last: false,
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();
        let _ = self.rpc(msg).await?;
        Ok(())
    }

    // Write complete
    pub async fn write_commit(
        &self,
        block: &ExtendedBlock,
        off: i64,
        block_size: i64,
        req_id: i64,
        seq_id: i32,
        cancel: bool,
    ) -> FsResult<()> {
        self.begin_write_session();
        let header = BlockWriteRequest {
            block: ProtoUtils::extend_block_to_pb(block.clone()),
            off,
            block_size,
            client_name: self.client_name.to_string(),
            component_info: Some(self.component_info.clone()),
            ..Default::default()
        };

        let status = if cancel {
            RequestStatus::Cancel
        } else {
            RequestStatus::Complete
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(status)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();

        let response = FsContext::metrics_track("WriteCommitBlock", self.rpc(msg)).await?;
        let code = if self.replication_token.is_some() {
            RpcCode::WriteReplicationBlock
        } else {
            RpcCode::WriteBlock
        };
        self.finish_write_session(&response, code, status)
    }

    // Open a block.
    pub async fn open_block(
        &self,
        conf: &ClientConf,
        block: &ExtendedBlock,
        off: i64,
        len: i64,
        req_id: i64,
        seq_id: i32,
        short_circuit: bool,
    ) -> FsResult<BlockReadContext> {
        let request = BlockReadRequest {
            id: block.id,
            off,
            len,
            chunk_size: conf.read_chunk_size as i32,
            short_circuit,
            enable_read_ahead: conf.enable_read_ahead,
            read_ahead_len: conf.read_ahead_len,
            drop_cache_len: conf.drop_cache_len,
            component_info: Some(self.component_info.clone()),
        };

        let msg = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Open)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(request)
            .build();

        let rep = FsContext::metrics_track("OpenBlock", self.rpc(msg)).await?;
        let rep_header: BlockReadResponse = rep.parse_header()?;

        Ok(BlockReadContext::from_req(rep_header))
    }

    pub async fn read_commit(
        &self,
        block: &ExtendedBlock,
        req_id: i64,
        seq_id: i32,
    ) -> FsResult<()> {
        let request = BlockReadRequest {
            id: block.id,
            component_info: Some(self.component_info.clone()),
            ..Default::default()
        };

        let msg = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Complete)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(request)
            .build();

        let _ = FsContext::metrics_track("ReadCommitBlock", self.rpc(msg)).await?;
        Ok(())
    }

    pub async fn write_blocks_batch(
        &self,
        blocks: &[ExtendedBlock],
        off: i64,
        block_size: i64,
        req_id: i64,
        seq_id: i32,
        chunk_size: i32,
        short_circuit: bool,
    ) -> FsResult<CreateBatchBlockContext> {
        self.begin_write_session();
        let blocks_pb: Vec<_> = blocks
            .iter()
            .map(|block| ProtoUtils::extend_block_to_pb(block.clone()))
            .collect();

        let req_header = BlocksBatchWriteRequest {
            blocks: blocks_pb,
            off,
            block_size,
            req_id,
            seq_id,
            chunk_size,
            short_circuit,
            client_name: self.client_name.to_string(),
            component_info: Some(self.component_info.clone()),
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlocksBatch)
            .request(RequestStatus::Open)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(req_header)
            .build();

        let rep = self.rpc(msg).await?;
        let rep_header: BlocksBatchWriteResponse = rep.parse_header()?;
        let mut batch_context = CreateBatchBlockContext::new(req_id);

        for response in rep_header.responses {
            let context = CreateBlockContext {
                id: response.id,
                off: response.off,
                block_size: response.block_size,
                storage_type: StorageType::from(response.storage_type),
                path: response.path,
            };
            batch_context.push(context);
        }

        Ok(batch_context)
    }

    pub async fn write_commit_batch(
        &self,
        blocks: &[ExtendedBlock],
        off: i64,
        block_size: i64,
        req_id: i64,
        seq_id: i32,
        cancel: bool,
    ) -> FsResult<()> {
        self.begin_write_session();
        // Convert blocks to protobuf
        let blocks_pb: Vec<_> = blocks
            .iter()
            .map(|block| ProtoUtils::extend_block_to_pb(block.clone()))
            .collect();

        let header = BlocksBatchCommitRequest {
            blocks: blocks_pb,
            off,
            block_size,
            req_id,
            seq_id,
            cancel,
            component_info: Some(self.component_info.clone()),
        };

        let status = if cancel {
            RequestStatus::Cancel
        } else {
            RequestStatus::Complete
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlocksBatch)
            .request(status)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();

        let response = self.rpc(msg).await?;
        self.finish_write_session(&response, RpcCode::WriteBlocksBatch, status)
    }

    pub async fn write_files_batch(
        &self,
        files: &[(&Path, &str)],
        req_id: i64,
        seq_id: i32,
    ) -> CommonResult<()> {
        self.begin_write_session();
        let file_data: Vec<_> = files
            .iter()
            .map(|(path, content)| FileWriteData {
                path: path.to_string(),
                content: content.as_bytes().to_vec(),
            })
            .collect();

        // Running frame: carries the file contents in the header, so it must
        // stay lean — `component_info` is attached on the batch open/commit
        // frames only, and the worker caches peer metadata from those.
        let header = FilesBatchWriteRequest {
            files: file_data,
            req_id,
            seq_id,
            component_info: None,
        };

        let msg = Builder::new()
            .code(RpcCode::WriteBlocksBatch)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();

        let _ = self.rpc(msg).await?;
        Ok(())
    }
}

impl Drop for BlockClient {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            if let Some(moved_client) = self.client.take() {
                let client = BlockClient {
                    replication_token: None,
                    client: Some(moved_client),
                    write_session_pending: AtomicBool::new(
                        self.write_session_pending.load(Ordering::Relaxed),
                    ),
                    client_name: std::mem::take(&mut self.client_name),
                    timeout: self.timeout,
                    pool: Some(pool.clone()),
                    worker_addr: std::mem::take(&mut self.worker_addr),
                    uptime: self.uptime,
                    component_info: std::mem::take(&mut self.component_info),
                };

                pool.release(client);
            }
        }
    }
}
