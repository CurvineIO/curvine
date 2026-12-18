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
use curvine_core_error::{err_box, try_option_ref, CommonResult, ErrorExt};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::Path;
use curvine_fs_api::RpcCode;
use curvine_io::{DataSlice, IOResult};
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
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

// A replica future can be dropped mid-frame (e.g. try_join_all on another
// replica's error). Neither a later RPC nor the pool may reuse that stream.
struct CloseOnInterrupt<'a>(Option<&'a RpcClient>);

impl Drop for CloseOnInterrupt<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.0 {
            client.set_closed();
        }
    }
}

async fn run_io<T>(client: &RpcClient, io: impl Future<Output = IOResult<T>>) -> FsResult<T> {
    if client.is_closed() {
        return err_box!("Block connection is closed");
    }
    let mut guard = CloseOnInterrupt(Some(client));
    let value = io.await?;
    guard.0 = None;
    Ok(value)
}

pub struct BlockClient {
    replication_token: Option<(i64, String)>,
    client: Option<RpcClient>,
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

impl Drop for BlockClient {
    fn drop(&mut self) {
        // Returning a client moves it into the pool. Only destruction ends its
        // lifetime, including direct connections and abandoned sessions.
        FsContext::get_metrics().block_connections.discarded.inc();
    }
}

impl BlockClient {
    pub fn new(client: RpcClient, worker_addr: WorkerAddress, context: &FsContext) -> Self {
        Self {
            replication_token: None,
            client: Some(client),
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
        self.pool = None;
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

    /// Return this connection to its pool after a cleanly completed session.
    /// Dropping a `BlockClient` without calling `release()` closes the connection.
    pub fn release(mut self) {
        if let Some(pool) = self.pool.clone() {
            self.replication_token = None;
            pool.release(self);
        }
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
        let builder = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id);
        let msg = match header {
            Some(header) => builder.proto_header(header).build(),
            None => builder.build(),
        };
        self.send_running(msg).await
    }

    /// Receive the data for the oldest read sent with [`Self::send_read`].
    pub async fn receive_read(&self, req_id: i64, seq_id: i32) -> FsResult<DataSlice> {
        Ok(self.receive_running(req_id, seq_id).await?.data)
    }

    async fn send_running(&self, msg: Message) -> FsResult<()> {
        let client = try_option_ref!(self.client);
        let msg = self.wrap_replication(msg);
        run_io(client, client.timeout_send(self.timeout, msg)).await
    }

    async fn receive_running(&self, req_id: i64, seq_id: i32) -> FsResult<Message> {
        let client = try_option_ref!(self.client);
        let response = run_io(client, client.timeout_receive(self.timeout, req_id, seq_id)).await?;
        self.check_response(response)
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

    fn check_response(&self, response: Message) -> FsResult<Message> {
        response
            .check_error_ext::<FsError>()
            .map_err(|e| e.ctx(format!("rpc failed to worker {}", self.worker_addr)))?;
        Ok(response)
    }

    pub async fn rpc(&self, msg: Message) -> FsResult<Message> {
        let client = try_option_ref!(self.client);
        let msg = self.wrap_replication(msg);
        let response = run_io(client, client.timeout_rpc(self.timeout, msg)).await?;
        self.check_response(response)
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

    pub async fn write_data(
        &self,
        buf: DataSlice,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> CommonResult<()> {
        self.rpc(Self::data_frame(buf, req_id, seq_id, header))
            .await?;
        Ok(())
    }

    /// Send one chunk on the raw stream. The caller owns the FIFO of replies.
    pub(super) async fn send_write(
        &self,
        buf: DataSlice,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> FsResult<()> {
        self.send_running(Self::data_frame(buf, req_id, seq_id, header))
            .await
    }

    pub(super) async fn receive_write(&self, req_id: i64, seq_id: i32) -> FsResult<()> {
        self.receive_running(req_id, seq_id).await?;
        Ok(())
    }

    pub(super) async fn write_group(
        &mut self,
        chunks: Vec<DataSlice>,
        req_id: i64,
        seq_id: i32,
        header: Option<DataHeaderProto>,
    ) -> FsResult<()> {
        // Cancellation or an error drops the socket with its outstanding reply.
        let client = self
            .client
            .take()
            .ok_or_else(|| FsError::common("write connection is closed"))?;
        let frame =
            self.wrap_replication(Self::data_frame(DataSlice::Empty, req_id, seq_id, header));
        let (client, reply) = client.rpc_gathered(self.timeout, &frame, &chunks).await?;
        self.check_response(reply)?;
        self.client = Some(client);
        Ok(())
    }

    pub async fn write_flush(&self, pos: i64, req_id: i64, seq_id: i32) -> CommonResult<()> {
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

        let _ = FsContext::metrics_track("WriteCommitBlock", self.rpc(msg)).await?;
        Ok(())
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

        let _ = self.rpc(msg).await?;
        Ok(())
    }

    pub async fn write_files_batch(
        &self,
        files: &[(&Path, &str)],
        req_id: i64,
        seq_id: i32,
    ) -> CommonResult<()> {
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
