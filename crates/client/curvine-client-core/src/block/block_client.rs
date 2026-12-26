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
    BlockClientPool, BlockReadContext, CreateBatchBlockContext, CreateBlockContext, RdmaClientConn,
    RdmaClientEnv,
};
use crate::file::FsContext;
use curvine_config::ClientConf;
use curvine_core_error::{err_box, try_option_ref, CommonResult, ErrorExt};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::Path;
use curvine_fs_api::RpcCode;
use curvine_io::{DataSlice, IOResult};
use curvine_metrics::RdmaMetrics;
use curvine_model::ProtoUtils;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_proto::{
    BlockReadRequest, BlockReadResponse, BlockWriteRequest, BlockWriteResponse,
    BlocksBatchCommitRequest, BlocksBatchWriteRequest, BlocksBatchWriteResponse,
    ComponentInfoProto, DataHeaderProto, FileWriteData, FilesBatchWriteRequest,
    QueryWriteProgressRequest, QueryWriteProgressResponse, RdmaBootstrapRequest,
    RdmaBootstrapResponse,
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
    /// Negotiated connection-level RDMA RC QPs bound to this TCP socket.
    rdma_conn: Option<Arc<RdmaClientConn>>,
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
            rdma_conn: None,
        }
    }

    pub(crate) fn invalidate_rdma_conn(&mut self) {
        if let Some(conn) = self.rdma_conn.take() {
            conn.close_all();
        }
    }

    /// Negotiates connection-level RC QP endpoints over this TCP `BlockClient`.
    /// Returns `Ok(None)` only when `[client.rdma].fallback == "tcp"` and RDMA is
    /// unavailable/rejected while the TCP socket remains usable; returns
    /// `Err(FsError::unsupported(..))` when `fallback == "fail"`.
    pub(crate) async fn ensure_rdma_bootstrapped(
        &mut self,
        env: &RdmaClientEnv,
    ) -> FsResult<Option<Arc<RdmaClientConn>>> {
        if let Some(reason) = env.is_worker_tripped(&self.worker_addr) {
            self.invalidate_rdma_conn();
            if env.allows_tcp_fallback() {
                RdmaMetrics::global().record_fallback("bootstrap", "circuit_open");
                return Ok(None);
            }
            return Err(FsError::unsupported(format!(
                "RDMA circuit open for {}: {reason}",
                self.worker_addr
            )));
        }

        if let Some(conn) = self.rdma_conn.as_ref() {
            let epoch_stale = env
                .expected_worker_epoch(&self.worker_addr)
                .is_some_and(|e| e != conn.worker_boot_epoch);
            let endpoint_alive = conn.select_endpoint(None).is_some_and(|ep| ep.is_alive());
            if !epoch_stale && endpoint_alive {
                return Ok(Some(Arc::clone(conn)));
            }
            self.invalidate_rdma_conn();
        }

        let started = std::time::Instant::now();
        let (pendings, client_rails) = match env.prepare_bootstrap_endpoints() {
            Ok(v) => v,
            Err(e) => {
                let reason = e.to_string();
                env.trip_worker(&self.worker_addr, &reason);
                if env.allows_tcp_fallback() {
                    RdmaMetrics::global().record_fallback("bootstrap", "prepare_failed");
                    return Ok(None);
                }
                return Err(FsError::unsupported(format!(
                    "RDMA client rail preparation failed for {}: {reason}",
                    self.worker_addr
                )));
            }
        };

        let req = RdmaBootstrapRequest {
            client_name: self.client_name.clone(),
            backend: env.backend_kind().as_str().to_string(),
            client_boot_epoch: env.client_boot_epoch(),
            client_rails,
            component_info: Some(self.component_info.clone()),
        };
        let req_id = curvine_runtime::common::Utils::req_id();
        let msg = Builder::new()
            .code(RpcCode::RdmaBootstrap)
            .request(RequestStatus::Rpc)
            .req_id(req_id)
            .seq_id(0)
            .proto_header(req)
            .build();

        let reply = match self.rpc(msg).await {
            Ok(r) => r,
            Err(e) => {
                if !self.is_active() {
                    return Err(e);
                }
                let reason = format!("RdmaBootstrap RPC failed: {e}");
                env.trip_worker(&self.worker_addr, &reason);
                if env.allows_tcp_fallback() {
                    RdmaMetrics::global().record_fallback("bootstrap", "rpc_error");
                    return Ok(None);
                }
                return Err(FsError::unsupported(reason));
            }
        };

        let resp: RdmaBootstrapResponse = reply.parse_header()?;
        if !resp.accepted {
            let reason = resp
                .fallback_reason
                .unwrap_or_else(|| "worker declined RDMA bootstrap".to_string());
            env.trip_worker(&self.worker_addr, &reason);
            RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());
            if env.allows_tcp_fallback() {
                RdmaMetrics::global().record_fallback("bootstrap", "declined");
                return Ok(None);
            }
            return Err(FsError::unsupported(format!(
                "worker {} rejected RDMA bootstrap: {reason}",
                self.worker_addr
            )));
        }

        let _ = env.observe_worker_epoch(&self.worker_addr, resp.worker_boot_epoch);
        let mut pairs = Vec::with_capacity(pendings.len());
        let mut last_err = None;
        for ((client_rail_idx, pending), worker_rail) in
            pendings.into_iter().zip(resp.worker_rails.iter())
        {
            let Some(blob) = worker_rail.handshake_blob.as_deref() else {
                continue;
            };
            match pending.activate(blob).await {
                Ok(ep) => pairs.push((client_rail_idx, ep)),
                Err(e) => {
                    RdmaMetrics::global().record_qp_error(&e.to_string());
                    last_err = Some(e.to_string());
                }
            }
        }
        if pairs.is_empty() {
            let reason = last_err
                .unwrap_or_else(|| "worker returned no usable RDMA rail handshakes".to_string());
            env.trip_worker(&self.worker_addr, &reason);
            RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());
            if env.allows_tcp_fallback() {
                RdmaMetrics::global().record_fallback("bootstrap", "activation_failed");
                return Ok(None);
            }
            return Err(FsError::unsupported(format!(
                "RDMA endpoint activation failed for {}: {reason}",
                self.worker_addr
            )));
        }
        RdmaMetrics::global().record_op_duration("bootstrap", started.elapsed().as_secs_f64());

        let max_chunk_size = (resp.max_chunk_size as usize)
            .min(env.max_chunk_size())
            .max(1);
        let max_inflight = (resp.max_inflight as usize).min(env.max_inflight()).max(1);
        let conn =
            RdmaClientConn::new(resp.worker_boot_epoch, max_chunk_size, max_inflight, pairs)?;
        self.rdma_conn = Some(Arc::clone(&conn));
        Ok(Some(conn))
    }

    pub(crate) async fn send_rdma_write(
        &self,
        req_id: i64,
        seq_id: i32,
        header: DataHeaderProto,
    ) -> FsResult<()> {
        let msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();
        let client = try_option_ref!(self.client);
        let msg = self.wrap_replication(msg);
        run_io(client, client.timeout_send(self.timeout, msg)).await
    }

    pub(crate) async fn send_rdma_read(
        &self,
        req_id: i64,
        seq_id: i32,
        header: DataHeaderProto,
    ) -> FsResult<()> {
        let msg = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Running)
            .req_id(req_id)
            .seq_id(seq_id)
            .proto_header(header)
            .build();
        let client = try_option_ref!(self.client);
        run_io(client, client.timeout_send(self.timeout, msg)).await
    }

    pub(crate) async fn receive_rdma_read_header(
        &self,
        req_id: i64,
        seq_id: i32,
    ) -> FsResult<DataHeaderProto> {
        let msg = self.receive_running(req_id, seq_id).await?;
        Ok(msg.parse_header()?)
    }

    pub(crate) async fn query_write_progress(
        &self,
        block_id: i64,
        session_nonce: u64,
        write_req_id: i64,
    ) -> FsResult<QueryWriteProgressResponse> {
        let req = QueryWriteProgressRequest {
            block_id,
            session_nonce,
            req_id: write_req_id,
        };
        let msg = Builder::new()
            .code(RpcCode::QueryWriteProgress)
            .request(RequestStatus::Rpc)
            .req_id(curvine_runtime::common::Utils::req_id())
            .seq_id(0)
            .proto_header(req)
            .build();
        let rep = self.rpc(msg).await?;
        Ok(rep.parse_header()?)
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
        check_tcp_data_header(&header)?;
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
        check_tcp_data_message(&msg)?;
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
        check_tcp_data_message(&msg)?;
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
        check_tcp_data_header(&header)?;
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
        check_tcp_data_header(&header)?;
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
        check_tcp_data_header(&header)?;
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
            ..Default::default()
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

fn check_tcp_data_header_fields(h: &DataHeaderProto) -> FsResult<()> {
    if h.rdma_token.is_some() || h.rdma_actual_len.is_some() || h.chunk_crc32c.is_some() {
        return err_box!(
            "RDMA data header fields cannot be sent on an unnegotiated TCP BlockClient"
        );
    }
    Ok(())
}

fn check_tcp_data_header(header: &Option<DataHeaderProto>) -> FsResult<()> {
    if let Some(h) = header.as_ref() {
        check_tcp_data_header_fields(h)?;
    }
    Ok(())
}

fn check_tcp_data_message(msg: &Message) -> FsResult<()> {
    if msg.request_status() != RequestStatus::Running || msg.header_len() == 0 {
        return Ok(());
    }
    match RpcCode::from(msg.code()) {
        RpcCode::WriteBlock | RpcCode::ReadBlock => {
            let header: DataHeaderProto = msg.parse_header()?;
            check_tcp_data_header_fields(&header)?;
        }
        RpcCode::WriteReplicationBlock => {
            let env: curvine_proto::ReplicationWriteRequest = msg.parse_header()?;
            if !env.header.is_empty() {
                let header: DataHeaderProto = prost::Message::decode(env.header.as_slice())
                    .map_err(|e| FsError::common(format!("invalid replication header: {e}")))?;
                check_tcp_data_header_fields(&header)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::FsContext;
    use curvine_config::ClusterConf;
    use curvine_proto::RdmaRemoteTokenProto;
    use curvine_runtime::runtime::Runtime;
    use std::sync::Arc;

    #[tokio::test]
    async fn tcp_block_client_rejects_unnegotiated_rdma_headers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ctx = FsContext::with_rt(
            ClusterConf::default(),
            Arc::new(Runtime::new("rdma-client-hdr", 1, 1)),
        )
        .unwrap();
        let raw = ctx
            .connector
            .factory()
            .create(
                &curvine_net::net::InetAddr::new(addr.ip().to_string(), addr.port()),
                false,
            )
            .await
            .unwrap();
        let client = BlockClient::new(
            raw,
            WorkerAddress {
                worker_id: 1,
                hostname: addr.ip().to_string(),
                ip_addr: addr.ip().to_string(),
                rpc_port: addr.port().into(),
                ..Default::default()
            },
            &ctx,
        );

        let token_hdr = DataHeaderProto {
            offset: 0,
            flush: false,
            is_last: false,
            rdma_token: Some(RdmaRemoteTokenProto {
                addr: 0x1000_0000,
                len: 4096,
                session_nonce: 1,
                seq_id: 1,
                rail_rkeys: vec![],
                preferred_rail: None,
            }),
            rdma_actual_len: None,
            chunk_crc32c: None,
        };
        let crc_hdr = DataHeaderProto {
            offset: 0,
            flush: false,
            is_last: false,
            rdma_token: None,
            rdma_actual_len: None,
            chunk_crc32c: Some(0xdead_beef),
        };

        for hdr in [token_hdr, crc_hdr] {
            assert!(client
                .write_data(DataSlice::Empty, 1, 1, Some(hdr.clone()))
                .await
                .unwrap_err()
                .to_string()
                .contains("unnegotiated TCP BlockClient"));
            assert!(client
                .send_read(1, 2, Some(hdr.clone()))
                .await
                .unwrap_err()
                .to_string()
                .contains("unnegotiated TCP BlockClient"));
            let raw_msg = Builder::new()
                .code(RpcCode::WriteBlock)
                .request(RequestStatus::Running)
                .req_id(1)
                .seq_id(3)
                .proto_header(hdr.clone())
                .build();
            assert!(client
                .rpc(raw_msg)
                .await
                .unwrap_err()
                .to_string()
                .contains("unnegotiated TCP BlockClient"));

            let wrapped_rep = Builder::new()
                .code(RpcCode::WriteReplicationBlock)
                .request(RequestStatus::Running)
                .req_id(1)
                .seq_id(4)
                .proto_header(curvine_proto::ReplicationWriteRequest {
                    block_id: 42,
                    token: "tok".to_string(),
                    header: prost::Message::encode_to_vec(&hdr),
                })
                .build();
            assert!(client
                .rpc(wrapped_rep)
                .await
                .unwrap_err()
                .to_string()
                .contains("unnegotiated TCP BlockClient"));
        }
    }

    #[tokio::test]
    async fn rdma_bootstrap_rejection_circuit_breaker_and_epoch_rotation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let worker_addr = WorkerAddress {
            worker_id: 9,
            hostname: addr.ip().to_string(),
            ip_addr: addr.ip().to_string(),
            rpc_port: addr.port().into(),
            ..Default::default()
        };

        let server_task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hdr_buf = [0u8; 28];
            if sock.read_exact(&mut hdr_buf).await.is_err() {
                return;
            }
            let _ = &sock;
            let _ = sock.shutdown().await;
        });

        let mut conf = ClusterConf::default();
        conf.client.rdma.enabled = true;
        conf.client.rdma.backend = "tcp-rma".to_string();
        conf.client.rdma.chunk_size = "64KB".to_string();
        conf.client.rdma.mr_pool = "2MB".to_string();
        conf.client.rdma.hugepage = false;
        conf.client.rdma.fallback = "tcp".to_string();

        let rt = Arc::new(Runtime::new("rdma-boot-unit", 1, 1));
        let ctx_tcp = FsContext::with_rt(conf.clone(), rt.clone()).unwrap();
        let env_tcp = ctx_tcp.rdma_env().unwrap();

        let raw = ctx_tcp
            .connector
            .factory()
            .create(
                &curvine_net::net::InetAddr::new(addr.ip().to_string(), addr.port()),
                false,
            )
            .await
            .unwrap();
        let mut client = BlockClient::new(raw, worker_addr.clone(), &ctx_tcp);

        env_tcp.trip_worker(&worker_addr, "simulated worker offline");
        // Circuit open + fallback="tcp" returns Ok(None) cleanly without RPC.
        assert!(client
            .ensure_rdma_bootstrapped(env_tcp)
            .await
            .unwrap()
            .is_none());

        conf.client.rdma.fallback = "fail".to_string();
        let ctx_fail = FsContext::with_rt(conf, rt).unwrap();
        let env_fail = ctx_fail.rdma_env().unwrap();
        env_fail.trip_worker(&worker_addr, "strict fail check");
        let err = client
            .ensure_rdma_bootstrapped(env_fail)
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("RDMA circuit open"));

        assert!(!env_tcp.observe_worker_epoch(&worker_addr, 11));
        assert!(env_tcp.observe_worker_epoch(&worker_addr, 12));
        drop(client);
        server_task.abort();
    }
}
