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

use crate::block::block_client::BlockClient;
use crate::block::block_writer::rollback_on_failure;
use crate::file::FsContext;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_proto::DataHeaderProto;
use curvine_runtime::common::Utils;
use std::collections::VecDeque;

pub struct BlockWriterRemote {
    block: ExtendedBlock,
    worker_address: WorkerAddress,
    client: Option<BlockClient>,
    pos: i64,
    seq_id: i32,
    req_id: i64,
    pending_header: Option<DataHeaderProto>,
    block_size: i64,
    actual_storage_type: StorageType,
    depth: usize,
    // Only Running frames can overlap. The worker answers in send order.
    in_flight: VecDeque<i32>,
    // A rejected chunk must never be hidden by a successful later ACK.
    failed: bool,
}

impl BlockWriterRemote {
    pub async fn new(
        fs_context: &FsContext,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        block_size: i64,
    ) -> FsResult<Self> {
        let mut writer =
            Self::new_replication(fs_context, block, worker_address, pos, block_size, None).await?;
        // A failed chunk can leave later frames queued on the socket. Only
        // pipeline fresh blocks: a committed reopen cannot safely be aborted.
        if rollback_on_failure(&writer.block, pos) {
            writer.depth = fs_context.conf.client.write_pipeline_depth();
        }
        Ok(writer)
    }

    pub async fn new_replication(
        fs_context: &FsContext,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        block_size: i64,
        token: Option<String>,
    ) -> FsResult<Self> {
        let req_id = Utils::req_id();
        let seq_id = 0;

        let mut client = fs_context.acquire_write(&worker_address).await?;
        if let Some(token) = token {
            client = client.with_replication_token(block.id, token);
        }
        let write_context = client
            .write_block(
                &block,
                pos,
                block_size,
                req_id,
                seq_id,
                fs_context.write_chunk_size() as i32,
                false,
                Vec::new(),
            )
            .await?;
        if block_size != write_context.block_size {
            if rollback_on_failure(&block, pos) {
                let _ = client
                    .write_commit(&block, pos, block_size, req_id, 0, true)
                    .await;
            }
            return err_box!(
                "Abnormal block size, expected length {}, actual length {}",
                block_size,
                write_context.block_size
            );
        }

        Ok(Self {
            block,
            client: Some(client),
            pos,
            seq_id,
            req_id,
            worker_address,
            pending_header: None,
            block_size,
            actual_storage_type: write_context.storage_type,
            // Worker-to-worker replication retains its synchronous RPC contract.
            depth: 1,
            in_flight: VecDeque::new(),
            failed: false,
        })
    }

    /// Adopts an already-opened `WriteBlock` session on `client` (e.g., when
    /// handing off from RDMA pre-transfer fallback or INV-07 TCP resume).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_opened(
        client: BlockClient,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        seq_id: i32,
        req_id: i64,
        block_size: i64,
        actual_storage_type: StorageType,
        depth: usize,
        pending_seek: Option<i64>,
    ) -> Self {
        let pos = pending_seek.unwrap_or(pos);
        let pending_header = pending_seek.map(|offset| DataHeaderProto {
            offset,
            flush: false,
            is_last: false,
            ..Default::default()
        });
        Self {
            block,
            worker_address,
            client: Some(client),
            pos,
            seq_id,
            req_id,
            pending_header,
            block_size,
            actual_storage_type,
            depth: depth.max(1),
            in_flight: VecDeque::new(),
            failed: false,
        }
    }

    fn next_seq_id(&mut self) -> i32 {
        self.seq_id += 1;
        self.seq_id
    }

    fn client_ref(&self) -> FsResult<&BlockClient> {
        self.client
            .as_ref()
            .ok_or_else(|| FsError::common("Remote writer is closed"))
    }

    fn client_mut(&mut self) -> FsResult<&mut BlockClient> {
        self.client
            .as_mut()
            .ok_or_else(|| FsError::common("Remote writer is closed"))
    }

    fn take_client(&mut self) -> FsResult<BlockClient> {
        self.client
            .take()
            .ok_or_else(|| FsError::common("Remote writer is closed"))
    }

    fn check_writable(&self) -> FsResult<()> {
        if self.failed {
            return err_box!("Previous write failed for block {}", self.block.id);
        }
        Ok(())
    }

    // Drain even after a worker error so a subsequent Cancel is still framed
    // correctly. Transport errors and interrupted I/O close the connection.
    async fn drain_to(&mut self, keep: usize) -> FsResult<()> {
        let mut result = Ok(());
        while self.in_flight.len() > keep {
            let seq_id = self.in_flight[0];
            let ack = match self.client_ref() {
                Ok(client) => client.receive_write(self.req_id, seq_id).await,
                Err(e) => Err(e),
            };
            self.in_flight.pop_front();
            self.failed |= ack.is_err();
            result = result.and(ack);
        }
        result
    }

    pub(super) async fn drain_writes(&mut self) -> FsResult<()> {
        self.check_writable()?;
        self.drain_to(0).await
    }

    /// With pipelining, pos/len track the submitted bytes, not durability.
    /// Flush and Complete cannot pass any outstanding worker replies.
    pub async fn write(&mut self, chunk: DataSlice) -> FsResult<()> {
        self.check_writable()?;
        let len = chunk.len() as i64;
        let next_seq_id = self.next_seq_id();
        let header = self.pending_header.take();

        if self.depth == 1 {
            self.client_ref()?
                .write_data(chunk, self.req_id, next_seq_id, header)
                .await?;
        } else {
            // Fail closed if this future is dropped partway through the send.
            self.failed = true;
            self.client_ref()?
                .send_write(chunk, self.req_id, next_seq_id, header)
                .await?;
            self.failed = false;
            self.in_flight.push_back(next_seq_id);
            self.drain_to(self.depth - 1).await?;
        }

        self.pos += len;
        if self.pos > self.block.len {
            self.block.len = self.pos;
        }
        Ok(())
    }

    pub(super) async fn write_group(&mut self, chunks: Vec<DataSlice>, bytes: i64) -> FsResult<()> {
        self.drain_writes().await?;
        let next = self
            .seq_id
            .checked_add(1)
            .ok_or_else(|| curvine_error::FsError::common("write sequence exhausted"))?;
        let req_id = self.req_id;
        let header = self.pending_header.take();
        self.failed = true;
        self.client_mut()?
            .write_group(chunks, req_id, next, header)
            .await?;
        self.failed = false;
        self.seq_id = next;
        self.pos += bytes;
        self.block.len = self.block.len.max(self.pos);
        Ok(())
    }
    pub async fn flush(&mut self) -> FsResult<()> {
        self.drain_writes().await?;
        let next_seq_id = self.next_seq_id();
        self.client_ref()?
            .write_flush(self.pos, self.req_id, next_seq_id)
            .await?;

        Ok(())
    }

    // Write complete
    pub async fn complete(&mut self) -> FsResult<()> {
        self.drain_writes().await?;
        let client = self.take_client()?;
        let next_seq_id = self.next_seq_id();
        client
            .write_commit(
                &self.block,
                self.pos,
                self.block_size,
                self.req_id,
                next_seq_id,
                false,
            )
            .await?;
        client.release();
        Ok(())
    }

    pub async fn cancel(&mut self) -> FsResult<()> {
        // Even a writer with a rejected chunk needs a best-effort abort.
        let acks = self.drain_to(0).await;
        let client = self.take_client()?;
        let next_seq_id = self.next_seq_id();
        let cancel = client
            .write_commit(
                &self.block,
                self.pos,
                self.block_size,
                self.req_id,
                next_seq_id,
                true,
            )
            .await;
        if acks.is_ok() && cancel.is_ok() {
            client.release();
        }
        acks.and(cancel)
    }

    // Get the number of bytes left to writable in the current block.
    pub fn remaining(&self) -> i64 {
        self.block_size - self.pos
    }

    pub fn pos(&self) -> i64 {
        self.pos
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        &self.worker_address
    }

    pub fn actual_storage_type(&self) -> StorageType {
        self.actual_storage_type
    }

    pub fn len(&self) -> i64 {
        self.block.len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 {
            return err_box!("Cannot seek to negative position: {}", pos);
        } else if pos > self.block_size {
            return err_box!(
                "Seek position {} exceeds block capacity {}",
                pos,
                self.block_size
            );
        }

        self.drain_writes().await?;
        self.pos = pos;
        self.pending_header = Some(DataHeaderProto {
            offset: pos,
            flush: false,
            is_last: false,
            ..Default::default()
        });

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockWriter;
    use crate::file::FsWriterBase;
    use curvine_config::ClusterConf;
    use curvine_error::FsError;
    use curvine_fs_api::RpcCode;
    use curvine_model::{FileBlocks, FileStatus, FileType, LocatedBlock};
    use curvine_proto::{BlockWriteRequest, BlockWriteResponse, ReplicationWriteRequest};
    use curvine_rpc::handler::{Frame, RpcFrame};
    use curvine_rpc::message::{Builder, Message, RequestStatus};
    use std::pin::pin;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    // A real raw connection, but the test controls exactly when each ACK is sent.
    async fn setup(depth: usize) -> (Arc<FsContext>, ExtendedBlock, WorkerAddress, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let worker = WorkerAddress {
            worker_id: 1,
            hostname: addr.ip().to_string(),
            ip_addr: addr.ip().to_string(),
            rpc_port: addr.port().into(),
            ..Default::default()
        };
        let mut conf = ClusterConf::default();
        conf.client.io_threads = 1;
        conf.client.short_circuit = false;
        conf.client.write_pipeline_depth = depth;
        conf.client.data_timeout_ms = 3000;
        let ctx = Arc::new(FsContext::new(conf).unwrap());
        let block = ExtendedBlock::new(1, 0, StorageType::Disk, FileType::File);
        (ctx, block, worker, listener)
    }

    async fn request(peer: &mut RpcFrame, status: RequestStatus) -> Message {
        let msg = timeout(Duration::from_secs(3), peer.receive())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.request_status(), status);
        msg
    }

    async fn accept_open(listener: &TcpListener) -> RpcFrame {
        let (stream, _) = timeout(Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut peer = RpcFrame::with_client(stream, 4096);
        let open = request(&mut peer, RequestStatus::Open).await;
        let id = if RpcCode::from(open.code()) == RpcCode::WriteReplicationBlock {
            open.parse_header::<ReplicationWriteRequest>()
                .unwrap()
                .block_id
        } else {
            open.parse_header::<BlockWriteRequest>().unwrap().block.id
        };
        let response = BlockWriteResponse {
            id,
            block_size: 64,
            storage_type: StorageType::Disk.into(),
            ..Default::default()
        };
        peer.send(Builder::success_with_header(&open, response).build())
            .await
            .unwrap();
        peer
    }

    async fn pair(depth: usize) -> (Arc<FsContext>, BlockWriterRemote, RpcFrame) {
        let (ctx, block, worker, listener) = setup(depth).await;
        let (writer, peer) = tokio::join!(
            BlockWriterRemote::new(&ctx, block, worker, 0, 64),
            accept_open(&listener)
        );
        (ctx, writer.unwrap(), peer)
    }

    async fn reply(peer: &mut RpcFrame, status: RequestStatus) -> Message {
        let msg = request(peer, status).await;
        peer.send(msg.success()).await.unwrap();
        msg
    }

    #[tokio::test]
    async fn full_window_waits_for_oldest_and_barriers_drain_the_tail() {
        let (ctx, mut writer, mut peer) = pair(2).await;
        writer.write("one".into()).await.unwrap();
        let first = request(&mut peer, RequestStatus::Running).await;
        let second = {
            let mut write = pin!(writer.write("two".into()));
            let second = tokio::select! {
                biased;
                result = &mut write => panic!("full window returned before ACK: {result:?}"),
                msg = request(&mut peer, RequestStatus::Running) => msg,
            };
            assert_eq!((first.seq_id(), second.seq_id()), (1, 2));
            assert_eq!(first.req_id(), second.req_id());
            peer.send(first.success()).await.unwrap();
            write.await.unwrap();
            second
        };
        assert_eq!((writer.pos(), writer.remaining()), (6, 58));
        {
            let mut seek = pin!(writer.seek(2));
            assert!(futures::poll!(&mut seek).is_pending());
            peer.send(second.success()).await.unwrap();
            seek.await.unwrap();
        }
        writer.write("X".into()).await.unwrap();
        let overwrite = reply(&mut peer, RequestStatus::Running).await;
        assert_eq!(
            overwrite.parse_header::<DataHeaderProto>().unwrap().offset,
            2
        );
        assert_eq!(overwrite.data.as_slice(), b"X");
        let (result, flush) =
            tokio::join!(writer.flush(), reply(&mut peer, RequestStatus::Running));
        result.unwrap();
        assert!(flush.parse_header::<DataHeaderProto>().unwrap().flush);
        writer.write("Y".into()).await.unwrap();
        let tail = reply(&mut peer, RequestStatus::Running).await;
        assert_eq!(tail.header_len(), 0);
        let (result, commit) =
            tokio::join!(writer.complete(), reply(&mut peer, RequestStatus::Complete));
        result.unwrap();
        let header: BlockWriteRequest = commit.parse_header().unwrap();
        assert_eq!((header.off, header.block.block_size), (4, 6));
        drop(writer);
        assert_eq!(ctx.block_pool.idle_conn(), 1);
    }

    #[tokio::test]
    async fn default_reopen_and_replication_writes_wait_for_each_ack() {
        for (depth, len, replication) in [(1, 0, false), (8, 1, false), (8, 0, true)] {
            let (ctx, mut block, worker, listener) = setup(depth).await;
            block.len = len;
            let token = Utils::uuid();
            let open = async {
                if replication {
                    BlockWriterRemote::new_replication(
                        &ctx,
                        block,
                        worker,
                        0,
                        64,
                        Some(token.clone()),
                    )
                    .await
                } else {
                    BlockWriterRemote::new(&ctx, block, worker, 0, 64).await
                }
            };
            let (writer, mut peer) = tokio::join!(open, accept_open(&listener));
            let mut writer = writer.unwrap();
            let mut write = pin!(writer.write("one".into()));
            let msg = tokio::select! {
                biased;
                result = &mut write => panic!("write returned before ACK: {result:?}"),
                msg = request(&mut peer, RequestStatus::Running) => msg,
            };
            if replication {
                assert_eq!(RpcCode::from(msg.code()), RpcCode::WriteReplicationBlock);
                assert_eq!(
                    msg.parse_header::<ReplicationWriteRequest>().unwrap().token,
                    token
                );
            }
            peer.send(msg.success()).await.unwrap();
            write.await.unwrap();
        }
    }

    async fn two_replicas() -> (BlockWriter, RpcFrame, RpcFrame, WorkerAddress) {
        let (ctx, block, worker, listener) = setup(4).await;
        let second = WorkerAddress {
            worker_id: 2,
            ..worker.clone()
        };
        let located = LocatedBlock::new(block, vec![worker, second.clone()]);
        let (writer, (a, b)) = tokio::join!(BlockWriter::new(ctx, located, 0, 64), async {
            (accept_open(&listener).await, accept_open(&listener).await)
        });
        (writer.unwrap(), a, b, second)
    }

    async fn reject_write(peer: &mut RpcFrame) {
        let msg = request(peer, RequestStatus::Running).await;
        peer.send(msg.error_ext(&FsError::common("write rejected")))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn invalid_ack_identifies_the_failed_replica() {
        let (mut writer, mut a, mut b, second) = two_replicas().await;
        writer.disable_degrade_for_test();
        writer.write("one".into()).await.unwrap();
        reply(&mut a, RequestStatus::Running).await;
        let msg = request(&mut b, RequestStatus::Running).await;
        b.send(Builder::success(&msg).seq_id(2).build())
            .await
            .unwrap();
        let err = writer.complete().await.unwrap_err().to_string();
        assert!(err.contains("seq_id"), "{err}");
        assert!(err.contains(&second.to_string()), "{err}");
    }

    #[tokio::test]
    async fn rejected_chunk_blocks_commit_on_every_replica_but_allows_cancel() {
        let (mut writer, mut a, mut b, second) = two_replicas().await;
        writer.disable_degrade_for_test();
        writer.write("one".into()).await.unwrap();
        writer.write("two".into()).await.unwrap();
        reply(&mut a, RequestStatus::Running).await;
        reply(&mut a, RequestStatus::Running).await;
        reject_write(&mut b).await;
        reply(&mut b, RequestStatus::Running).await;
        assert!(writer
            .complete()
            .await
            .unwrap_err()
            .to_string()
            .contains("write rejected"));
        let retry = writer.complete().await.unwrap_err().to_string();
        assert!(retry.contains(&second.to_string()), "{retry}");
        // Failed replica `b` was dropped by reconcile_op; surviving replica `a`
        // still receives Cancel and must never receive Complete.
        let (result, _) = tokio::join!(writer.cancel(), reply(&mut a, RequestStatus::Cancel));
        result.unwrap();
        drop(b);
    }

    #[tokio::test]
    async fn rejected_chunk_evicts_failed_replica_before_complete_when_degrade_enabled() {
        let (mut writer, mut a, mut b, second) = two_replicas().await;
        writer.write("one".into()).await.unwrap();
        writer.write("two".into()).await.unwrap();
        reply(&mut a, RequestStatus::Running).await;
        reply(&mut a, RequestStatus::Running).await;
        reject_write(&mut b).await;
        reply(&mut b, RequestStatus::Running).await;

        let (commit, _) = tokio::join!(writer.complete(), reply(&mut a, RequestStatus::Complete));
        let commit = commit.unwrap();
        assert_eq!(commit.locations.len(), 1);
        assert_ne!(commit.locations[0].worker_id, second.worker_id);
        drop(b);
    }

    // Pre-allocate the block slots so seek and eviction use the real file writer
    // without a master. Leave the first Running request unacknowledged.
    async fn pending_file(
        cache_limit: usize,
        blocks: i64,
    ) -> (FsWriterBase, RpcFrame, TcpListener) {
        let (mut ctx, _, worker, listener) = setup(4).await;
        Arc::get_mut(&mut ctx)
            .unwrap()
            .conf
            .client
            .max_cache_block_handles = cache_limit;
        let status = FileStatus {
            block_size: 64,
            ..Default::default()
        };
        let locs = (1..=blocks)
            .map(|id| LocatedBlock::new(ExtendedBlock::with_id(id), vec![worker.clone()]))
            .collect();
        let mut file = FsWriterBase::new(ctx, "/seek".into(), FileBlocks::new(status, locs), 0);
        let (write, peer) = tokio::join!(file.write("one".into()), accept_open(&listener));
        write.unwrap();
        (file, peer, listener)
    }

    #[tokio::test]
    async fn cached_seek_rejection_keeps_writer_for_cancel() {
        let (mut file, mut peer, _) = pending_file(1, 1).await;
        file.seek(5).await.unwrap(); // Past EOF, but still inside the first block.
        reject_write(&mut peer).await;
        let err = file.write("x".into()).await.unwrap_err();
        assert!(err.to_string().contains("write rejected"));
        // reconcile_op dropped the failed adapter (closing its socket without pooling),
        // while keeping the writer slot for cleanup.
        file.cancel().await.unwrap();
        assert!(peer.receive().await.map_or(true, |msg| msg.is_empty()));
        assert_eq!(file.fs_context().block_pool.idle_conn(), 0);
    }

    #[tokio::test]
    async fn interrupted_cached_seek_keeps_the_closed_writer() {
        let (mut file, mut peer, _) = pending_file(1, 1).await;
        file.seek(5).await.unwrap();
        request(&mut peer, RequestStatus::Running).await;
        {
            let mut write = pin!(file.write("x".into()));
            assert!(futures::poll!(&mut write).is_pending());
        }
        // Cleanup must see the interrupted stream, not succeed on an empty cache.
        let err = file.cancel().await.unwrap_err();
        assert!(err.to_string().contains("connection is closed"), "{err}");
        assert_eq!(file.fs_context().block_pool.idle_conn(), 0);
    }

    #[tokio::test]
    async fn uncached_seek_rejection_preserves_cursor_and_writer() {
        let (mut file, mut peer, _) = pending_file(0, 1).await;
        reject_write(&mut peer).await;
        let err = file.seek(5).await.unwrap_err();
        assert!(err.to_string().contains("write rejected"));
        assert_eq!(file.pos(), 3);
        file.cancel().await.unwrap();
        assert!(peer.receive().await.map_or(true, |msg| msg.is_empty()));
        assert_eq!(file.fs_context().block_pool.idle_conn(), 0);
    }

    #[tokio::test]
    async fn failed_eviction_keeps_both_writers_for_cancel() {
        let (mut file, mut first, listener) = pending_file(1, 2).await;
        file.seek(64).await.unwrap();
        let (write, mut second) = tokio::join!(file.write("two".into()), accept_open(&listener));
        write.unwrap();
        reject_write(&mut first).await;
        reply(&mut second, RequestStatus::Running).await;
        let err = file.seek(0).await.unwrap_err();
        assert!(err.to_string().contains("write rejected"));
        assert_eq!(file.pos(), 67);
        let (cancel, _) = tokio::join!(file.cancel(), reply(&mut second, RequestStatus::Cancel));
        cancel.unwrap();
        assert!(first.receive().await.map_or(true, |msg| msg.is_empty()));
        // Only the healthy `second` writer returns to the pool; failed `first` stays closed.
        assert_eq!(file.fs_context().block_pool.idle_conn(), 1);
    }

    #[tokio::test]
    async fn cancel_drains_pending_writes_and_preserves_the_first_error() {
        let (_, mut writer, mut peer) = pair(4).await;
        writer.write("one".into()).await.unwrap();
        writer.write("two".into()).await.unwrap();
        for error in ["first failure", "second failure"] {
            let msg = request(&mut peer, RequestStatus::Running).await;
            peer.send(msg.error_ext(&FsError::common(error)))
                .await
                .unwrap();
        }
        let (result, _) = tokio::join!(writer.cancel(), reply(&mut peer, RequestStatus::Cancel));
        assert!(result.unwrap_err().to_string().contains("first failure"));
    }

    #[tokio::test]
    async fn unread_or_mismatched_replies_never_return_to_the_pool() {
        for mismatch in [false, true] {
            let (ctx, mut writer, mut peer) = pair(4).await;
            writer.write("one".into()).await.unwrap();
            let msg = request(&mut peer, RequestStatus::Running).await;
            if mismatch {
                peer.send(Builder::success(&msg).seq_id(2).build())
                    .await
                    .unwrap();
                assert!(writer.flush().await.is_err());
                assert!(writer.complete().await.is_err());
            }
            drop(writer);
            assert_eq!(ctx.block_pool.idle_conn(), 0);
        }
    }

    #[tokio::test]
    async fn interrupted_commit_cannot_reuse_the_stream_after_draining() {
        let (ctx, mut writer, mut peer) = pair(4).await;
        writer.write("one".into()).await.unwrap();
        reply(&mut peer, RequestStatus::Running).await;
        tokio::select! {
            result = writer.complete() => panic!("unexpected commit: {result:?}"),
            _ = request(&mut peer, RequestStatus::Complete) => (),
        }
        assert!(writer.complete().await.is_err());
        drop(writer);
        assert_eq!(ctx.block_pool.idle_conn(), 0);
    }
}
