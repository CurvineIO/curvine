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

//! RDMA-accelerated remote block writer with INV-07 (`QueryWriteProgress` + TCP
//! continuation) failover support.

use crate::block::block_writer::rollback_on_failure;
use crate::block::{BlockClient, BlockWriterRemote, RdmaClientConn, RdmaClientEnv};
use crate::file::FsContext;
use bytes::Bytes;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_io::DataSlice;
use curvine_metrics::RdmaMetrics;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_proto::{DataHeaderProto, RdmaRailRkeyProto, RdmaRemoteTokenProto};
use curvine_rdma::{MrLease, MrRemoteOp, RdmaError};
use curvine_runtime::common::Utils;
use log::warn;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

const MR_ACQUIRE_QUICK_WAIT: Duration = Duration::from_millis(5);

pub(crate) enum RdmaWriteOpen {
    Rdma(BlockWriterRdma),
    Remote(Box<BlockWriterRemote>),
}

struct PendingRdmaWrite {
    rpc_seq_id: i32,
    rdma_seq_id: u32,
    offset: i64,
    data: DataSlice,
    _mr_bytes: Bytes,
    mr_op: Option<MrRemoteOp>,
    started_at: std::time::Instant,
}

impl PendingRdmaWrite {
    fn finish_acked(mut self) {
        if let Some(op) = self.mr_op.take() {
            op.finish();
        }
    }

    fn abandon_to_quarantine(mut self) -> (u32, i64, DataSlice) {
        // Dropping `MrRemoteOp` without `finish()` invokes `trigger_drain_isolated`
        // and keeps `MrSliceOwner` in quarantine until hardware drain finishes.
        drop(self.mr_op.take());
        drop(self._mr_bytes);
        (self.rdma_seq_id, self.offset, self.data)
    }
}

struct TcpRecovery {
    tcp: Box<BlockWriterRemote>,
    durable_pos: i64,
    replay_chunks: Vec<(u32, i64, DataSlice)>,
    expected_end: i64,
}

struct RdmaWriterInner {
    env: Arc<RdmaClientEnv>,
    conn: Arc<RdmaClientConn>,
    block: ExtendedBlock,
    worker_address: WorkerAddress,
    client: Option<BlockClient>,
    pos: i64,
    rpc_seq_id: i32,
    rdma_seq_id: u32,
    req_id: i64,
    session_nonce: u64,
    block_size: i64,
    actual_storage_type: StorageType,
    depth: usize,
    data_timeout: Duration,
    in_flight: VecDeque<PendingRdmaWrite>,
    failed: bool,
}

enum WriterState {
    Rdma(Box<RdmaWriterInner>),
    TcpFallback(Box<BlockWriterRemote>),
}

pub struct BlockWriterRdma {
    state: WriterState,
    write_chunk_size: usize,
}

impl BlockWriterRdma {
    pub(crate) async fn open(
        fs_context: &FsContext,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        block_size: i64,
        env: Arc<RdmaClientEnv>,
    ) -> FsResult<RdmaWriteOpen> {
        let req_id = Utils::req_id();
        let mut client = fs_context.acquire_write(&worker_address).await?;
        let conn_opt = client.ensure_rdma_bootstrapped(&env).await?;
        let write_chunk_size = fs_context.write_chunk_size().max(1);

        let write_context = client
            .write_block(
                &block,
                pos,
                block_size,
                req_id,
                0,
                write_chunk_size as i32,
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

        let pipeline_depth = if rollback_on_failure(&block, pos) {
            fs_context.conf.client.write_pipeline_depth()
        } else {
            1
        };

        let Some(conn) = conn_opt else {
            return Ok(RdmaWriteOpen::Remote(Box::new(
                BlockWriterRemote::from_opened(
                    client,
                    block,
                    worker_address,
                    pos,
                    0,
                    req_id,
                    block_size,
                    write_context.storage_type,
                    pipeline_depth,
                    None,
                ),
            )));
        };

        let rdma_depth = pipeline_depth.min(conn.max_inflight).max(1);
        let session_nonce = env.next_session_nonce();
        let inner = RdmaWriterInner {
            env,
            conn,
            block,
            worker_address,
            client: Some(client),
            pos,
            rpc_seq_id: 0,
            rdma_seq_id: 0,
            req_id,
            session_nonce,
            block_size,
            actual_storage_type: write_context.storage_type,
            depth: rdma_depth,
            data_timeout: fs_context.conf.client.data_timeout(),
            in_flight: VecDeque::new(),
            failed: false,
        };
        Ok(RdmaWriteOpen::Rdma(Self {
            state: WriterState::Rdma(Box::new(inner)),
            write_chunk_size,
        }))
    }

    async fn apply_recovery(&mut self, recovery: TcpRecovery) -> FsResult<()> {
        self.state = WriterState::TcpFallback(recovery.tcp);
        let WriterState::TcpFallback(ref mut tcp) = self.state else {
            unreachable!();
        };
        for (_, off, mut slice) in recovery.replay_chunks {
            let chunk_end = off + slice.len() as i64;
            if chunk_end <= recovery.durable_pos {
                continue;
            }
            if off < recovery.durable_pos {
                let skip = (recovery.durable_pos - off) as usize;
                let _ = slice.split_to(skip);
            }
            if !slice.is_empty() {
                tcp.write(slice).await?;
            }
        }
        if tcp.pos() != recovery.expected_end {
            return err_box!(
                "INV-07 TCP resume position mismatch: expected {}, actual {}",
                recovery.expected_end,
                tcp.pos()
            );
        }
        Ok(())
    }

    pub async fn write(&mut self, buf: DataSlice) -> FsResult<()> {
        let mut remaining = buf.freeze();
        if remaining.is_empty() {
            return Ok(());
        }

        while !remaining.is_empty() {
            match &mut self.state {
                WriterState::TcpFallback(tcp) => {
                    let limit = self.write_chunk_size;
                    let piece = if remaining.len() > limit {
                        remaining.split_to(limit)
                    } else {
                        std::mem::replace(&mut remaining, DataSlice::empty())
                    };
                    tcp.write(piece).await?;
                }
                WriterState::Rdma(inner) => {
                    inner.check_writable()?;
                    let limit = inner.chunk_limit();
                    let piece = if remaining.len() > limit {
                        remaining.split_to(limit)
                    } else {
                        std::mem::replace(&mut remaining, DataSlice::empty())
                    };
                    if let Some(recovery) = inner.write_piece(piece).await? {
                        self.apply_recovery(recovery).await?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn drain_writes(&mut self) -> FsResult<()> {
        match &mut self.state {
            WriterState::TcpFallback(tcp) => tcp.drain_writes().await,
            WriterState::Rdma(inner) => {
                inner.check_writable()?;
                if let Some(recovery) = inner.drain_to(0).await? {
                    self.apply_recovery(recovery).await?;
                }
                Ok(())
            }
        }
    }

    pub async fn flush(&mut self) -> FsResult<()> {
        match &mut self.state {
            WriterState::TcpFallback(tcp) => tcp.flush().await,
            WriterState::Rdma(inner) => {
                inner.check_writable()?;
                if let Some(recovery) = inner.drain_to(0).await? {
                    self.apply_recovery(recovery).await?;
                    if let WriterState::TcpFallback(ref mut tcp) = self.state {
                        return tcp.flush().await;
                    }
                }
                let WriterState::Rdma(ref mut inner) = self.state else {
                    unreachable!();
                };
                let seq = inner.next_rpc_seq_id()?;
                inner
                    .client_ref()?
                    .write_flush(inner.pos, inner.req_id, seq)
                    .await?;
                Ok(())
            }
        }
    }

    pub async fn seek(&mut self, pos: i64) -> FsResult<()> {
        match &mut self.state {
            WriterState::TcpFallback(tcp) => tcp.seek(pos).await,
            WriterState::Rdma(inner) => {
                inner.check_writable()?;
                if pos < 0 {
                    return err_box!("Cannot seek to negative position: {}", pos);
                } else if pos > inner.block_size {
                    return err_box!(
                        "Seek position {} exceeds block capacity {}",
                        pos,
                        inner.block_size
                    );
                }
                if let Some(recovery) = inner.drain_to(0).await? {
                    self.apply_recovery(recovery).await?;
                    if let WriterState::TcpFallback(ref mut tcp) = self.state {
                        return tcp.seek(pos).await;
                    }
                }
                let WriterState::Rdma(ref mut inner) = self.state else {
                    unreachable!();
                };
                inner.pos = pos;
                Ok(())
            }
        }
    }

    pub async fn complete(&mut self) -> FsResult<()> {
        match &mut self.state {
            WriterState::TcpFallback(tcp) => tcp.complete().await,
            WriterState::Rdma(inner) => {
                inner.check_writable()?;
                if let Some(recovery) = inner.drain_to(0).await? {
                    self.apply_recovery(recovery).await?;
                    if let WriterState::TcpFallback(ref mut tcp) = self.state {
                        return tcp.complete().await;
                    }
                }
                let WriterState::Rdma(ref mut inner) = self.state else {
                    unreachable!();
                };
                let seq = inner.next_rpc_seq_id()?;
                let client = inner.take_client()?;
                client
                    .write_commit(
                        &inner.block,
                        inner.pos,
                        inner.block_size,
                        inner.req_id,
                        seq,
                        false,
                    )
                    .await?;
                inner.env.record_metrics_snapshot();
                client.release();
                Ok(())
            }
        }
    }

    pub async fn cancel(&mut self) -> FsResult<()> {
        match &mut self.state {
            WriterState::TcpFallback(tcp) => tcp.cancel().await,
            WriterState::Rdma(inner) => inner.cancel().await,
        }
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        match &self.state {
            WriterState::Rdma(inner) => &inner.worker_address,
            WriterState::TcpFallback(tcp) => tcp.worker_address(),
        }
    }

    pub fn actual_storage_type(&self) -> StorageType {
        match &self.state {
            WriterState::Rdma(inner) => inner.actual_storage_type,
            WriterState::TcpFallback(tcp) => tcp.actual_storage_type(),
        }
    }

    pub fn remaining(&self) -> i64 {
        match &self.state {
            WriterState::Rdma(inner) => inner.block_size - inner.pos,
            WriterState::TcpFallback(tcp) => tcp.remaining(),
        }
    }

    pub fn pos(&self) -> i64 {
        match &self.state {
            WriterState::Rdma(inner) => inner.pos,
            WriterState::TcpFallback(tcp) => tcp.pos(),
        }
    }

    pub fn len(&self) -> i64 {
        match &self.state {
            WriterState::Rdma(inner) => inner.block.len,
            WriterState::TcpFallback(tcp) => tcp.len(),
        }
    }
}

impl RdmaWriterInner {
    fn chunk_limit(&self) -> usize {
        self.conn
            .max_chunk_size
            .min(self.env.mr_pool().slice_bytes())
            .min(u32::MAX as usize)
            .max(1)
    }

    fn next_rpc_seq_id(&mut self) -> FsResult<i32> {
        self.rpc_seq_id = self
            .rpc_seq_id
            .checked_add(1)
            .ok_or_else(|| FsError::common("RDMA writer rpc_seq_id overflow"))?;
        Ok(self.rpc_seq_id)
    }

    fn next_rdma_seq_id(&mut self) -> FsResult<u32> {
        let cur = self.rdma_seq_id;
        self.rdma_seq_id = cur
            .checked_add(1)
            .ok_or_else(|| FsError::common("RDMA writer rdma_seq_id overflow"))?;
        Ok(cur)
    }

    fn check_writable(&self) -> FsResult<()> {
        if self.failed {
            return err_box!("Previous write failed for block {}", self.block.id);
        }
        Ok(())
    }

    fn client_ref(&self) -> FsResult<&BlockClient> {
        self.client
            .as_ref()
            .ok_or_else(|| FsError::common("RDMA writer is closed"))
    }

    fn take_client(&mut self) -> FsResult<BlockClient> {
        self.client
            .take()
            .ok_or_else(|| FsError::common("RDMA writer is closed"))
    }

    /// Writes one slice `<= chunk_limit`. Returns `Ok(Some(recovery))` when INV-07
    /// prepares TCP resume (always including `piece`).
    async fn write_piece(&mut self, piece: DataSlice) -> FsResult<Option<TcpRecovery>> {
        if let Some(mut rec) = self.drain_to(self.depth - 1).await? {
            rec.replay_chunks
                .push((self.rdma_seq_id, self.pos, piece.clone()));
            rec.expected_end = self.pos + piece.len() as i64;
            return Ok(Some(rec));
        }

        let lease = match self.acquire_lease().await? {
            LeaseOrTcp::Lease(l) => l,
            LeaseOrTcp::TcpFallback(mut rec) => {
                rec.replay_chunks
                    .push((self.rdma_seq_id, self.pos, piece.clone()));
                rec.expected_end = self.pos + piece.len() as i64;
                return Ok(Some(rec));
            }
        };

        let piece_len = piece.len();
        let mut lease = lease;
        lease.as_mut_slice()[..piece_len].copy_from_slice(piece.as_slice());
        let crc = crc32c::crc32c(&lease.as_slice()[..piece_len]);

        let (mr_bytes, handle) = match lease.into_bytes_with_handle(piece_len) {
            Ok(v) => v,
            Err(e) => {
                self.failed = true;
                return Err(FsError::common(format!(
                    "rdma client MrLease freeze failed: {e}"
                )));
            }
        };

        let rdma_seq = self.rdma_seq_id;
        let Some(ep) = self.conn.select_endpoint(None) else {
            return self
                .handle_mid_write_failure(
                    FsError::common("no active RDMA endpoint available for write"),
                    vec![(rdma_seq, self.pos, piece)],
                )
                .await
                .map(Some);
        };

        let op = match handle.begin_remote(Arc::clone(&ep)) {
            Ok(o) => o,
            Err(e) => {
                let err = FsError::io(std::io::Error::other(format!(
                    "rdma begin_remote failed: {e}"
                )));
                return self
                    .handle_mid_write_failure(err, vec![(rdma_seq, self.pos, piece)])
                    .await
                    .map(Some);
            }
        };

        // SAFETY: `MrRemoteOp` and `mr_bytes` are kept alive in `PendingRdmaWrite`
        // until Worker sends the ORPC reply or the QP is drained & slot quarantined;
        // Worker only issues `RDMA_READ` against write tokens.
        let tok = match unsafe { op.remote_token_for_read(self.session_nonce, rdma_seq) } {
            Ok(t) => t,
            Err(e) => {
                drop(op);
                drop(mr_bytes);
                let err = FsError::io(std::io::Error::other(format!(
                    "rdma remote_token_for_read failed: {e}"
                )));
                return self
                    .handle_mid_write_failure(err, vec![(rdma_seq, self.pos, piece)])
                    .await
                    .map(Some);
            }
        };

        let proto_token = RdmaRemoteTokenProto {
            addr: tok.addr,
            len: tok.len,
            session_nonce: tok.session_nonce,
            seq_id: tok.seq_id,
            rail_rkeys: tok
                .rail_rkeys
                .iter()
                .map(|r| RdmaRailRkeyProto {
                    rail_index: r.rail_index,
                    rkey: r.rkey,
                })
                .collect(),
            preferred_rail: tok.preferred_rail,
        };
        let chunk_offset = self.pos;
        let rpc_seq = self.next_rpc_seq_id()?;
        let header = DataHeaderProto {
            offset: chunk_offset,
            flush: false,
            is_last: false,
            rdma_token: Some(proto_token),
            rdma_actual_len: None,
            chunk_crc32c: Some(crc),
        };

        if let Err(e) = self
            .client_ref()?
            .send_rdma_write(self.req_id, rpc_seq, header)
            .await
        {
            drop(op);
            drop(mr_bytes);
            return self
                .handle_mid_write_failure(e, vec![(rdma_seq, chunk_offset, piece)])
                .await
                .map(Some);
        }

        let _ = self.next_rdma_seq_id()?;
        self.pos += piece_len as i64;
        self.block.len = self.block.len.max(self.pos);
        self.in_flight.push_back(PendingRdmaWrite {
            rpc_seq_id: rpc_seq,
            rdma_seq_id: rdma_seq,
            offset: chunk_offset,
            data: piece,
            _mr_bytes: mr_bytes,
            mr_op: Some(op),
            started_at: std::time::Instant::now(),
        });
        Ok(None)
    }

    async fn acquire_lease(&mut self) -> FsResult<LeaseOrTcp> {
        match self
            .env
            .mr_pool()
            .acquire_timeout(MR_ACQUIRE_QUICK_WAIT)
            .await
        {
            Ok(lease) => return Ok(LeaseOrTcp::Lease(lease)),
            Err(RdmaError::PoolExhausted) if !self.in_flight.is_empty() => {
                let target = self.in_flight.len() / 2;
                if let Some(rec) = self.drain_to(target).await? {
                    return Ok(LeaseOrTcp::TcpFallback(rec));
                }
            }
            Err(RdmaError::PoolExhausted) => {}
            Err(e) => {
                let err = FsError::io(std::io::Error::other(format!(
                    "rdma client MrPool acquire failed: {e}"
                )));
                let rec = self.handle_mid_write_failure(err, Vec::new()).await?;
                return Ok(LeaseOrTcp::TcpFallback(rec));
            }
        }

        match self.env.mr_pool().acquire_timeout(self.data_timeout).await {
            Ok(lease) => Ok(LeaseOrTcp::Lease(lease)),
            Err(e) => {
                let err = FsError::io(std::io::Error::other(format!(
                    "rdma client MrPool acquire failed: {e}"
                )));
                if let Some(rec) = self.drain_to(0).await? {
                    return Ok(LeaseOrTcp::TcpFallback(rec));
                }
                let rec = self.handle_mid_write_failure(err, Vec::new()).await?;
                Ok(LeaseOrTcp::TcpFallback(rec))
            }
        }
    }

    async fn drain_to(&mut self, target: usize) -> FsResult<Option<TcpRecovery>> {
        while self.in_flight.len() > target {
            let Some(item) = self.in_flight.front() else {
                break;
            };
            let rpc_seq_id = item.rpc_seq_id;
            match self
                .client_ref()?
                .receive_write(self.req_id, rpc_seq_id)
                .await
            {
                Ok(()) => {
                    let acked = self.in_flight.pop_front().expect("checked front");
                    let ack_bytes = acked.data.len() as u64;
                    let elapsed_secs = acked.started_at.elapsed().as_secs_f64();
                    acked.finish_acked();
                    let metrics = RdmaMetrics::global();
                    metrics.record_bytes("write", "client", ack_bytes);
                    metrics.record_op_duration("write_fenced", elapsed_secs);
                }
                Err(err) => {
                    RdmaMetrics::global().record_qp_error(&err.to_string());
                    // Drain `self.in_flight` replies for remaining already-sent frames
                    // so the TCP stream stays synchronized before QueryWriteProgress.
                    let failed_item = self.in_flight.pop_front().expect("checked front");
                    let mut replay_chunks = vec![failed_item.abandon_to_quarantine()];
                    let tcp_active = self.client.as_ref().is_some_and(BlockClient::is_active);
                    while let Some(rem) = self.in_flight.pop_front() {
                        if tcp_active {
                            if let Some(c) = self.client.as_ref() {
                                let _ = c.receive_write(self.req_id, rem.rpc_seq_id).await;
                            }
                        }
                        replay_chunks.push(rem.abandon_to_quarantine());
                    }
                    let rec = self.recover_via_tcp(err, replay_chunks).await?;
                    return Ok(Some(rec));
                }
            }
        }
        Ok(None)
    }

    async fn handle_mid_write_failure(
        &mut self,
        err: FsError,
        extra_unsent: Vec<(u32, i64, DataSlice)>,
    ) -> FsResult<TcpRecovery> {
        let mut replay_chunks = Vec::with_capacity(self.in_flight.len() + extra_unsent.len());
        let tcp_active = self.client.as_ref().is_some_and(BlockClient::is_active);
        while let Some(rem) = self.in_flight.pop_front() {
            if tcp_active {
                if let Some(c) = self.client.as_ref() {
                    let _ = c.receive_write(self.req_id, rem.rpc_seq_id).await;
                }
            }
            replay_chunks.push(rem.abandon_to_quarantine());
        }
        replay_chunks.extend(extra_unsent);
        self.recover_via_tcp(err, replay_chunks).await
    }

    async fn recover_via_tcp(
        &mut self,
        original_err: FsError,
        replay_chunks: Vec<(u32, i64, DataSlice)>,
    ) -> FsResult<TcpRecovery> {
        if let Some(client) = self.client.as_mut() {
            client.invalidate_rdma_conn();
        }
        self.env
            .trip_worker(&self.worker_address, original_err.to_string());

        if !self.env.allows_tcp_fallback() {
            self.failed = true;
            return Err(original_err);
        }

        let Some(client_ref) = self.client.as_ref() else {
            self.failed = true;
            return Err(original_err);
        };
        if !client_ref.is_active() {
            self.failed = true;
            return Err(original_err);
        }

        warn!(
            "RDMA write failed on worker {} for block {} ({}), attempting INV-07 TCP resume",
            self.worker_address, self.block.id, original_err
        );
        RdmaMetrics::global().record_fallback("session", "mid_write_resume");
        self.env.record_metrics_snapshot();

        let progress = match client_ref
            .query_write_progress(self.block.id, self.session_nonce, self.req_id)
            .await
        {
            Ok(p) => p,
            Err(_) => {
                self.failed = true;
                return Err(original_err);
            }
        };

        if progress.aborted {
            self.failed = true;
            return Err(original_err);
        }

        let expected_end = replay_chunks
            .last()
            .map_or(self.pos, |(_, off, s)| *off + s.len() as i64);
        let fallback_start = replay_chunks.first().map_or(self.pos, |(_, off, _)| *off);
        // Only trust `progress.durable_pos` when `last_seq_id` confirms at least one
        // slice in this post-seek epoch landed on the Worker's `ProgressRing`.
        let first_unacked_seq = replay_chunks.first().map(|(seq, _, _)| *seq);
        let durable_pos = match first_unacked_seq {
            Some(first_seq) if progress.found && progress.last_seq_id >= first_seq as i32 => {
                progress.durable_pos
            }
            _ => fallback_start,
        };
        if durable_pos < fallback_start || durable_pos > expected_end {
            self.failed = true;
            return Err(original_err);
        }

        let client = match self.take_client() {
            Ok(c) => c,
            Err(_) => {
                self.failed = true;
                return Err(original_err);
            }
        };

        let tcp_writer = BlockWriterRemote::from_opened(
            client,
            self.block.clone(),
            self.worker_address.clone(),
            durable_pos,
            self.rpc_seq_id,
            self.req_id,
            self.block_size,
            self.actual_storage_type,
            self.depth,
            Some(durable_pos),
        );

        Ok(TcpRecovery {
            tcp: Box::new(tcp_writer),
            durable_pos,
            replay_chunks,
            expected_end,
        })
    }

    async fn cancel(&mut self) -> FsResult<()> {
        let mut first_err: Option<FsError> = None;
        while let Some(item) = self.in_flight.pop_front() {
            let rpc_seq = item.rpc_seq_id;
            if let Some(client) = self.client.as_ref() {
                if let Err(err) = client.receive_write(self.req_id, rpc_seq).await {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                    let _ = item.abandon_to_quarantine();
                    continue;
                }
                item.finish_acked();
            } else {
                let _ = item.abandon_to_quarantine();
            }
        }
        let mut client = self.take_client()?;
        let seq = self.next_rpc_seq_id()?;
        let cancel_res = client
            .write_commit(
                &self.block,
                self.pos,
                self.block_size,
                self.req_id,
                seq,
                true,
            )
            .await;
        if first_err.is_none() && cancel_res.is_ok() {
            client.release();
        } else {
            client.invalidate_rdma_conn();
        }
        match first_err {
            Some(err) => Err(err),
            None => cancel_res,
        }
    }
}

impl Drop for RdmaWriterInner {
    fn drop(&mut self) {
        if let Some(mut client) = self.client.take() {
            client.invalidate_rdma_conn();
        }
        while let Some(item) = self.in_flight.pop_front() {
            let _ = item.abandon_to_quarantine();
        }
    }
}

enum LeaseOrTcp {
    Lease(MrLease),
    TcpFallback(TcpRecovery),
}
