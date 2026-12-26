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

//! RDMA-accelerated remote block reader pairing QP `ImmEvent` notifications and
//! ORPC reply headers via `FenceRendezvous`.

use crate::block::{BlockClient, BlockReaderRemote, RdmaClientConn, RdmaClientEnv};
use crate::file::FsContext;
use curvine_core_error::{err_box, ErrorExt};
use curvine_error::{FsError, FsResult};
use curvine_io::DataSlice;
use curvine_metrics::RdmaMetrics;
use curvine_model::{ExtendedBlock, WorkerAddress};
use curvine_proto::{DataHeaderProto, RdmaRailRkeyProto, RdmaRemoteTokenProto};
use curvine_rdma::{
    FenceRendezvous, MrLease, MrRemoteLease, RdmaEndpoint, RdmaError, RendezvousSessionToken,
    RendezvousState,
};
use curvine_runtime::common::Utils;
use log::warn;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

const MR_ACQUIRE_QUICK_WAIT: Duration = Duration::from_millis(5);

pub(crate) enum RdmaReadOpen {
    Rdma(BlockReaderRdma),
    Remote(Box<BlockReaderRemote>),
}

#[derive(Debug)]
struct ReadOrpcMeta {
    actual_len: usize,
    chunk_crc32c: Option<u32>,
    returned_nonce: Option<u64>,
}

struct PendingRdmaRead {
    rpc_seq_id: i32,
    rdma_seq_id: u32,
    req_len: usize,
    remote_lease: Option<MrRemoteLease>,
    ep: Arc<dyn RdmaEndpoint>,
    started_at: std::time::Instant,
}

struct RdmaReaderInner {
    fs_context: Arc<FsContext>,
    env: Arc<RdmaClientEnv>,
    conn: Arc<RdmaClientConn>,
    block: ExtendedBlock,
    worker_address: WorkerAddress,
    client: Option<BlockClient>,
    pos: i64,
    len: i64,
    req_id: i64,
    rpc_seq_id: i32,
    rdma_seq_id: u32,
    session_nonce: u64,
    rendezvous: FenceRendezvous<ReadOrpcMeta>,
    session_token: RendezvousSessionToken,
    in_flight: VecDeque<PendingRdmaRead>,
    stale: VecDeque<PendingRdmaRead>,
    requested: i64,
    prefetch_end: i64,
    depth: usize,
    chunk_size: i64,
    data_timeout: Duration,
}

enum ReaderState {
    Rdma(Box<RdmaReaderInner>),
    TcpFallback(Box<BlockReaderRemote>),
}

pub struct BlockReaderRdma {
    state: ReaderState,
}

impl BlockReaderRdma {
    pub(crate) async fn open(
        fs_context: Arc<FsContext>,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        off: i64,
        len: i64,
        env: Arc<RdmaClientEnv>,
    ) -> FsResult<RdmaReadOpen> {
        let req_id = Utils::req_id();
        let mut client = fs_context.acquire_read(&worker_address).await?;
        let conn_opt = client.ensure_rdma_bootstrapped(&env).await?;

        let _ = client
            .open_block(&fs_context.conf.client, &block, off, len, req_id, 0, false)
            .await?;

        let Some(conn) = conn_opt else {
            return Ok(RdmaReadOpen::Remote(Box::new(
                BlockReaderRemote::from_opened(
                    &fs_context.conf.client,
                    client,
                    block,
                    worker_address,
                    off,
                    len,
                    req_id,
                    0,
                ),
            )));
        };

        let session_nonce = env.next_session_nonce();
        let rendezvous = FenceRendezvous::new();
        let session_token = rendezvous.register_session(session_nonce).map_err(|e| {
            FsError::common(format!("rdma reader rendezvous registration failed: {e}"))
        })?;
        let depth = fs_context
            .conf
            .client
            .read_pipeline_depth
            .min(conn.max_inflight)
            .max(1);
        let chunk_size = (fs_context.conf.client.read_chunk_size as i64)
            .min(conn.max_chunk_size as i64)
            .min(env.mr_pool().slice_bytes() as i64)
            .min(u32::MAX as i64)
            .max(1);
        let data_timeout = fs_context.conf.client.data_timeout();

        let inner = RdmaReaderInner {
            fs_context,
            env,
            conn,
            block,
            worker_address,
            client: Some(client),
            pos: off,
            len,
            req_id,
            rpc_seq_id: 0,
            rdma_seq_id: 0,
            session_nonce,
            rendezvous,
            session_token,
            in_flight: VecDeque::new(),
            stale: VecDeque::new(),
            requested: off,
            prefetch_end: len,
            depth,
            chunk_size,
            data_timeout,
        };
        Ok(RdmaReadOpen::Rdma(Self {
            state: ReaderState::Rdma(Box::new(inner)),
        }))
    }

    pub fn pos(&self) -> i64 {
        match &self.state {
            ReaderState::Rdma(inner) => inner.pos,
            ReaderState::TcpFallback(tcp) => tcp.pos(),
        }
    }

    pub fn len(&self) -> i64 {
        match &self.state {
            ReaderState::Rdma(inner) => inner.len,
            ReaderState::TcpFallback(tcp) => tcp.len(),
        }
    }

    pub fn remaining(&self) -> i64 {
        self.len() - self.pos()
    }

    pub fn set_prefetch_end(&mut self, end: i64) {
        match &mut self.state {
            ReaderState::Rdma(inner) => inner.prefetch_end = end.min(inner.len),
            ReaderState::TcpFallback(tcp) => tcp.set_prefetch_end(end),
        }
    }

    pub fn seek(&mut self, pos: i64) -> FsResult<i64> {
        match &mut self.state {
            ReaderState::Rdma(inner) => {
                inner.stale.extend(inner.in_flight.drain(..));
                inner.requested = pos;
                inner.pos = pos;
                Ok(inner.pos)
            }
            ReaderState::TcpFallback(tcp) => tcp.seek(pos),
        }
    }

    pub async fn read(&mut self) -> FsResult<DataSlice> {
        if self.remaining() <= 0 {
            return err_box!("No readable data");
        }
        match &mut self.state {
            ReaderState::TcpFallback(tcp) => tcp.read().await,
            ReaderState::Rdma(inner) => match inner.read_chunk().await {
                Ok(slice) => Ok(slice),
                Err(err) if inner.env.allows_tcp_fallback() => {
                    warn!(
                        "RDMA read failed on worker {} for block {} at pos {} ({}), falling back to TCP",
                        inner.worker_address, inner.block.id, inner.pos, err
                    );
                    let mut tcp = inner.switch_to_tcp(&err.to_string()).await?;
                    let res = tcp.read().await;
                    self.state = ReaderState::TcpFallback(tcp);
                    res
                }
                Err(err) => Err(err),
            },
        }
    }

    pub async fn complete(&mut self) -> FsResult<()> {
        match &mut self.state {
            ReaderState::TcpFallback(tcp) => tcp.complete().await,
            ReaderState::Rdma(inner) => inner.complete().await,
        }
    }

    pub fn block_id(&self) -> i64 {
        match &self.state {
            ReaderState::Rdma(inner) => inner.block.id,
            ReaderState::TcpFallback(tcp) => tcp.block_id(),
        }
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        match &self.state {
            ReaderState::Rdma(inner) => &inner.worker_address,
            ReaderState::TcpFallback(tcp) => tcp.worker_address(),
        }
    }
}

impl RdmaReaderInner {
    fn next_rpc_seq_id(&mut self) -> FsResult<i32> {
        self.rpc_seq_id = self
            .rpc_seq_id
            .checked_add(1)
            .ok_or_else(|| FsError::common("RDMA reader rpc_seq_id overflow"))?;
        Ok(self.rpc_seq_id)
    }

    fn client_ref(&self) -> FsResult<&BlockClient> {
        self.client
            .as_ref()
            .ok_or_else(|| FsError::common("RDMA reader is closed"))
    }

    fn take_client(&mut self) -> FsResult<BlockClient> {
        self.client
            .take()
            .ok_or_else(|| FsError::common("RDMA reader is closed"))
    }

    async fn read_chunk(&mut self) -> FsResult<DataSlice> {
        self.drain_stale().await?;

        while self.in_flight.len() < self.depth
            && (self.requested < self.prefetch_end || self.in_flight.is_empty())
        {
            let lease = match self
                .env
                .mr_pool()
                .acquire_timeout(MR_ACQUIRE_QUICK_WAIT)
                .await
            {
                Ok(l) => l,
                Err(RdmaError::PoolExhausted) if !self.in_flight.is_empty() => break,
                Err(RdmaError::PoolExhausted) => self
                    .env
                    .mr_pool()
                    .acquire_timeout(self.data_timeout)
                    .await
                    .map_err(|e| {
                        FsError::io(std::io::Error::other(format!(
                            "rdma client MrPool acquire failed: {e}"
                        )))
                    })?,
                Err(e) => {
                    return Err(FsError::io(std::io::Error::other(format!(
                        "rdma client MrPool acquire failed: {e}"
                    ))));
                }
            };

            self.send_one_prefetch(lease).await?;
        }

        let mut entry = self.in_flight.pop_front().ok_or_else(|| {
            FsError::common(format!("No read request in flight at pos {}", self.pos))
        })?;
        let (slice, actual_len) = match self.await_entry(&mut entry, true).await {
            Ok(v) => v,
            Err(e) => {
                RdmaMetrics::global().record_qp_error(&e.to_string());
                drop(entry);
                return Err(e);
            }
        };
        let metrics = RdmaMetrics::global();
        metrics.record_bytes("read", "client", actual_len as u64);
        metrics.record_op_duration("read", entry.started_at.elapsed().as_secs_f64());
        self.pos += actual_len as i64;
        Ok(slice)
    }

    async fn send_one_prefetch(&mut self, lease: MrLease) -> FsResult<()> {
        let ep = self
            .conn
            .select_endpoint(None)
            .ok_or_else(|| FsError::common("no active RDMA endpoint available for read"))?;
        let req_len = self.chunk_size as usize;
        let rdma_seq = self.rdma_seq_id;
        let offset = self.requested;
        let remote_lease = lease
            .expose_for_remote_write(Arc::clone(&ep), req_len, self.session_nonce, rdma_seq)
            .map_err(|e| {
                FsError::io(std::io::Error::other(format!(
                    "rdma expose_for_remote_write failed: {e}"
                )))
            })?;
        // SAFETY: token is bound to `ep` and consumed exclusively by this `ReadBlock`
        // running frame; `remote_lease` remains active until `await_entry` observes
        // both `ImmEvent` and ORPC reply (or drains & quarantines on drop).
        let tok = unsafe { remote_lease.token() };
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
        let rpc_seq = self.next_rpc_seq_id()?;
        let header = DataHeaderProto {
            offset,
            flush: false,
            is_last: false,
            rdma_token: Some(proto_token),
            rdma_actual_len: None,
            chunk_crc32c: None,
        };

        let next_rdma_seq = rdma_seq
            .checked_add(1)
            .ok_or_else(|| FsError::common("RDMA reader rdma_seq_id overflow"))?;
        self.in_flight.push_back(PendingRdmaRead {
            rpc_seq_id: rpc_seq,
            rdma_seq_id: rdma_seq,
            req_len,
            remote_lease: Some(remote_lease),
            ep,
            started_at: std::time::Instant::now(),
        });
        self.rdma_seq_id = next_rdma_seq;
        self.requested += self.chunk_size;

        self.client_ref()?
            .send_rdma_read(self.req_id, rpc_seq, header)
            .await
    }

    async fn await_entry(
        &self,
        entry: &mut PendingRdmaRead,
        materialize_slice: bool,
    ) -> FsResult<(DataSlice, usize)> {
        let client = self.client_ref()?;
        let req_id = self.req_id;
        let rpc_seq = entry.rpc_seq_id;
        let rdma_seq = entry.rdma_seq_id;
        let session_token = self.session_token;
        let ep = &entry.ep;

        let mut got_orpc = false;
        let mut meta_opt: Option<ReadOrpcMeta> = None;
        let deadline = tokio::time::Instant::now() + self.data_timeout;
        let header_fut = client.receive_rdma_read_header(req_id, rpc_seq);
        tokio::pin!(header_fut);

        while meta_opt.is_none() {
            let wait_res = tokio::time::timeout_at(deadline, async {
                tokio::select! {
                    header_res = &mut header_fut, if !got_orpc => {
                        got_orpc = true;
                        match header_res {
                            Err(e) => {
                                let _ = self.rendezvous.cancel_seq(session_token, rdma_seq);
                                Err(e)
                            }
                            Ok(header) => {
                                let actual_len = header.rdma_actual_len.unwrap_or(0) as usize;
                                let meta = ReadOrpcMeta {
                                    actual_len,
                                    chunk_crc32c: header.chunk_crc32c,
                                    returned_nonce: header.rdma_token.as_ref().map(|t| t.session_nonce),
                                };
                                if actual_len == 0 {
                                    // Worker skips RDMA_WRITE_WITH_IMM when 0 bytes were read (EOF).
                                    let _ = self.rendezvous.cancel_seq(session_token, rdma_seq);
                                    Ok(Some(meta))
                                } else {
                                    match self
                                        .rendezvous
                                        .arrive_orpc(session_token, rdma_seq, meta)
                                        .map_err(|e| FsError::io(std::io::Error::other(format!("rdma rendezvous arrive_orpc failed: {e}"))))?
                                    {
                                        RendezvousState::BothArrived(m) => Ok(Some(m)),
                                        RendezvousState::WaitingPeer => Ok(None),
                                    }
                                }
                            }
                        }
                    }
                    imm_res = ep.recv_imm() => {
                        let imm = imm_res.map_err(|e| {
                            FsError::io(std::io::Error::other(format!("rdma recv_imm failed: {e}")))
                        })?;
                        ep.post_recv_imm(1).map_err(|e| {
                            FsError::io(std::io::Error::other(format!(
                                "rdma post_recv_imm(1) replenish failed: {e}"
                            )))
                        })?;
                        if let RendezvousState::BothArrived(m) = self
                            .rendezvous
                            .arrive_imm(session_token, imm.seq_id)
                            .map_err(|e| FsError::io(std::io::Error::other(format!("rdma rendezvous arrive_imm failed: {e}"))))?
                        {
                            Ok(Some(m))
                        } else {
                            Ok(None)
                        }
                    }
                }
            })
            .await;

            match wait_res {
                Ok(Ok(m)) => meta_opt = m,
                Ok(Err(e)) => return Err(e),
                Err(elapsed) => {
                    let _ = self.rendezvous.cancel_seq(session_token, rdma_seq);
                    return Err(FsError::from(elapsed).ctx(format!(
                        "RDMA read timed out waiting for completion (req_id={}, seq_id={})",
                        req_id, rdma_seq
                    )));
                }
            }
        }

        let meta = meta_opt.expect("loop exits with metadata");
        if let Some(returned) = meta.returned_nonce {
            if returned != self.session_nonce {
                return err_box!(
                    "RDMA read session_nonce mismatch: expected {}, got {}",
                    self.session_nonce,
                    returned
                );
            }
        }
        if meta.actual_len > entry.req_len {
            return err_box!(
                "RDMA read actual_len {} exceeded token capacity {}",
                meta.actual_len,
                entry.req_len
            );
        }

        let remote_lease = entry
            .remote_lease
            .take()
            .expect("PendingRdmaRead holds MrRemoteLease until completion");
        // SAFETY: Worker either reported `actual_len == 0` (no RDMA write issued)
        // OR `FenceRendezvous` matched both `ImmEvent` and ORPC reply for this `rdma_seq`.
        let lease = unsafe { remote_lease.assume_remote_write_finished() };

        if meta.actual_len == 0 {
            drop(lease);
            return Ok((DataSlice::empty(), 0));
        }

        if let Some(expected_crc) = meta.chunk_crc32c {
            let actual_crc = crc32c::crc32c(&lease.as_slice()[..meta.actual_len]);
            if actual_crc != expected_crc {
                drop(lease);
                return err_box!(
                    "RDMA read chunk CRC32C mismatch at seq {}: expected 0x{:08x}, got 0x{:08x}",
                    rdma_seq,
                    expected_crc,
                    actual_crc
                );
            }
        }

        if !materialize_slice {
            let discarded = meta.actual_len;
            drop(lease);
            return Ok((DataSlice::empty(), discarded));
        }

        let bytes = lease
            .into_bytes(meta.actual_len)
            .map_err(|e| FsError::common(format!("rdma client MrLease into_bytes failed: {e}")))?;
        Ok((DataSlice::Bytes(bytes), meta.actual_len))
    }

    async fn drain_stale(&mut self) -> FsResult<()> {
        while let Some(mut entry) = self.stale.pop_front() {
            let (_, discarded) = match self.await_entry(&mut entry, false).await {
                Ok(v) => v,
                Err(e) => {
                    drop(entry);
                    return Err(e);
                }
            };
            FsContext::get_metrics()
                .read_discarded_bytes
                .inc_by(discarded as i64);
        }
        Ok(())
    }

    async fn switch_to_tcp(&mut self, reason: &str) -> FsResult<Box<BlockReaderRemote>> {
        RdmaMetrics::global().record_fallback("session", "mid_read_fallback");
        self.env.record_metrics_snapshot();
        self.rendezvous.purge_session(self.session_token);
        if let Some(mut client) = self.client.take() {
            client.invalidate_rdma_conn();
            drop(client);
        }
        // Close conn endpoints before dropping outstanding `MrRemoteLease` entries so
        // slot quarantine sees drained endpoints without hanging.
        self.conn.close_all();
        self.in_flight.clear();
        self.stale.clear();
        self.env.trip_worker(&self.worker_address, reason);

        let mut tcp = BlockReaderRemote::new(
            &self.fs_context,
            self.block.clone(),
            self.worker_address.clone(),
            self.pos,
            self.len,
        )
        .await?;
        tcp.set_prefetch_end(self.prefetch_end);
        Ok(Box::new(tcp))
    }

    async fn complete(&mut self) -> FsResult<()> {
        self.stale.extend(self.in_flight.drain(..));
        self.drain_stale().await?;
        self.rendezvous.purge_session(self.session_token);
        let next_seq_id = self.next_rpc_seq_id()?;
        let client = self.take_client()?;
        client
            .read_commit(&self.block, self.req_id, next_seq_id)
            .await?;
        self.env.record_metrics_snapshot();
        client.release();
        Ok(())
    }
}

impl Drop for RdmaReaderInner {
    fn drop(&mut self) {
        self.rendezvous.purge_session(self.session_token);
        let clean_completed = self.client.is_none();
        if let Some(mut client) = self.client.take() {
            client.invalidate_rdma_conn();
        }
        if !clean_completed {
            self.conn.close_all();
        }
        self.in_flight.clear();
        self.stale.clear();
    }
}
