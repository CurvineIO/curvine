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

#![allow(unused)]

use crate::block::block_writer::WriterAdapter::{Local, Remote};
use crate::block::{BlockWriterLocal, BlockWriterRemote};
use crate::file::FsContext;
use curvine_core_error::err_box;
use curvine_core_error::ErrorExt;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_io::DataSlice;
use curvine_metrics::Gauge;
use curvine_model::{
    BlockLocation, CommitBlock, ExtendedBlock, LocatedBlock, StorageType, WorkerAddress,
};
use curvine_runtime::common::TimeSpent;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use futures::future::join_all;
use log::{info, warn};
use std::sync::Arc;

// Whether a partial open failure may cancel/abort a block that already has
// worker-side write state. Reopening a committed block (the master reports
// len > 0, or the write offset is non-zero) must not be rolled back: a cancel
// commit would abort the already committed replicas on the workers. SPDK
// rewrites reuse the extent without preserving the committed state
// (BdevLayout::prepare_write), so aborting such a rewrite would free an
// extent the master still references. Newly allocated blocks (len == 0 and
// pos == 0) have no committed state and are cancelled best-effort.
pub(crate) fn rollback_on_failure(block: &ExtendedBlock, pos: i64) -> bool {
    block.len == 0 && pos == 0
}

async fn finish_all_cancellations<I, F>(futures: I) -> FsResult<()>
where
    I: IntoIterator<Item = F>,
    F: std::future::Future<Output = FsResult<()>>,
{
    let mut first_error = None;
    for result in join_all(futures).await {
        if let Err(e) = result {
            if first_error.is_none() {
                first_error = Some(e);
            }
        }
    }

    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

// An adapter that was opened against one replica and can be cancelled again.
trait OpenedAdapter {
    fn worker_address(&self) -> &WorkerAddress;
    async fn cancel(&mut self) -> FsResult<()>;
}

impl OpenedAdapter for WriterAdapter {
    fn worker_address(&self) -> &WorkerAddress {
        WriterAdapter::worker_address(self)
    }

    async fn cancel(&mut self) -> FsResult<()> {
        WriterAdapter::cancel(self).await
    }
}

// Best-effort cancellation of the adapters already opened in this round.
// Every adapter is attempted; the first cancellation error is preserved,
// but it never masks the primary error from the caller.
async fn cancel_opened<T>(inners: &mut [T]) -> FsResult<()>
where
    T: OpenedAdapter,
{
    let futures = inners.iter_mut().map(|writer| {
        let worker_addr = writer.worker_address().clone();
        async move {
            writer
                .cancel()
                .await
                .map_err(|e| e.ctx(format!("failed to cancel block on {}", worker_addr)))
        }
    });
    finish_all_cancellations(futures).await
}

// Opens each replica in `0..num_replicas`.
//
// When `allow_degrade` is true, individual open failures are reported via
// `on_failure` and skipped as long as at least one replica opens; if all
// replicas fail, the first open error is returned. The caller logs the
// degraded open.
//
// When `allow_degrade` is false and a replica fails to open, any adapters
// already opened in this round are cancelled best-effort when `cancel_on_failure`
// is set, and the original open error is returned.
async fn open_all<T, F, Fut, OnFail>(
    num_replicas: usize,
    cancel_on_failure: bool,
    allow_degrade: bool,
    mut open: F,
    mut on_failure: OnFail,
) -> FsResult<Vec<T>>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = FsResult<T>>,
    T: OpenedAdapter,
    OnFail: FnMut(usize, &FsError),
{
    let mut inners = Vec::with_capacity(num_replicas);
    let mut first_err: Option<FsError> = None;

    for idx in 0..num_replicas {
        match open(idx).await {
            Ok(adapter) => inners.push(adapter),
            Err(e) => {
                on_failure(idx, &e);
                if !allow_degrade {
                    // Partial open failure: best-effort cancel the replicas opened
                    // in this round so worker-side write state is reclaimed.
                    // Cancellation errors are logged only; the original open
                    // error remains the primary error returned to the caller.
                    if cancel_on_failure {
                        if let Err(cancel_err) = cancel_opened(&mut inners).await {
                            warn!(
                                "failed to cancel {} replicas opened before open failure: {}",
                                inners.len(),
                                cancel_err
                            );
                        }
                    }
                    return Err(e);
                }
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }

    if inners.is_empty() {
        return Err(first_err.unwrap_or_else(|| FsError::common("No available replica writer")));
    }

    Ok(inners)
}

/// Asks the master for replacement replicas of a freshly allocated block
/// whose replicas failed to open before any byte was written (#2966).
///
/// `failed` lists every worker id that failed to open for this block so far,
/// including the ones an earlier request already replaced. The returned
/// block carries its full new replica list.
pub trait ReplicaReplacer {
    fn replace(
        &self,
        block: &ExtendedBlock,
        failed: &[u32],
    ) -> impl std::future::Future<Output = FsResult<LocatedBlock>> + Send;
}

/// Placeholder for writers that never request replacements.
struct NoReplacer;

impl ReplicaReplacer for NoReplacer {
    async fn replace(&self, block: &ExtendedBlock, _: &[u32]) -> FsResult<LocatedBlock> {
        err_box!("replica replacement is disabled for block {}", block.id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplaceOutcome {
    /// Every failed replica was replaced.
    Replaced,
    /// The master had no spare worker (`FsError::NoAvailableWorker`), or the
    /// attempts ran out with replicas still missing.
    Degraded,
    /// The replacement request itself failed, e.g. an RPC error or a master
    /// without `RequestReplacementWorker`.
    RpcError,
}

impl ReplaceOutcome {
    fn label(self) -> &'static str {
        match self {
            ReplaceOutcome::Replaced => "replaced",
            ReplaceOutcome::Degraded => "degraded",
            ReplaceOutcome::RpcError => "rpc_error",
        }
    }
}

/// Refills `inners` up to its original replica count after open failures on
/// a fresh block (#2966).
///
/// Each attempt asks `replace` for new locations, passing every worker that
/// failed for this block so far, and opens the returned workers that are
/// neither already open nor known to have failed. A replacement that fails
/// to open is reported via `on_failure` and joins the next request. Earlier
/// failures stay in every request: the master excludes the block's current
/// replicas, the listed workers and the client's `exclude_workers`, which
/// holds only open breakers (#2967), so a worker replaced after a
/// request-level or below-threshold transient error would otherwise be
/// eligible again. Stops after `attempts` requests, when every replica is
/// open, or on the first `replace` error; the writer then keeps the replicas
/// it has, as the degraded open did before. A `FsError::NoAvailableWorker`
/// answer counts as `Degraded`, any other `replace` error as `RpcError`.
/// Returns the outcome and the last block the master returned.
async fn replace_failed_replicas<T, Rep, RepFut, Open, OpenFut, OnFail>(
    inners: &mut Vec<T>,
    failed: Vec<u32>,
    attempts: u32,
    mut replace: Rep,
    mut open: Open,
    mut on_failure: OnFail,
) -> (ReplaceOutcome, Option<LocatedBlock>)
where
    T: OpenedAdapter,
    Rep: FnMut(Vec<u32>) -> RepFut,
    RepFut: std::future::Future<Output = FsResult<LocatedBlock>>,
    Open: FnMut(LocatedBlock, WorkerAddress) -> OpenFut,
    OpenFut: std::future::Future<Output = FsResult<T>>,
    OnFail: FnMut(&WorkerAddress, &FsError),
{
    let target = inners.len() + failed.len();
    let mut all_failed = failed.clone();
    // Failures since the previous request. Every request sends `all_failed`;
    // this only tells whether asking again can get a different answer.
    let mut pending = failed;
    let mut last = None;

    for _ in 0..attempts {
        if inners.len() >= target {
            break;
        }
        if pending.is_empty() {
            // The master returned fewer workers than asked and nothing new
            // failed: asking again would get the same answer.
            break;
        }
        pending.clear();
        let located = match replace(all_failed.clone()).await {
            Ok(v) => v,
            Err(e) => {
                // The caller logs the outcome once per open.
                info!(
                    "replica replacement request failed ({}), {} of {} replica(s) open",
                    e,
                    inners.len(),
                    target
                );
                let outcome = if matches!(e, FsError::NoAvailableWorker(_)) {
                    ReplaceOutcome::Degraded
                } else {
                    ReplaceOutcome::RpcError
                };
                return (outcome, last);
            }
        };
        let fresh: Vec<WorkerAddress> = located
            .locs
            .iter()
            .filter(|addr| {
                !all_failed.contains(&addr.worker_id)
                    && !inners
                        .iter()
                        .any(|w| w.worker_address().worker_id == addr.worker_id)
            })
            .cloned()
            .collect();
        last = Some(located.clone());
        if fresh.is_empty() {
            break;
        }
        for addr in fresh {
            if inners.len() >= target {
                break;
            }
            match open(located.clone(), addr.clone()).await {
                Ok(adapter) => inners.push(adapter),
                Err(e) => {
                    on_failure(&addr, &e);
                    all_failed.push(addr.worker_id);
                    pending.push(addr.worker_id);
                }
            }
        }
    }

    if inners.len() >= target {
        (ReplaceOutcome::Replaced, last)
    } else {
        (ReplaceOutcome::Degraded, last)
    }
}

/// Reconciles the per-replica `join_all` results against `inners`.
///
/// Failed adapters are reported via `on_failure` and dropped (closing their
/// connections without returning them to the pool). When `allow_degrade` is
/// true and at least one adapter succeeds, returns `Ok(())`; otherwise returns
/// the first error.
fn reconcile_replicas<T, OnFail>(
    inners: &mut Vec<T>,
    results: Vec<FsResult<()>>,
    allow_degrade: bool,
    op_name: &str,
    mut on_failure: OnFail,
) -> FsResult<()>
where
    T: OpenedAdapter,
    OnFail: FnMut(&WorkerAddress, &FsError),
{
    if inners.is_empty() {
        return err_box!("No available replica writer for {}", op_name);
    }
    if results.iter().all(Result::is_ok) {
        return Ok(());
    }

    let mut first_err: Option<(WorkerAddress, FsError)> = None;
    let mut survivors = Vec::with_capacity(inners.len());

    debug_assert_eq!(inners.len(), results.len());
    for (adapter, res) in inners.drain(..).zip(results) {
        match res {
            Ok(()) => survivors.push(adapter),
            Err(e) => {
                let addr = adapter.worker_address().clone();
                on_failure(&addr, &e);
                if first_err.is_none() {
                    first_err = Some((addr, e));
                }
                drop(adapter);
            }
        }
    }
    *inners = survivors;

    match first_err {
        None => Ok(()),
        Some((addr, e)) if !allow_degrade || inners.is_empty() => {
            Err(e.ctx(format!("failed to {} block on {}", op_name, addr)))
        }
        Some((addr, e)) => {
            warn!(
                "degrading block write pipeline on {}: {} failed ({}), {} surviving replica(s) remain",
                op_name,
                addr,
                e,
                inners.len()
            );
            Ok(())
        }
    }
}

enum WriterAdapter {
    Local(BlockWriterLocal),
    Remote(BlockWriterRemote),
}

impl WriterAdapter {
    fn worker_address(&self) -> &WorkerAddress {
        match self {
            Local(f) => f.worker_address(),
            Remote(f) => f.worker_address(),
        }
    }

    fn actual_storage_type(&self) -> StorageType {
        match self {
            Local(f) => f.actual_storage_type(),
            Remote(f) => f.actual_storage_type(),
        }
    }

    async fn write(&mut self, buf: DataSlice) -> FsResult<()> {
        match self {
            Local(f) => f.write(buf).await,
            Remote(f) => f.write(buf).await,
        }
    }

    fn blocking_write(&mut self, rt: &Runtime, buf: DataSlice) -> FsResult<()> {
        match self {
            Local(f) => f.blocking_write(buf.clone()),
            Remote(f) => rt.block_on(f.write(buf.clone())),
        }
    }

    async fn flush(&mut self) -> FsResult<()> {
        match self {
            Local(f) => f.flush().await,
            Remote(f) => f.flush().await,
        }
    }

    async fn complete(&mut self) -> FsResult<()> {
        match self {
            Local(f) => f.complete().await,
            Remote(f) => f.complete().await,
        }
    }

    async fn cancel(&mut self) -> FsResult<()> {
        match self {
            Local(f) => f.cancel().await,
            Remote(f) => f.cancel().await,
        }
    }

    fn remaining(&self) -> i64 {
        match self {
            Local(f) => f.remaining(),
            Remote(f) => f.remaining(),
        }
    }

    fn pos(&self) -> i64 {
        match self {
            Local(f) => f.pos(),
            Remote(f) => f.pos(),
        }
    }

    // Add seek support for WriterAdapter
    async fn seek(&mut self, pos: i64) -> FsResult<()> {
        match self {
            Local(f) => f.seek(pos).await,
            Remote(f) => f.seek(pos).await,
        }
    }

    fn len(&self) -> i64 {
        match self {
            Local(f) => f.len(),
            Remote(f) => f.len(),
        }
    }

    // Create new WriterAdapter
    async fn new(
        fs_context: Arc<FsContext>,
        located_block: &LocatedBlock,
        worker_addr: &WorkerAddress,
        pos: i64,
        block_size: i64,
    ) -> FsResult<Self> {
        let conf = &fs_context.conf.client;
        // SPDK bypasses kernel — no local path for writes.
        // Use has_spdk (from worker-reported actual storage type)
        let short_circuit = conf.short_circuit
            && fs_context.is_local_worker(worker_addr)
            && !located_block.has_spdk;

        let adapter = if short_circuit {
            match BlockWriterLocal::new(
                fs_context.clone(),
                located_block.block.clone(),
                worker_addr.clone(),
                pos,
                block_size,
            )
            .await
            {
                Ok(writer) => Local(writer),
                Err(FsError::NoLocalPath(_)) => {
                    // Server has no local path for this block (e.g. SPDK bdev).
                    // BlockWriterLocal already aborted the open; retry via remote.
                    let writer = BlockWriterRemote::new(
                        &fs_context,
                        located_block.block.clone(),
                        worker_addr.clone(),
                        pos,
                        block_size,
                    )
                    .await?;
                    Remote(writer)
                }
                Err(e) => return Err(e),
            }
        } else {
            let writer = BlockWriterRemote::new(
                &fs_context,
                located_block.block.clone(),
                worker_addr.clone(),
                pos,
                block_size,
            )
            .await?;
            Remote(writer)
        };

        Ok(adapter)
    }
}

/// Keeps `client_write_inflight_requests` balanced when the enclosing future is
/// dropped. `CallCtx::abandon` aborts the buffer task mid-write, so a plain
/// `inc`/`dec` pair would leak one in-flight slot per aborted chunk.
struct InflightGuard<'a>(&'a Gauge);

impl<'a> InflightGuard<'a> {
    fn new(gauge: &'a Gauge) -> Self {
        gauge.inc();
        Self(gauge)
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// Marks `fatal_err` if dropped before `disarm()` is called, ensuring an
/// interrupted mutating async operation latches the aggregate `BlockWriter`
/// unusable so retries cannot duplicate bytes across diverged replicas.
struct CancelLatch<'a> {
    fatal_err: &'a mut Option<String>,
    op_name: &'static str,
    armed: bool,
}

impl<'a> CancelLatch<'a> {
    fn new(fatal_err: &'a mut Option<String>, op_name: &'static str) -> Self {
        Self {
            fatal_err,
            op_name,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelLatch<'_> {
    fn drop(&mut self) {
        if self.armed && self.fatal_err.is_none() {
            *self.fatal_err = Some(format!(
                "interrupted during {} (replicas may have diverged)",
                self.op_name
            ));
        }
    }
}

pub struct BlockWriter {
    inners: Vec<WriterAdapter>,
    locate: LocatedBlock,
    fs_context: Arc<FsContext>,
    block_size: i64,
    /// True only for freshly allocated multi-replica blocks (`len == 0 && pos == 0`
    /// and `locs.len() >= 2`). Reopened committed blocks cannot drop replicas
    /// without Master removing stale locations, otherwise readers could see stale data.
    allow_degrade: bool,
    /// Latched fatal error for this writer: set when a strict (`!allow_degrade`)
    /// operation fails, all replicas fail, or an async mutating operation is
    /// cancelled mid-flight. Rejects subsequent I/O and `complete()`, while
    /// `cancel()` remains allowed for best-effort cleanup of surviving replicas.
    fatal_err: Option<String>,
}

impl BlockWriter {
    pub async fn new(
        fs_context: Arc<FsContext>,
        locate: LocatedBlock,
        pos: i64,
        block_size: i64,
    ) -> FsResult<Self> {
        Self::open_with_replacer(fs_context, locate, pos, block_size, None::<&NoReplacer>).await
    }

    /// Opens the block like [`BlockWriter::new`]. When a replica of a freshly
    /// allocated multi-replica block fails to open, asks `replacer` for
    /// replacement workers (up to `client.write_replace_worker_attempts`
    /// requests) before degrading to the surviving replicas (#2966).
    pub async fn open_with_replacer<R: ReplicaReplacer>(
        fs_context: Arc<FsContext>,
        locate: LocatedBlock,
        pos: i64,
        block_size: i64,
        replacer: Option<&R>,
    ) -> FsResult<Self> {
        if locate.locs.is_empty() {
            return err_box!("There is no available worker");
        }

        let is_fresh = rollback_on_failure(&locate.block, pos);
        let allow_degrade = is_fresh && locate.locs.len() >= 2;
        let attempts = fs_context.conf.client.write_replace_worker_attempts;
        let may_replace_all = allow_degrade && replacer.is_some() && attempts > 0;
        let mut failed_addrs = Vec::new();
        let mut open_err: Option<String> = None;
        let mut open_failure = None;
        let open_result = open_all(
            locate.locs.len(),
            is_fresh,
            allow_degrade,
            |idx| {
                let fs_context = fs_context.clone();
                let locate = &locate;
                async move {
                    let addr = &locate.locs[idx];
                    WriterAdapter::new(fs_context, locate, addr, pos, block_size).await
                }
            },
            |idx, e| {
                let addr = &locate.locs[idx];
                fs_context.record_worker_failure(addr, e);
                if allow_degrade {
                    failed_addrs.push(addr.clone());
                    open_err.get_or_insert_with(|| e.to_string());
                }
            },
        )
        .await;
        let mut inners = match open_result {
            Ok(inners) => inners,
            Err(err) if may_replace_all && failed_addrs.len() == locate.locs.len() => {
                open_failure = Some(err);
                Vec::new()
            }
            Err(err) => return Err(err),
        };

        let mut locate = locate;
        if let Some(replacer) = replacer.filter(|_| !failed_addrs.is_empty() && attempts > 0) {
            let failed: Vec<u32> = failed_addrs.iter().map(|a| a.worker_id).collect();
            let block = locate.block.clone();
            let (outcome, last) =
                replace_failed_replicas(
                    &mut inners,
                    failed,
                    attempts,
                    |failed| {
                        let block = &block;
                        async move { replacer.replace(block, &failed).await }
                    },
                    |located, addr| {
                        let fs_context = fs_context.clone();
                        async move {
                            WriterAdapter::new(fs_context, &located, &addr, pos, block_size).await
                        }
                    },
                    |addr, e| {
                        // Classified like the original open callback: a
                        // request-level error drops the replacement from
                        // this block without excluding the worker from
                        // later allocations (#2967).
                        fs_context.record_worker_failure(addr, e);
                        failed_addrs.push(addr.clone());
                    },
                )
                .await;
            FsContext::get_metrics()
                .write_replica_replacement
                .with_label_values(&[outcome.label()])
                .inc();
            if let Some(last) = last {
                locate.has_spdk |= last.has_spdk;
            }
            // Keep only the replicas actually open, so callers caching this
            // block (seek-back reopen) target the replacement workers.
            locate.locs = inners.iter().map(|w| w.worker_address().clone()).collect();
            if outcome == ReplaceOutcome::Replaced {
                info!(
                    "replaced failed replica(s) of block {}, {} replica(s) open",
                    locate.block.id,
                    inners.len()
                );
            } else {
                warn!(
                    "could not replace every failed replica of block {} after replica open failed ({}): {}, writing {} replica(s)",
                    locate.block.id,
                    open_err.as_deref().unwrap_or_default(),
                    outcome.label(),
                    inners.len()
                );
            }
        } else if let Some(err) = open_err {
            warn!(
                "degrading block write pipeline on open: replica open failed ({}), {} surviving replica(s) remain",
                err,
                inners.len()
            );
        }

        if inners.is_empty() {
            return Err(
                open_failure.unwrap_or_else(|| FsError::common("No available replica writer"))
            );
        }

        let writer = Self {
            inners,
            locate,
            fs_context,
            block_size,
            allow_degrade,
            fatal_err: None,
        };
        for addr in failed_addrs {
            writer.spawn_best_effort_cancel(addr);
        }
        Ok(writer)
    }

    /// The block and the replicas this writer opened.
    pub fn located_block(&self) -> &LocatedBlock {
        &self.locate
    }

    fn check_usable(&self, op_name: &str) -> FsResult<()> {
        if let Some(reason) = &self.fatal_err {
            return err_box!("BlockWriter is unusable for {}: {}", op_name, reason);
        }
        if self.inners.is_empty() {
            return err_box!("No available replica writer for {}", op_name);
        }
        Ok(())
    }

    /// Best-effort async Cancel on a fresh connection for an evicted fresh replica
    /// so its partial `Writing` block on the worker can be reclaimed without
    /// blocking the write pipeline.
    fn spawn_best_effort_cancel(&self, addr: WorkerAddress) {
        let fs_context = self.fs_context.clone();
        let block = self.locate.block.clone();
        let block_size = self.block_size;
        let rt = fs_context.clone_runtime();
        rt.spawn(async move {
            let cancel_fut = async {
                let mut writer =
                    BlockWriterRemote::new(&fs_context, block, addr.clone(), 0, block_size).await?;
                writer.cancel().await
            };
            match tokio::time::timeout(std::time::Duration::from_secs(5), cancel_fut).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    warn!(
                        "best-effort cancel for evicted replica {} failed: {}",
                        addr, e
                    );
                }
                Err(_) => {
                    warn!("best-effort cancel for evicted replica {} timed out", addr);
                }
            }
        });
    }

    fn reconcile_op(&mut self, results: Vec<FsResult<()>>, op_name: &str) -> FsResult<()> {
        let mut evicted = Vec::new();
        let fs_context = &self.fs_context;
        let res = reconcile_replicas(
            &mut self.inners,
            results,
            self.allow_degrade,
            op_name,
            |addr, e| {
                // The replica leaves this block's pipeline on any error, but
                // whether the worker is excluded from later allocations
                // depends on the error class (#2967).
                fs_context.record_worker_failure(addr, e);
                evicted.push(addr.clone());
            },
        );
        if self.allow_degrade {
            for addr in evicted {
                self.spawn_best_effort_cancel(addr);
            }
        }
        if let Err(ref e) = res {
            self.fatal_err = Some(e.to_string());
        }
        res
    }

    pub async fn write(&mut self, chunk: DataSlice) -> FsResult<()> {
        self.check_usable("write")?;
        let chunk = chunk.freeze();
        let metrics = FsContext::get_metrics();
        let started = TimeSpent::new();
        let inflight = InflightGuard::new(&metrics.write_inflight);
        let cancel_latch = CancelLatch::new(&mut self.fatal_err, "write");
        let results = join_all(
            self.inners
                .iter_mut()
                .map(|writer| writer.write(chunk.clone())),
        )
        .await;
        cancel_latch.disarm();
        drop(inflight);
        metrics.write_backend_us.observe(started.used_us() as f64);
        self.reconcile_op(results, "write")
    }

    pub(crate) async fn write_group(&mut self, chunks: Vec<DataSlice>, bytes: i64) -> FsResult<()> {
        self.check_usable("write")?;
        if let [Remote(remote)] = self.inners.as_mut_slice() {
            if chunks
                .iter()
                .all(|c| matches!(c, DataSlice::Bytes(_) | DataSlice::Buffer(_)))
            {
                let metrics = FsContext::get_metrics();
                let started = TimeSpent::new();
                let _inflight = InflightGuard::new(&metrics.write_inflight);
                let cancel_latch = CancelLatch::new(&mut self.fatal_err, "write");
                let result = remote.write_group(chunks, bytes).await;
                cancel_latch.disarm();
                metrics.write_backend_us.observe(started.used_us() as f64);
                return self.reconcile_op(vec![result], "write");
            }
        }
        for chunk in chunks {
            self.write(chunk).await?;
        }
        Ok(())
    }

    pub fn blocking_write(&mut self, rt: &Runtime, chunk: DataSlice) -> FsResult<()> {
        rt.block_on(self.write(chunk))
    }

    pub async fn flush(&mut self) -> FsResult<()> {
        self.check_usable("flush")?;
        let cancel_latch = CancelLatch::new(&mut self.fatal_err, "flush");
        let results = join_all(self.inners.iter_mut().map(WriterAdapter::flush)).await;
        cancel_latch.disarm();
        self.reconcile_op(results, "flush")
    }

    pub async fn complete(&mut self) -> FsResult<CommitBlock> {
        self.check_usable("complete")?;
        let cancel_latch = CancelLatch::new(&mut self.fatal_err, "complete");
        let results = join_all(self.inners.iter_mut().map(WriterAdapter::complete)).await;
        cancel_latch.disarm();
        self.reconcile_op(results, "complete")?;
        // Every surviving replica committed the block: clear its transient
        // error count, or close its breaker if this was a half-open probe.
        for writer in &self.inners {
            self.fs_context
                .record_worker_success(writer.worker_address());
        }
        Ok(self.to_commit_block())
    }

    pub async fn cancel(&mut self) -> FsResult<()> {
        cancel_opened(&mut self.inners).await
    }

    pub fn remaining(&self) -> i64 {
        self.inners.first().map_or(0, WriterAdapter::remaining)
    }

    pub fn has_remaining(&self) -> bool {
        self.remaining() > 0
    }

    pub fn pos(&self) -> i64 {
        self.inners.first().map_or(0, WriterAdapter::pos)
    }

    pub fn len(&self) -> i64 {
        self.inners.first().map_or(0, WriterAdapter::len)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // Get block ID for cache management
    pub fn block_id(&self) -> i64 {
        self.locate.block.id
    }

    // Implement seek support for random writes
    pub async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 {
            return err_box!("Cannot seek to negative position: {}", pos);
        }
        if pos > self.block_size {
            return err_box!(
                "Seek position {} exceeds block capacity {}",
                pos,
                self.block_size
            );
        }
        self.check_usable("seek")?;

        let cancel_latch = CancelLatch::new(&mut self.fatal_err, "seek");
        let results = join_all(self.inners.iter_mut().map(|writer| writer.seek(pos))).await;
        cancel_latch.disarm();
        self.reconcile_op(results, "seek")
    }

    pub fn to_commit_block(&self) -> CommitBlock {
        let locs = self
            .inners
            .iter()
            .map(|writer| {
                BlockLocation::new(
                    writer.worker_address().worker_id,
                    writer.actual_storage_type(),
                )
            })
            .collect();

        CommitBlock {
            block_id: self.locate.block.id,
            block_len: self.len(),
            locations: locs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        cancel_opened, finish_all_cancellations, open_all, reconcile_replicas,
        replace_failed_replicas, rollback_on_failure, InflightGuard, OpenedAdapter, ReplaceOutcome,
    };
    use curvine_error::{FsError, FsResult};
    use curvine_metrics::Metrics;
    use curvine_model::{ExtendedBlock, FileType, LocatedBlock, StorageType, WorkerAddress};
    use futures::future::join_all;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn inflight_guard_releases_the_slot_on_drop() {
        let gauge = Metrics::new_gauge("test_inflight_guard_drop", "test gauge").unwrap();
        {
            let _guard = InflightGuard::new(&gauge);
            assert_eq!(gauge.get(), 1);
        }
        assert_eq!(gauge.get(), 0);
    }

    // The buffer task is aborted by CallCtx::abandon while a write is awaiting
    // its replicas; the drop guard must release the in-flight slot.
    #[tokio::test]
    async fn inflight_guard_releases_the_slot_when_the_task_is_aborted() {
        let gauge = Metrics::new_gauge("test_inflight_guard_abort", "test gauge").unwrap();

        let task = {
            let gauge = gauge.clone();
            tokio::spawn(async move {
                let _guard = InflightGuard::new(&gauge);
                std::future::pending::<()>().await;
            })
        };
        tokio::task::yield_now().await;
        assert_eq!(gauge.get(), 1);

        task.abort();
        let _ = task.await;
        assert_eq!(gauge.get(), 0);
    }

    #[tokio::test]
    async fn cancellation_attempts_all_futures_and_returns_an_error() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let futures = (0..3).map(|index| {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                if index == 1 {
                    Err(FsError::common("injected cancellation failure"))
                } else {
                    Ok(())
                }
            }
        });

        assert!(finish_all_cancellations(futures).await.is_err());
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "one failure must not prevent the remaining cancellations"
        );
    }

    #[derive(Clone, Debug)]
    struct ScriptedWriter {
        calls: Arc<AtomicUsize>,
        fail_cancel: bool,
        worker_id: u32,
    }

    impl ScriptedWriter {
        fn new(calls: Arc<AtomicUsize>, fail_cancel: bool, worker_id: u32) -> Self {
            Self {
                calls,
                fail_cancel,
                worker_id,
            }
        }
    }

    impl OpenedAdapter for ScriptedWriter {
        fn worker_address(&self) -> &WorkerAddress {
            // Return a stable address so the ctx wrapping in cancel_opened works.
            static ADDR: std::sync::OnceLock<WorkerAddress> = std::sync::OnceLock::new();
            ADDR.get_or_init(WorkerAddress::default)
        }

        async fn cancel(&mut self) -> FsResult<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_cancel {
                Err(FsError::common("injected cancellation failure"))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn failed_replica_open_cancels_adapters_opened_before_failure() {
        let calls = Arc::new(AtomicUsize::new(0));
        // Replica 0 opens fine, replica 1 fails to open: the adapter opened
        // for replica 0 must be cancelled exactly once and the original open
        // error of replica 1 must be returned.
        let script = vec![(false, false), (true, false)]; // (fail_open, fail_cancel)

        let err = open_all(
            2,
            true,
            false,
            |idx| {
                let script = script.clone();
                let calls = calls.clone();
                async move {
                    let (fail_open, fail_cancel) = script[idx];
                    if fail_open {
                        Err(FsError::common("injected open failure"))
                    } else {
                        Ok(ScriptedWriter::new(calls, fail_cancel, idx as u32))
                    }
                }
            },
            |_, _| {},
        )
        .await;

        assert!(err.is_err());
        let err_msg = err.unwrap_err().to_string();
        assert!(
            err_msg.contains("injected open failure"),
            "primary error must be the original open error, got: {err_msg}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the adapter opened before the failure must be cancelled exactly once"
        );
    }

    #[tokio::test]
    async fn failed_replica_open_with_failing_cancel_still_returns_open_error() {
        let calls = Arc::new(AtomicUsize::new(0));
        // Replica 0 opens fine and its cancellation fails; replica 1 fails to
        // open. The caller must still get the original open error of replica 1.
        let script = vec![(false, true), (true, false)];

        let err = open_all(
            2,
            true,
            false,
            |idx| {
                let script = script.clone();
                let calls = calls.clone();
                async move {
                    let (fail_open, fail_cancel) = script[idx];
                    if fail_open {
                        Err(FsError::common("injected open failure"))
                    } else {
                        Ok(ScriptedWriter::new(calls, fail_cancel, idx as u32))
                    }
                }
            },
            |_, _| {},
        )
        .await;

        assert!(err.is_err());
        let err_msg = err.unwrap_err().to_string();
        assert!(
            err_msg.contains("injected open failure"),
            "primary error must be the original open error, got: {err_msg}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "cancel must still be attempted even when the original error wins"
        );
    }

    #[tokio::test]
    async fn successful_open_never_cancels_any_adapter() {
        let calls = Arc::new(AtomicUsize::new(0));

        let inners = open_all(
            3,
            true,
            true,
            |idx| {
                let calls = calls.clone();
                async move { Ok(ScriptedWriter::new(calls, false, idx as u32)) }
            },
            |_, _| {},
        )
        .await
        .unwrap();

        assert_eq!(inners.len(), 3);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no cancellation when all replicas open successfully"
        );
    }

    #[tokio::test]
    async fn open_all_degrades_on_single_failure_when_allowed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let failed_indices = Arc::new(std::sync::Mutex::new(Vec::new()));
        let script = vec![false, true, false];

        let inners = open_all(
            3,
            true,
            true,
            |idx| {
                let script = script.clone();
                let calls = calls.clone();
                async move {
                    if script[idx] {
                        Err(FsError::common("injected open failure"))
                    } else {
                        Ok(ScriptedWriter::new(calls, false, idx as u32))
                    }
                }
            },
            |idx, _| {
                failed_indices.lock().unwrap().push(idx);
            },
        )
        .await
        .unwrap();

        assert_eq!(inners.len(), 2);
        assert_eq!(
            inners.iter().map(|w| w.worker_id).collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(*failed_indices.lock().unwrap(), vec![1]);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "surviving replicas must not be cancelled when open degrades"
        );
    }

    #[tokio::test]
    async fn open_all_fails_when_all_replicas_fail_even_when_degrade_allowed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let failed_indices = Arc::new(std::sync::Mutex::new(Vec::new()));

        let err =
            open_all(
                2,
                true,
                true,
                |idx| async move {
                    Err::<ScriptedWriter, _>(FsError::common(format!("open err {idx}")))
                },
                |idx, _| {
                    failed_indices.lock().unwrap().push(idx);
                },
            )
            .await
            .unwrap_err();

        assert!(err.to_string().contains("open err 0"));
        assert_eq!(*failed_indices.lock().unwrap(), vec![0, 1]);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn cancel_opened_attempts_all_adapters_and_preserves_first_error() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut inners = vec![
            ScriptedWriter::new(calls.clone(), false, 0),
            ScriptedWriter::new(calls.clone(), true, 1),
            ScriptedWriter::new(calls.clone(), false, 2),
        ];

        let result = cancel_opened(&mut inners).await;

        assert!(result.is_err());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "one failing cancel must not prevent the remaining cancellations"
        );
    }

    #[test]
    fn rollback_on_failure_gates_on_freshly_allocated_blocks() {
        let new_block = LocatedBlock::new(
            ExtendedBlock::new(1, 0, StorageType::Ssd, FileType::File),
            vec![],
        );
        assert!(rollback_on_failure(&new_block, 0));
        // A non-zero write offset means the caller seeks into existing data.
        assert!(!rollback_on_failure(&new_block, 64));

        // The master reports committed blocks with len > 0 (see
        // acquire_new_block: newly allocated blocks always carry len 0).
        let committed = LocatedBlock::new(
            ExtendedBlock::new(1, 64, StorageType::Ssd, FileType::File),
            vec![],
        );
        assert!(!rollback_on_failure(&committed, 0));
        assert!(!rollback_on_failure(&committed, 64));
    }

    struct MockReplica {
        addr: WorkerAddress,
        ops: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        fail_on_op: Option<usize>,
    }

    impl MockReplica {
        fn new(
            worker_id: u32,
            ops: Arc<AtomicUsize>,
            drops: Arc<AtomicUsize>,
            fail_on_op: Option<usize>,
        ) -> Self {
            Self {
                addr: WorkerAddress {
                    worker_id,
                    hostname: format!("worker-{worker_id}"),
                    ip_addr: "127.0.0.1".to_string(),
                    rpc_port: 8997,
                    web_port: 9001,
                },
                ops,
                drops,
                fail_on_op,
            }
        }

        async fn run_op(&mut self) -> FsResult<()> {
            let n = self.ops.fetch_add(1, Ordering::SeqCst);
            if self.fail_on_op == Some(n) {
                Err(FsError::common(format!(
                    "injected error on worker {}",
                    self.addr.worker_id
                )))
            } else {
                Ok(())
            }
        }
    }

    impl Drop for MockReplica {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl OpenedAdapter for MockReplica {
        fn worker_address(&self) -> &WorkerAddress {
            &self.addr
        }

        async fn cancel(&mut self) -> FsResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn reconcile_replicas_degrades_on_single_failure_and_keeps_survivors() {
        let ops = [
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        ];
        let drops = [
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        ];
        let mut inners = vec![
            MockReplica::new(1, ops[0].clone(), drops[0].clone(), None),
            MockReplica::new(2, ops[1].clone(), drops[1].clone(), Some(0)),
            MockReplica::new(3, ops[2].clone(), drops[2].clone(), None),
        ];

        let mut failed_ids = Vec::new();
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        reconcile_replicas(&mut inners, results, true, "write", |addr, _| {
            failed_ids.push(addr.worker_id);
        })
        .expect("single replica failure with 3 replicas must degrade and succeed");

        assert_eq!(failed_ids, vec![2]);
        assert_eq!(
            drops[1].load(Ordering::SeqCst),
            1,
            "failed adapter must be dropped"
        );
        assert_eq!(drops[0].load(Ordering::SeqCst), 0);
        assert_eq!(drops[2].load(Ordering::SeqCst), 0);
        let survivor_ids: Vec<u32> = inners.iter().map(|r| r.addr.worker_id).collect();
        assert_eq!(survivor_ids, vec![1, 3]);

        // Subsequent op only touches surviving replicas.
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        reconcile_replicas(&mut inners, results, true, "write", |_, _| {}).unwrap();
        assert_eq!(ops[0].load(Ordering::SeqCst), 2);
        assert_eq!(ops[1].load(Ordering::SeqCst), 1);
        assert_eq!(ops[2].load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn reconcile_replicas_degrades_sequentially_and_fails_when_last_fails() {
        let ops = [
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        ];
        let drops = Arc::new(AtomicUsize::new(0));
        let mut inners = vec![
            MockReplica::new(1, ops[0].clone(), drops.clone(), Some(0)),
            MockReplica::new(2, ops[1].clone(), drops.clone(), Some(2)),
            MockReplica::new(3, ops[2].clone(), drops.clone(), Some(1)),
        ];

        // Write 0: worker 1 fails -> 2 survivors (2, 3)
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        reconcile_replicas(&mut inners, results, true, "write", |_, _| {}).unwrap();
        assert_eq!(inners.len(), 2);

        // Write 1: worker 3 fails -> 1 survivor (2)
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        reconcile_replicas(&mut inners, results, true, "write", |_, _| {}).unwrap();
        assert_eq!(inners.len(), 1);
        assert_eq!(inners[0].addr.worker_id, 2);

        // Write 2: last survivor (worker 2) fails -> must return Err and empty inners
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        let err = reconcile_replicas(&mut inners, results, true, "write", |_, _| {}).unwrap_err();
        assert!(err.to_string().contains("failed to write block on"));
        assert!(inners.is_empty());
        assert_eq!(drops.load(Ordering::SeqCst), 3);

        // Calling again with empty inners returns Err instead of panicking.
        assert!(reconcile_replicas(&mut inners, Vec::new(), true, "complete", |_, _| {}).is_err());
    }

    #[tokio::test]
    async fn reconcile_replicas_does_not_degrade_when_disallowed() {
        let ops = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        let drops = Arc::new(AtomicUsize::new(0));
        let mut inners = vec![
            MockReplica::new(1, ops[0].clone(), drops.clone(), None),
            MockReplica::new(2, ops[1].clone(), drops.clone(), Some(0)),
        ];

        let mut failed_ids = Vec::new();
        let results = join_all(inners.iter_mut().map(MockReplica::run_op)).await;
        let err = reconcile_replicas(&mut inners, results, false, "write", |addr, _| {
            failed_ids.push(addr.worker_id);
        })
        .unwrap_err();
        assert!(err.to_string().contains("failed to write block on"));
        assert_eq!(failed_ids, vec![2]);
        // Survivor was still polled to completion (not cancelled mid-flight).
        assert_eq!(ops[0].load(Ordering::SeqCst), 1);
        assert_eq!(inners.len(), 1);
    }

    // Replacement tests (#2966): a replica of a fresh 3-replica block failed
    // to open and `inners` holds the two survivors.

    fn replica(id: u32) -> MockReplica {
        MockReplica::new(
            id,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            None,
        )
    }

    fn located(ids: &[u32]) -> LocatedBlock {
        LocatedBlock::new(
            ExtendedBlock::new(7, 0, StorageType::Disk, FileType::File),
            ids.iter().map(|id| replica(*id).addr.clone()).collect(),
        )
    }

    fn ids(inners: &[MockReplica]) -> Vec<u32> {
        inners.iter().map(|r| r.addr.worker_id).collect()
    }

    /// Runs `replace_failed_replicas` with scripted master answers and
    /// workers that fail to open when listed in `bad_workers`. Returns the
    /// outcome, the failed ids sent with each request, and the ids reported
    /// through `on_failure`.
    async fn run_replacement(
        inners: &mut Vec<MockReplica>,
        failed: Vec<u32>,
        attempts: u32,
        answers: Vec<FsResult<LocatedBlock>>,
        bad_workers: &[u32],
    ) -> (ReplaceOutcome, Vec<Vec<u32>>, Vec<u32>) {
        let answers = std::sync::Mutex::new(answers.into_iter());
        let requests = std::sync::Mutex::new(Vec::new());
        let mut reported = Vec::new();
        let (outcome, _) = replace_failed_replicas(
            inners,
            failed,
            attempts,
            |failed| {
                requests.lock().unwrap().push(failed);
                let answer = answers
                    .lock()
                    .unwrap()
                    .next()
                    .expect("unexpected replacement request");
                async move { answer }
            },
            |_located, addr| {
                let bad = bad_workers.contains(&addr.worker_id);
                async move {
                    if bad {
                        Err(FsError::common("injected replacement open failure"))
                    } else {
                        Ok(replica(addr.worker_id))
                    }
                }
            },
            |addr, _| reported.push(addr.worker_id),
        )
        .await;
        (outcome, requests.into_inner().unwrap(), reported)
    }

    #[tokio::test]
    async fn replacement_restores_the_full_replica_count() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, reported) =
            run_replacement(&mut inners, vec![2], 2, vec![Ok(located(&[1, 3, 4]))], &[]).await;

        assert_eq!(outcome, ReplaceOutcome::Replaced);
        assert_eq!(ids(&inners), vec![1, 3, 4]);
        assert_eq!(requests, vec![vec![2]]);
        assert!(reported.is_empty());
    }

    #[tokio::test]
    async fn replacement_retries_when_the_replacement_fails_to_open() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, reported) = run_replacement(
            &mut inners,
            vec![2],
            2,
            vec![Ok(located(&[1, 3, 4])), Ok(located(&[1, 3, 5]))],
            &[4],
        )
        .await;

        assert_eq!(outcome, ReplaceOutcome::Replaced);
        assert_eq!(ids(&inners), vec![1, 3, 5]);
        // The second request adds the replacement that failed to open and
        // still lists worker 2: its breaker may be closed (#2967), so only
        // the request keeps the master from handing it back.
        assert_eq!(requests, vec![vec![2], vec![2, 4]]);
        assert_eq!(reported, vec![4]);
    }

    #[tokio::test]
    async fn replacement_requests_keep_every_earlier_failure() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, reported) = run_replacement(
            &mut inners,
            vec![2],
            3,
            vec![
                Ok(located(&[1, 3, 4])),
                Ok(located(&[1, 3, 5])),
                Ok(located(&[1, 3, 6])),
            ],
            &[4, 5],
        )
        .await;

        assert_eq!(outcome, ReplaceOutcome::Replaced);
        assert_eq!(ids(&inners), vec![1, 3, 6]);
        // Failed replacements stay listed too, not only the original replica.
        assert_eq!(requests, vec![vec![2], vec![2, 4], vec![2, 4, 5]]);
        assert_eq!(reported, vec![4, 5]);
    }

    #[tokio::test]
    async fn replacement_degrades_when_the_attempts_run_out() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, reported) =
            run_replacement(&mut inners, vec![2], 1, vec![Ok(located(&[1, 3, 4]))], &[4]).await;

        assert_eq!(outcome, ReplaceOutcome::Degraded);
        assert_eq!(ids(&inners), vec![1, 3]);
        assert_eq!(requests.len(), 1);
        assert_eq!(reported, vec![4]);
    }

    #[tokio::test]
    async fn replacement_degrades_when_the_master_has_no_worker() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, _) = run_replacement(
            &mut inners,
            vec![2],
            2,
            vec![Err(FsError::no_available_worker(
                "No available worker found",
            ))],
            &[],
        )
        .await;

        // A typed no-spare-worker answer is a degrade, not an RPC failure.
        assert_eq!(outcome, ReplaceOutcome::Degraded);
        assert_eq!(ids(&inners), vec![1, 3]);
        assert_eq!(requests.len(), 1, "no spare worker must stop the retries");
    }

    #[tokio::test]
    async fn replacement_reports_rpc_error_when_the_request_fails() {
        let mut inners = vec![replica(1), replica(3)];
        // What a master without RequestReplacementWorker answers.
        let (outcome, requests, _) = run_replacement(
            &mut inners,
            vec![2],
            2,
            vec![Err(FsError::common("Unsupported operation"))],
            &[],
        )
        .await;

        assert_eq!(outcome, ReplaceOutcome::RpcError);
        assert_eq!(ids(&inners), vec![1, 3]);
        assert_eq!(requests.len(), 1, "an RPC error must stop the retries");
    }

    #[tokio::test]
    async fn replacement_stops_when_the_master_returns_no_new_worker() {
        let mut inners = vec![replica(1), replica(3)];
        // The master answers with the current replicas only (and the failed
        // one, which must never be reopened).
        let (outcome, requests, _) =
            run_replacement(&mut inners, vec![2], 2, vec![Ok(located(&[1, 2, 3]))], &[]).await;

        assert_eq!(outcome, ReplaceOutcome::Degraded);
        assert_eq!(ids(&inners), vec![1, 3]);
        assert_eq!(requests.len(), 1);
    }

    #[tokio::test]
    async fn replacement_with_zero_attempts_never_asks_the_master() {
        let mut inners = vec![replica(1), replica(3)];
        let (outcome, requests, _) = run_replacement(&mut inners, vec![2], 0, vec![], &[]).await;

        assert_eq!(outcome, ReplaceOutcome::Degraded);
        assert!(requests.is_empty());
        assert_eq!(ids(&inners), vec![1, 3]);
    }

    #[tokio::test]
    async fn replacement_fills_two_failed_slots() {
        let mut inners = vec![replica(1)];
        let (outcome, requests, _) = run_replacement(
            &mut inners,
            vec![2, 3],
            2,
            vec![Ok(located(&[1, 4, 5]))],
            &[],
        )
        .await;

        assert_eq!(outcome, ReplaceOutcome::Replaced);
        assert_eq!(ids(&inners), vec![1, 4, 5]);
        assert_eq!(requests, vec![vec![2, 3]]);
    }
}
