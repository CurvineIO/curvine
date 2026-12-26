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

use super::{DirWriteMetrics, WriteContext};
use crate::worker::block::{BlockStore, BlockWriteLease};
use crate::worker::storage::write_watermark;
use crate::worker::storage::BlockChecksum;
use crate::worker::storage::BlockWriteContext;
use crate::worker::{Worker, WorkerMetrics};
use curvine_core_error::{err_box, ternary, try_option_mut, CommonResult};
use curvine_error::{ErrorKind, FsError, FsResult};
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, FileAllocMode, StorageType};
use curvine_runtime::common::{ByteUnit, TimeSpent};
use log::{info, warn};
use std::mem;

/// Returns true if `e` is a "no storage space" admission rejection from the
/// worker storage layer. `CommonError` is a type-erased `Box<dyn Error>` whose
/// payload is a formatted string (see `curvine_core_error::err_box!`), so we
/// match on the stable substrings emitted by `VfsDataset`/`DirList`/
/// `RobinChoosingPolicy`:
///   - "Not enough space in storage dir ..." (VfsDataset / DirList)
///   - "Not enough {:?} storage capacity for ... bytes" (RobinChoosingPolicy)
fn is_no_storage_space(e: &curvine_core_error::CommonError) -> bool {
    let msg = e.to_string();
    msg.contains("Not enough space")
        || (msg.contains("Not enough") && msg.contains("storage capacity"))
}

fn map_storage_open_error(e: curvine_core_error::CommonError) -> FsError {
    if is_no_storage_space(&e) {
        FsError::disk_out_of_space(e.to_string())
    } else {
        e.into()
    }
}

/// How a block left the Writing state, as seen by the raw meta.
#[derive(Clone, Copy, Debug)]
enum Terminal {
    Removed,
    Quarantined,
    /// A committed generation survives (rollback or another writer's
    /// replica); this writer's data still did not land.
    Finalized,
}

impl Terminal {
    fn as_str(self) -> &'static str {
        match self {
            Terminal::Removed => "removed",
            Terminal::Quarantined => "quarantined",
            Terminal::Finalized => "finalized",
        }
    }
}

/// An abort that failed non-terminally and must be retried as-is on the
/// next Complete/Cancel, instead of falling through to commit_block().
/// A replay that lands answers Ok to Cancel and the original error to
/// Complete; the handler then refuses any later Complete.
pub(crate) struct PendingAbort {
    pub(crate) block: ExtendedBlock,
    /// Retry with abort_block_uncertain() instead of abort_block().
    pub(crate) uncertain: bool,
    /// Short tag for logs: why the abort was needed.
    pub(crate) reason: &'static str,
    /// The original failure, re-returned on every retry. Only `IO` keeps its kind;
    /// every other kind is answered as `Common` with the same message.
    /// TODO: store the error wire-encoded (`ErrorExt::encode`/`decode`) to preserve every kind.
    pub(crate) kind: ErrorKind,
    pub(crate) error: String,
}

impl PendingAbort {
    fn new(block: &ExtendedBlock, uncertain: bool, reason: &'static str, error: &FsError) -> Self {
        debug_assert!(
            matches!(error.kind(), ErrorKind::IO | ErrorKind::Common),
            "to_error() only round-trips IO and Common"
        );
        Self {
            block: block.clone(),
            uncertain,
            reason,
            kind: error.kind(),
            error: Self::source_message(error),
        }
    }

    /// The source message only, matching what ErrorEncoder puts on the wire;
    /// Display would append ": " plus context.
    fn source_message(error: &FsError) -> String {
        match error {
            FsError::IO(e) => e.source.to_string(),
            FsError::Common(e) => e.source.to_string(),
            other => other.to_string(),
        }
    }

    // Only IO vs Common is distinguished; the call sites produce no other kinds.
    fn to_error(&self) -> FsError {
        match self.kind {
            ErrorKind::IO => FsError::io(std::io::Error::other(self.error.clone())),
            _ => FsError::common(&self.error),
        }
    }
}

pub(crate) struct WriteOpenResult {
    pub id: i64,
    pub path: Option<String>,
    pub off: i64,
    pub block_size: i64,
    pub storage_type: StorageType,
}

/// A flush can carry data, but its offset is not a seek.
pub(crate) enum WriteChunkCmd {
    Append,
    Seek(i64),
    Flush,
}

pub(crate) struct BlockWriteSession {
    pub(crate) store: BlockStore,
    pub(crate) context: Option<WriteContext>,
    pub(crate) file: Option<BlockWriteContext>,
    pub(crate) lease: Option<BlockWriteLease>,
    /// Handler is closed: by this writer's commit, or (with `aborted`) by
    /// Cancel or an error exit on a terminal block.
    pub(crate) is_commit: bool,
    pub(crate) io_slow_us: u64,
    pub(crate) metrics: &'static WorkerMetrics,
    pub(crate) client_addr: String,
    pub(crate) pending_abort: Option<PendingAbort>,
    /// Closed without this writer's commit (Cancel succeeded, an abort landed,
    /// or finalize was refused on a terminal block): refuse a later Complete.
    /// Per handler object: `WorkerHandler::handle` keeps the handler after an error reply so the retry lands here.
    pub(crate) aborted: bool,
}

impl BlockWriteSession {
    pub fn new(store: BlockStore, client_addr: String) -> CommonResult<Self> {
        let conf = Worker::get_conf()?;
        let metrics = Worker::get_metrics()?;
        Ok(Self {
            store,
            context: None,
            file: None,
            lease: None,
            is_commit: false,
            io_slow_us: conf.worker.io_slow_us(),
            metrics,
            client_addr,
            pending_abort: None,
            aborted: false,
        })
    }

    pub(crate) fn record_write_error(
        metrics: &WorkerMetrics,
        dir_id: u32,
        e: &impl std::fmt::Display,
    ) {
        let dir_id = dir_id.to_string();
        warn!("Write to storage dir {} failed: {}", dir_id, e);
        metrics
            .write_error_count
            .with_label_values(&[dir_id.as_str()])
            .inc();
    }

    pub fn resize(file: &mut BlockWriteContext, ctx: &WriteContext) -> FsResult<()> {
        let opts = if let Some(opts) = &ctx.block.alloc_opts {
            opts
        } else {
            return Ok(());
        };
        opts.validate()?;
        if opts.len > ctx.block_size {
            return err_box!(
                "Invalid resize operation: allocation size {} > block size {}",
                opts.len,
                ctx.block_size
            );
        }
        if !file.supports_resize() {
            return Ok(());
        }

        let mut mode = opts.mode;
        mode.remove(FileAllocMode::KEEP_SIZE);
        file.resize(opts.truncate, opts.off, opts.len, mode.bits())?;

        if opts.len != file.device_len() {
            return err_box!(
                "invalid resize file {} operation: resize {} != actual {}, opts={:?}",
                file.path(),
                opts.len,
                file.device_len(),
                opts
            );
        }

        Ok(())
    }

    pub fn open(&mut self, mut context: WriteContext) -> FsResult<WriteOpenResult> {
        if context.off < 0 || context.off > context.block_size {
            return err_box!(
                "Invalid write offset: {}, block size: {}",
                context.off,
                context.block_size
            );
        }
        if self.lease.is_some() {
            return err_box!("previous write lease is still active");
        }
        let lease = self.store.ordinary_write_lease(context.block.id)?;
        self.is_commit = false;
        self.pending_abort = None;
        self.aborted = false;

        let open_block = ExtendedBlock {
            len: context.block_size,
            ..context.block.clone()
        };

        let meta = match self.store.open_block(&open_block) {
            Ok(m) => m,
            Err(e) => {
                // `CommonError` is a type-erased string error (see
                // curvine_core_error::err_box!), so match on the stable
                // rejection messages emitted by the storage layer.
                if is_no_storage_space(&e) {
                    self.metrics.disk_full_rejected_writes.inc();
                }
                return Err(map_storage_open_error(e));
            }
        };
        context.dir_id = meta.dir_id();
        context.dir_metrics = Some(DirWriteMetrics::new(self.metrics, context.dir_id));
        let mut file = match self.store.open_writer(&meta, context.off) {
            Ok(file) => file,
            Err(e) => {
                if let Err(abort_err) = self.store.abort_block(&context.block) {
                    log::warn!(
                        "failed to abort block {} after open_writer error: {}",
                        context.block.id,
                        abort_err
                    );
                }
                return Err(e.into());
            }
        };
        if let Err(e) = Self::resize(&mut file, &context) {
            drop(file);
            if let Err(abort_err) = self.store.abort_block(&context.block) {
                log::warn!(
                    "failed to abort block {} after resize error: {}",
                    context.block.id,
                    abort_err
                );
            }
            return Err(e);
        }

        // Same source of truth as the read path: layout decides short-circuit
        // eligibility and the local path (None for layouts without one, e.g. bdev).
        let sc_path = if context.short_circuit {
            match self.store.short_circuit(&meta) {
                Ok(path) => path,
                Err(e) => {
                    drop(file);
                    if let Err(abort_err) = self.store.abort_block(&context.block) {
                        log::warn!(
                            "failed to abort block {} after short_circuit error: {}",
                            context.block.id,
                            abort_err
                        );
                    }
                    return Err(e.into());
                }
            }
        } else {
            None
        };
        let is_short_circuit = sc_path.is_some();
        let (label, path, file) = if let Some(path) = sc_path {
            ("local", path, None)
        } else {
            ("remote", file.path().to_string(), Some(file))
        };

        let log_msg = format!(
            "Write {}-block start req_id: {}, path: {:?}, chunk_size: {}, off: {}, block_size: {}, client: {}",
            label,
            context.req_id,
            path,
            context.chunk_size,
            context.off,
            ByteUnit::byte_to_string(context.block_size as u64),
            self.client_addr
        );

        let response = WriteOpenResult {
            id: meta.id,
            path: ternary!(is_short_circuit, Some(path), None),
            off: context.off,
            block_size: context.block_size,
            storage_type: meta.storage_type(),
        };

        let _ = mem::replace(&mut self.file, file);
        let dir_id = context.dir_id.to_string();
        let _ = self.context.replace(context);
        self.lease = lease;

        self.metrics
            .write_blocks
            .with_label_values(&[dir_id.as_str(), label])
            .inc();

        info!("{}", log_msg);
        Ok(response)
    }

    pub(crate) fn check_context(context: &WriteContext, req_id: i64) -> FsResult<()> {
        if context.req_id != req_id {
            return err_box!(
                "Request id mismatch, expected {}, actual {}",
                context.req_id,
                req_id
            );
        }
        Ok(())
    }

    /// The Complete header must name the block this session opened; otherwise
    /// finalize would commit, and checksum, a block it never wrote. Same rule
    /// as `BatchWriteHandler`.
    fn check_complete_block(opened: &ExtendedBlock, committed: &ExtendedBlock) -> FsResult<()> {
        if committed.id != opened.id {
            return err_box!(
                "Block id mismatch, expected {}, actual {}",
                opened.id,
                committed.id
            );
        }
        if committed.storage_type != opened.storage_type || committed.file_type != opened.file_type
        {
            return err_box!(
                "commit block mismatch: opened={:?}, committed={:?}",
                opened,
                committed
            );
        }
        Ok(())
    }

    fn seek(file: &mut BlockWriteContext, context: &WriteContext, offset: i64) -> FsResult<()> {
        if offset < 0 || offset >= context.block_size {
            return err_box!(
                "Invalid seek offset: {}, block length: {}",
                offset,
                context.block_size
            );
        }
        file.seek_to(offset)?;
        Ok(())
    }

    /// Quarantine as soon as a write is known uncertain, so the state lives in
    /// the dataset even if the client never sends Complete/Cancel. Shared
    /// with the batch handler, which calls it per sibling.
    pub(crate) fn quarantine_if_uncertain(
        store: &BlockStore,
        block: &ExtendedBlock,
        file: &BlockWriteContext,
    ) {
        if !file.has_uncertain_writes() {
            return;
        }
        if let Err(e) = store.abort_block_uncertain(block) {
            warn!(
                "failed to quarantine block {} after uncertain write: {}",
                block.id, e
            );
            // The flag dies with the handler; the store retries.
            store.note_uncertain_unquarantined(block.id);
        }
    }

    pub fn block_id_for_req(&self, req_id: i64) -> Option<i64> {
        let context = self.context.as_ref()?;
        (context.req_id == req_id).then_some(context.block.id)
    }

    pub fn block_id_and_pos(&self, req_id: i64) -> FsResult<(i64, i64)> {
        let Some(context) = self.context.as_ref() else {
            return err_box!("The request is not initialized");
        };
        Self::check_context(context, req_id)?;
        if self.is_commit {
            return if self.aborted {
                err_box!("The block write was aborted and data cannot be written anymore.")
            } else {
                err_box!("The block has been committed and data cannot be written anymore.")
            };
        }
        let pos = self
            .file
            .as_ref()
            .map(|f| f.block_pos())
            .unwrap_or(context.off);
        Ok((context.block.id, pos))
    }

    pub fn write_rdma_chunk(
        &mut self,
        req_id: i64,
        offset: i64,
        flush: bool,
        payload: &DataSlice,
    ) -> FsResult<i64> {
        let res = (|| {
            let need_pre_seek = {
                let file = try_option_mut!(self.file);
                let context = try_option_mut!(self.context);
                Self::check_context(context, req_id)?;
                flush && file.block_pos() != offset
            };
            if need_pre_seek {
                if let (Some(file), Some(context)) = (self.file.as_mut(), self.context.as_ref()) {
                    Self::seek(file, context, offset)?;
                }
            }
            self.write_chunk(
                req_id,
                || {
                    Ok(if flush {
                        WriteChunkCmd::Flush
                    } else {
                        WriteChunkCmd::Seek(offset)
                    })
                },
                payload,
            )?;
            Ok(self.file.as_ref().map(|f| f.block_pos()).unwrap_or(0))
        })();
        if let Err(ref err) = res {
            self.abort_rdma_write(req_id, "rdma write chunk failed", err);
        }
        res
    }

    pub fn abort_rdma_write(&mut self, req_id: i64, reason: &'static str, err: &FsError) {
        if self.is_commit || self.pending_abort.is_some() {
            return;
        }
        let Some(context) = self.context.as_ref() else {
            return;
        };
        if context.req_id != req_id {
            return;
        }
        let block = context.block.clone();
        // Only treat storage extent as uncertain if storage I/O itself recorded uncertainty;
        // pre-storage RDMA pull or CRC failures must abort normally without SPDK quarantine.
        let uncertain = self.file.take().is_some_and(|f| f.has_uncertain_writes());
        let safe_err = match err.kind() {
            ErrorKind::IO => FsError::io(std::io::Error::other(err.to_string())),
            _ => FsError::common(err.to_string()),
        };
        let pending = PendingAbort::new(&block, uncertain, reason, &safe_err);
        let _ = self.abort_or_defer(pending);
    }

    /// Check live state and request identity before decoding the optional command.
    pub fn write_chunk(
        &mut self,
        req_id: i64,
        command: impl FnOnce() -> FsResult<WriteChunkCmd>,
        payload: &DataSlice,
    ) -> FsResult<()> {
        let file = try_option_mut!(self.file);
        let context = try_option_mut!(self.context);
        Self::check_context(context, req_id)?;

        let command = command()?;
        if let WriteChunkCmd::Seek(offset) = command {
            Self::seek(file, context, offset)?;
        }

        let data_len = payload.len() as i64;
        if data_len > 0 {
            let spend = TimeSpent::new();
            if let Err(e) = file.write_region(payload) {
                Self::record_write_error(self.metrics, context.dir_id, &e);
                Self::quarantine_if_uncertain(&self.store, &context.block, file);
                return Err(e.into());
            }

            let used = spend.used_us();
            let dir_metrics = context.dir_metrics.as_ref();
            if used >= self.io_slow_us {
                warn!(
                    "Slow write data from disk cost: {}us (threshold={}us), dir: {}, path: {} ",
                    used,
                    self.io_slow_us,
                    context.dir_id,
                    file.path()
                );
                if let Some(dir_metrics) = dir_metrics {
                    dir_metrics.slow_write_count.inc();
                }
            }
            if let Some(dir_metrics) = dir_metrics {
                dir_metrics.write_bytes.inc_by(data_len);
                dir_metrics.write_time_us.inc_by(used as i64);
                dir_metrics.write_count.inc();
            }
        }

        if matches!(command, WriteChunkCmd::Flush) {
            if let Err(e) = file.flush() {
                Self::record_write_error(self.metrics, context.dir_id, &e);
                Self::quarantine_if_uncertain(&self.store, &context.block, file);
                return Err(e.into());
            }
            // The watermark is only meaningful once the bytes it covers reached
            // stable storage, so sync the block before recording its length.
            if let Err(e) = file.sync_data() {
                Self::record_write_error(self.metrics, context.dir_id, &e);
                return Err(e.into());
            }
            // Record the durable extent so recovery cannot advertise bytes that
            // were never fsynced. The cursor is not a safe record: a client can
            // seek backwards, which would move the watermark behind bytes that
            // were already flushed. A stale watermark must not survive either,
            // because recovery would truncate acknowledged bytes, so a failed
            // persist fails the flush.
            // Layout block paths are absolute; a relative one means a test
            // device, which has no staging file to protect.
            let path = std::path::Path::new(file.path());
            if path.is_absolute() {
                let durable_len = match file.durable_len() {
                    Ok(len) => len,
                    Err(e) => {
                        Self::record_write_error(self.metrics, context.dir_id, &e);
                        return Err(e.into());
                    }
                };
                if let Err(e) = write_watermark::write(path, durable_len as u64) {
                    Self::record_write_error(self.metrics, context.dir_id, &e);
                    return Err(e.into());
                }
            }
        }

        Ok(())
    }

    fn commit_block(
        &self,
        block: &ExtendedBlock,
        commit: bool,
        checksum_hint: Option<BlockChecksum>,
    ) -> FsResult<()> {
        if commit {
            self.store
                .finalize_block_with_checksum(block, checksum_hint)?;
        } else {
            self.store.abort_block(block)?;
        }
        Ok(())
    }

    /// Raw-meta verdict after an abort/finalize attempt. `Some` is terminal
    /// (safe to latch is_commit); `None` means still Writing or unreadable,
    /// so stay retryable.
    fn terminal_state(&self, block_id: i64) -> Option<Terminal> {
        match self.store.get_raw_block_opt(block_id) {
            Ok(Some(meta)) if meta.is_quarantined() => Some(Terminal::Quarantined),
            Ok(Some(meta)) if meta.is_final() => Some(Terminal::Finalized),
            Ok(Some(_)) => None,
            Ok(None) => Some(Terminal::Removed),
            Err(_) => None,
        }
    }

    /// Preserve uncertainty before closing the raw device. The replication
    /// target keeps this evidence even when a later revoke has to retry.
    pub(crate) fn close_file_for_revoke(&mut self) -> bool {
        let uncertain = self
            .pending_abort
            .as_ref()
            .is_some_and(|pending| pending.uncertain)
            || self
                .file
                .as_ref()
                .is_some_and(|file| file.has_uncertain_writes());
        self.file.take();
        uncertain
    }

    /// Close the handler with this writer's data aborted.
    fn close_aborted(&mut self) {
        self.is_commit = true;
        self.aborted = true;
        self.lease.take();
    }

    /// Abort (quarantine if `pending.uncertain`), then latch if terminal or
    /// park `pending` unchanged for the next retry. Returns the client error,
    /// never re-derived, so the message is stable across retries.
    fn abort_or_defer(&mut self, pending: PendingAbort) -> FsError {
        let abort_result = if pending.uncertain {
            self.store.abort_block_uncertain(&pending.block)
        } else {
            self.store.abort_block(&pending.block)
        };
        if let Err(abort_err) = abort_result {
            log::warn!(
                "failed to abort block {} after {}, client {}: {}",
                pending.block.id,
                pending.reason,
                self.client_addr,
                abort_err
            );
            if pending.uncertain {
                self.store.note_uncertain_unquarantined(pending.block.id);
            }
        }
        let error = pending.to_error();
        match self.terminal_state(pending.block.id) {
            Some(state) => {
                info!(
                    "abort of block {} after {} landed: {}, client {}",
                    pending.block.id,
                    pending.reason,
                    state.as_str(),
                    self.client_addr
                );
                self.close_aborted();
            }
            None => self.pending_abort = Some(pending),
        }
        error
    }

    /// Terminal and deferred-abort replays must not read a fresh commit header.
    /// Only a live write needs the requested block and its final length.
    pub fn complete(
        &mut self,
        commit: bool,
        has_data: bool,
        request: impl FnOnce() -> FsResult<WriteContext>,
    ) -> FsResult<()> {
        if self.is_commit {
            return if has_data {
                if self.aborted {
                    err_box!("The block write was aborted and data cannot be written anymore.")
                } else {
                    err_box!("The block has been committed and data cannot be written anymore.")
                }
            } else if self.aborted && commit {
                // Closed without a commit: never let a Complete read as "committed".
                // Per handler only; after a successful close the next Complete gets a fresh handler.
                err_box!("The block write was aborted and cannot be committed.")
            } else {
                Ok(())
            };
        }

        // A prior abort failed non-terminally: self.file is already gone, so
        // retry only that abort. Never fall through to commit_block().
        if let Some(pending) = self.pending_abort.take() {
            let error = self.abort_or_defer(pending);
            // Terminal replay answers by intent: a Cancel got what it asked
            // for; a Complete did not.
            return if self.is_commit && !commit && !has_data {
                Ok(())
            } else {
                Err(error)
            };
        }

        let context = request()?;
        if let Some(opened) = self.context.as_ref() {
            Self::check_context(opened, context.req_id)?;
            // Commit/abort act on the header's block, so it must be the opened
            // one, including its storage and file type; this only guards
            // crafted frames on the unauthenticated data port.
            Self::check_complete_block(&opened.block, &context.block)?;
        }
        // Borrow, not take(): a retryable failure keeps the handler, and the retry must re-run the checks above.
        let write_dir_id = self.context.as_ref().map(|c| c.dir_id);

        let file = self.file.take();
        // Only a session that wrote the block sequentially from offset 0 has a
        // checksum covering the published bytes; `take_checksum` returns None
        // for every other session and finalize falls back to a streaming read.
        let mut checksum_hint = None;
        if let Some(mut file) = file {
            let flush_result = file.flush();
            // Sticky flag from a mid-stream timeout; read it even if flush is Ok.
            let uncertain = file.has_uncertain_writes();
            checksum_hint = file.take_checksum();
            drop(file);
            if let Err(flush_err) = flush_result {
                if let Some(dir_id) = write_dir_id {
                    Self::record_write_error(self.metrics, dir_id, &flush_err);
                }
                let error: FsError = flush_err.into();
                let pending = PendingAbort::new(&context.block, uncertain, "flush error", &error);
                return Err(self.abort_or_defer(pending));
            }
            if uncertain {
                // Data may still be in flight: never free or publish this extent.
                let error = FsError::io(std::io::Error::other(format!(
                    "block {} write outcome uncertain, extent quarantined",
                    context.block.id
                )));
                let pending = PendingAbort::new(&context.block, true, "uncertain write", &error);
                return Err(self.abort_or_defer(pending));
            }
        }

        if context.block.len > context.block_size {
            let error = FsError::common(format!(
                "Invalid block length: {}, block size: {}",
                context.block.len, context.block_size
            ));
            let pending = PendingAbort::new(&context.block, false, "length check failed", &error);
            return Err(self.abort_or_defer(pending));
        }

        if let Err(commit_err) = self.commit_block(&context.block, commit, checksum_hint) {
            log::warn!(
                "failed to commit block {} (commit={}): {}",
                context.block.id,
                commit,
                commit_err
            );
            // Only latch if truly terminal; stay retryable otherwise. Use the
            // raw pending meta, not the readable view: during a rewrite it can
            // mask a transient rollback.
            if self.terminal_state(context.block.id).is_some() {
                self.close_aborted();
                // Same rule as the replay: a Cancel that ended terminal got
                // what it asked for.
                if !commit && !has_data {
                    return Ok(());
                }
            }
            return Err(commit_err);
        }
        if commit {
            self.is_commit = true;
            self.lease.take();
        } else {
            self.close_aborted();
        }

        info!(
            "write block end for req_id {}, is commit: {}, off: {}, len: {}, client: {}",
            context.req_id, commit, context.off, context.block.len, self.client_addr
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::map_storage_open_error;
    use curvine_error::FsError;

    #[test]
    fn storage_capacity_rejection_maps_to_disk_out_of_space() {
        let error = curvine_core_error::err_msg!(
            "Not enough space in storage dir 1 for block 2 rewrite: need 20, available 10"
        );

        assert!(matches!(
            map_storage_open_error(error.into()),
            FsError::DiskOutOfSpace(_)
        ));
    }

    #[test]
    fn unrelated_storage_error_remains_common() {
        let error = curvine_core_error::err_msg!("failed to open staging file");

        assert!(matches!(
            map_storage_open_error(error.into()),
            FsError::Common(_)
        ));
    }
}
