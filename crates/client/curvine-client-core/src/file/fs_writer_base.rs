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

use crate::block::{BlockWriter, ReplicaReplacer};
use crate::file::fs_context::ORPHAN_RELEASE_CAPACITY;
use crate::file::{FsClient, FsContext};
use curvine_core_error::{err_box, try_option, try_option_mut};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_io::DataSlice;
use curvine_model::{
    CommitBlock, ExtendedBlock, FileAllocOpts, FileBlocks, FileStatus, LocatedBlock, SetAttrOpts,
    WriteFileBlocks,
};
use curvine_runtime::common::FastHashSet;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use fxhash::FxHasher;
use linked_hash_map::LinkedHashMap;
use log::warn;
use std::hash::BuildHasherDefault;
use std::mem;
use std::sync::Arc;

/// A cached block writer that a flush batch has to finalize.
///
/// The trait only exists so the batch commit ordering can be unit tested
/// without workers; the production implementation delegates to [`BlockWriter`].
trait PendingBlockWriter {
    fn complete_block(&mut self) -> impl std::future::Future<Output = FsResult<CommitBlock>>;
}

impl PendingBlockWriter for BlockWriter {
    async fn complete_block(&mut self) -> FsResult<CommitBlock> {
        self.complete().await
    }
}

/// Records a commit that the worker already accepted: the local block length is
/// updated and the block is marked durable, so cleanup never aborts it.
fn record_durable_commit(
    file_blocks: &mut WriteFileBlocks,
    durable_blocks: &mut FastHashSet<i64>,
    commit: CommitBlock,
) -> FsResult<()> {
    let block_id = commit.block_id;
    file_blocks.add_commit(commit)?;
    durable_blocks.insert(block_id);
    Ok(())
}

/// Completes cached writers in FIFO order, recording every returned commit as
/// soon as the writer reports it.
///
/// Cancellation safe: a writer leaves the cache only after its `complete()`
/// returned a commit. Dropping this future mid-await keeps the in-flight writer
/// and the writers not attempted yet available for a later retry or for
/// `cancel`; draining the cache first would lose them, leaving the surviving
/// writer with nothing to finalize or abort.
///
/// A writer that returned its commit has already finalized its block on the
/// workers, so the commit becomes durable before the next writer is attempted.
/// Collecting the commits first and recording them after the whole loop would
/// drop the successful ones when a later writer fails, and the following
/// cleanup would then abort blocks the workers already finalized.
async fn complete_writers_in_place<W, R>(
    writers: &mut LinkedHashMap<i64, W, BuildHasherDefault<FxHasher>>,
    mut record: R,
) -> FsResult<()>
where
    W: PendingBlockWriter,
    R: FnMut(CommitBlock) -> FsResult<()>,
{
    while let Some(block_id) = writers.front().map(|(block_id, _)| *block_id) {
        let commit = match writers.get_mut(&block_id) {
            Some(writer) => writer.complete_block().await?,
            None => break,
        };

        // The block is finalized on its workers now, so the commit must not stay
        // attached to a writer that cleanup could still abort.
        writers.remove(&block_id);
        record(commit)?;
    }

    Ok(())
}

/// Requests replacement replicas for a fresh block from the master (#2966).
struct MasterReplacer<'a> {
    client: &'a FsClient,
    path: &'a Path,
    inode_id: i64,
}

impl ReplicaReplacer for MasterReplacer<'_> {
    async fn replace(&self, block: &ExtendedBlock, failed: &[u32]) -> FsResult<LocatedBlock> {
        self.client
            .request_replacement_worker(self.path, Some(self.inode_id), block.id, failed.to_vec())
            .await
    }
}

pub struct FsWriterBase {
    fs_context: Arc<FsContext>,
    fs_client: FsClient,
    path: Path,
    pos: i64,
    len: i64,
    file_blocks: WriteFileBlocks,
    cur_writer: Option<BlockWriter>,

    cache_limit: usize,
    cache_writers: LinkedHashMap<i64, BlockWriter, BuildHasherDefault<FxHasher>>,
    /// Blocks whose contents must not be aborted during abnormal cleanup.
    ///
    /// This includes blocks already visible in the file when the writer was
    /// opened, blocks published by a successful flush, and blocks finalized on
    /// workers but still waiting for their commit metadata to reach the master.
    durable_blocks: FastHashSet<i64>,
    /// Block 0 allocated by the master together with CreateFile/OpenFile.
    /// Consumed by the first `get_writer` at offset 0 instead of AddBlock;
    /// if it is never written, the next CompleteFile releases it.
    first_block: Option<LocatedBlock>,
    /// Release still owed to the master for a pre-allocated block this writer
    /// never wrote. It stays pending until a master request that carried it
    /// was answered: a rejected or lost request must be able to resend it, or a
    /// later resize would extend the untouched block into a hole.
    pending_release: Option<i64>,
}

fn needs_append_block(file_blocks: &WriteFileBlocks, file_len: i64, pos: i64) -> bool {
    pos > file_len || (pos == file_len && file_blocks.get_block(pos).is_none())
}

/// Whether `resize` must publish through a flush before the master may move
/// block boundaries.
///
/// Block writers and commit metadata always are data. An untouched
/// pre-allocated `first_block` is not: the flush exists only to release it, so
/// it is skipped exactly when the resize request itself carries the release to
/// a leader that confirmed it drops the block.
fn should_flush_before_resize(
    publish_data: bool,
    pending_release: bool,
    release_on_resize: bool,
) -> bool {
    publish_data || (pending_release && !release_on_resize)
}

impl FsWriterBase {
    pub fn new(fs_context: Arc<FsContext>, path: Path, status: FileBlocks, pos: i64) -> Self {
        let fs_client = FsClient::new(fs_context.clone());
        let cache_limit = fs_context.conf.client.max_cache_block_handles;
        let len = status.len;
        let durable_blocks = FastHashSet::with_vec(
            status
                .block_locs
                .iter()
                .filter(|block| block.block.len > 0 && !block.locs.is_empty())
                .map(|block| block.block.id)
                .collect(),
        );
        let file_blocks = WriteFileBlocks::new(status);

        let cache_writers = LinkedHashMap::with_capacity_and_hasher(
            cache_limit,
            BuildHasherDefault::<FxHasher>::default(),
        );
        Self {
            fs_context,
            fs_client,
            pos,
            len,
            file_blocks,
            path,
            cur_writer: None,
            cache_limit,
            cache_writers,
            durable_blocks,
            first_block: None,
            pending_release: None,
        }
    }

    /// Attaches a block pre-allocated by the master for an empty file.
    pub fn with_first_block(mut self, first_block: Option<LocatedBlock>) -> Self {
        // Only usable as block 0 of a file this writer sees as empty.
        if self.file_blocks.block_locs.is_empty() && self.len == 0 {
            self.first_block = first_block;
        }
        self
    }

    pub fn pos(&self) -> i64 {
        self.pos
    }

    pub fn status(&self) -> &FileStatus {
        &self.file_blocks.status
    }

    pub fn path_str(&self) -> &str {
        self.path.path()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn fs_context(&self) -> &FsContext {
        &self.fs_context
    }

    pub fn file_blocks(&self) -> FileBlocks {
        FileBlocks::new(
            self.file_blocks.status.clone(),
            self.file_blocks.block_locs.clone(),
        )
    }

    pub async fn write(&mut self, chunk: DataSlice) -> FsResult<()> {
        if chunk.is_empty() {
            return Ok(());
        }

        self.acquire_write_budget(chunk.len()).await;
        self.write_charged(chunk).await
    }

    /// Charge `bytes` against the client-wide write budget. Bytes are charged
    /// once per logical chunk, before the chunk is fanned out to the replicas.
    pub(crate) async fn acquire_write_budget(&self, bytes: usize) {
        self.fs_context.write_limiter().acquire(bytes).await;
    }

    /// Write a chunk whose budget was already charged with
    /// [`Self::acquire_write_budget`].
    pub(crate) async fn write_charged(&mut self, mut chunk: DataSlice) -> FsResult<()> {
        // Sparse seek-past-EOF: only call master resize when the write target is
        // outside existing block slots. Hole writes inside an already-allocated
        // block are handled by seek+write on the worker (Linux sparse semantics)
        // and must not force a full-block rewrite via resize/should_resize.
        if self.pos > self.len && self.file_blocks.get_block(self.pos).is_none() {
            self.resize(FileAllocOpts::with_truncate(self.pos)).await?;
        }

        let mut remaining = chunk.len();
        while remaining > 0 {
            let cur_writer = self.get_writer().await?;
            let write_len = remaining.min(cur_writer.remaining() as usize);
            cur_writer.write(chunk.split_to(write_len)).await?;

            remaining -= write_len;
            self.pos += write_len as i64;
            if self.pos > self.len {
                self.len = self.pos;
            }
        }

        Ok(())
    }

    pub(crate) async fn write_group(&mut self, chunks: Vec<DataSlice>, bytes: i64) -> FsResult<()> {
        if self.pos <= self.len {
            let writer = self.get_writer().await?;
            if bytes <= writer.remaining() {
                writer.write_group(chunks, bytes).await?;
                self.pos += bytes;
                self.len = self.len.max(self.pos);
                return Ok(());
            }
        }
        for chunk in chunks {
            self.write_charged(chunk).await?;
        }
        Ok(())
    }

    /// Block write.
    /// Explain why there is a separate blocking_write instead of rt.block_on(self.write)
    /// We hope to reduce thread switching for writing local files, and the logic of network writing and rt.block_on(self.write) is consistent.
    /// Local write will directly write to the file, without any thread switching.
    pub fn blocking_write(&mut self, rt: &Runtime, mut chunk: DataSlice) -> FsResult<()> {
        if chunk.is_empty() {
            return Ok(());
        }

        rt.block_on(self.acquire_write_budget(chunk.len()));

        if self.pos > self.len && self.file_blocks.get_block(self.pos).is_none() {
            rt.block_on(self.resize(FileAllocOpts::with_truncate(self.pos)))?;
        }

        let mut remaining = chunk.len();
        while remaining > 0 {
            let cur_writer = rt.block_on(self.get_writer())?;
            let write_len = remaining.min(cur_writer.remaining() as usize);

            // Write data request.
            cur_writer.blocking_write(rt, chunk.split_to(write_len))?;

            remaining -= write_len;
            self.pos += write_len as i64;
            if self.pos > self.len {
                self.len = self.pos;
            }
        }

        Ok(())
    }

    pub async fn flush(&mut self) -> FsResult<()> {
        self.complete0(true, None).await?;
        Ok(())
    }

    /// Hands the unused pre-allocated block to the next request that releases
    /// it: a CompleteFile, or a resize whose leader confirmed
    /// `curvine_model::CAP_RESIZE_RELEASE_BLOCK`.
    ///
    /// The block itself is taken here so it can never be written after a request
    /// that may already have released it, but the id stays pending until a
    /// master request that carried it is answered: a request the master rejected
    /// (ENOSPC, lost response, leader change) must be able to resend it, or the
    /// next resize would extend the untouched block into a hole.
    fn release_block_for_request(&mut self) -> Option<i64> {
        self.adopt_release()
    }

    /// Take the release this writer has to carry, adopting the one a cancelled
    /// writer of the same file left behind, and keep a session copy of it.
    ///
    /// A data timeout calls `CallCtx::abandon`, which aborts this buffer task
    /// and drops the writer without running any error branch, so a copy held
    /// only here would be lost with it and the untouched block would be
    /// extended into a hole by a later sparse resize. The record is written
    /// before the request that carries the id leaves and cleared once it was
    /// answered.
    fn adopt_release(&mut self) -> Option<i64> {
        if self.pending_release.is_none() {
            let inode = self.file_blocks.status.id;
            let tail = self.file_blocks.last_block().map(|block| block.id);
            let block_id = self
                .first_block
                .as_ref()
                .map(|v| v.block.id)
                .or_else(|| self.fs_context.orphan_release_preferring(inode, tail))?;

            if !self.fs_context.record_orphan_release(inode, block_id) {
                // Carrying the release is still the safe move: failing here
                // would drop this writer, and with it the only id for the
                // block. Only a request cancelled in this state can lose it.
                warn!(
                    "this client already tracks the releases of {} files, so releasing block \
                     {block_id} of {} could not be resumed after a cancelled write",
                    ORPHAN_RELEASE_CAPACITY,
                    self.path.path()
                );
            }

            // Recorded first, so dropping the source cannot lose the id.
            self.first_block = None;
            self.pending_release = Some(block_id);
        }

        self.pending_release
    }

    /// Whether a resize has to deal with an untouched pre-allocated block.
    ///
    /// This is not a predicate: asking adopts the release (taking `first_block`
    /// and keeping a session copy of the id), because the id has to be recorded
    /// before the request that carries it can be cancelled.
    fn adopt_pending_release(&mut self) -> bool {
        self.adopt_release().is_some()
    }

    /// The master answered the request that carried the pending release.
    fn confirm_release(&mut self) {
        if let Some(block_id) = self.pending_release {
            self.fs_context
                .clear_orphan_release(self.file_blocks.status.id, block_id);
        }
        self.pending_release = None;
    }

    /// Release the pending block through a flush, for the failure path.
    ///
    /// The writer is dropped on error and takes the release id with it, so the
    /// untouched tail would be left for the next sparse resize to extend into a
    /// hole. CompleteFile carries the release id in every master version, so
    /// this is the fallback that needs no capability.
    async fn settle_pending_release(&mut self) -> FsResult<()> {
        if !self.adopt_pending_release() {
            return Ok(());
        }

        self.flush().await
    }

    // Write is completed, perform the following operations
    // 1. Submit the last block.
    pub async fn complete(&mut self) -> FsResult<()> {
        self.complete0(false, None).await?;
        Ok(())
    }

    pub async fn complete_with_attr(&mut self, opts: Option<SetAttrOpts>) -> FsResult<()> {
        self.complete0(false, opts).await?;
        Ok(())
    }

    fn add_durable_commit(&mut self, commit: CommitBlock) -> FsResult<()> {
        record_durable_commit(&mut self.file_blocks, &mut self.durable_blocks, commit)
    }

    fn restore_commit_blocks(&mut self, commits: &[CommitBlock]) {
        for commit in commits {
            if let Err(e) = self.add_durable_commit(commit.clone()) {
                warn!(
                    "failed to restore pending commit for block {}: {}",
                    commit.block_id, e
                );
            }
        }
    }

    fn committed_len(&self) -> i64 {
        self.file_blocks
            .block_locs
            .iter()
            .map(|block| block.block.len)
            .sum()
    }

    /// Clean up every backend write session without invalidating durable data.
    ///
    /// A brand-new block that has never been flushed/finalized can be aborted.
    /// Once a block was published by flush, existed before this writer, or was
    /// finalized on a worker, aborting it would delete data the master may
    /// already reference. Such a block is finalized instead, and any pending
    /// commit metadata is submitted to the master with `only_flush=true`.
    /// Cleanup remains best effort: preserve the first error while attempting
    /// all remaining writers and the metadata submission.
    pub async fn cancel(&mut self) -> FsResult<()> {
        let mut first_error: Option<FsError> = None;
        let mut cleanup_commits = Vec::new();

        if let Some(mut writer) = self.cur_writer.take() {
            if self.durable_blocks.contains(&writer.block_id()) {
                match writer.complete().await {
                    Ok(commit) => cleanup_commits.push(commit),
                    Err(e) => first_error = Some(e),
                }
            } else if let Err(e) = writer.cancel().await {
                first_error = Some(e);
            }
        }

        for (_, writer) in self.cache_writers.iter_mut() {
            if self.durable_blocks.contains(&writer.block_id()) {
                match writer.complete().await {
                    Ok(commit) => cleanup_commits.push(commit),
                    Err(e) => {
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                }
            } else if let Err(e) = writer.cancel().await {
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
        self.cache_writers.clear();

        for commit in cleanup_commits {
            if let Err(e) = self.add_durable_commit(commit) {
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }

        let commit_blocks = self.file_blocks.take_commit_blocks();
        let release_block_id = self.release_block_for_request();
        if !commit_blocks.is_empty() || release_block_id.is_some() {
            let committed_len = self.committed_len();
            let result = self
                .fs_client
                .flush_file_by_id(
                    &self.path,
                    self.file_blocks.status.id,
                    committed_len,
                    commit_blocks.clone(),
                    release_block_id,
                )
                .await;
            match result {
                Ok(()) => self.confirm_release(),
                Err(e) => {
                    // Retain the metadata in case the owner can retry cleanup. More
                    // importantly, never compensate an ambiguous master response by
                    // deleting blocks that may already have been published.
                    self.restore_commit_blocks(&commit_blocks);
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
            }
        }

        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn commit_all_pending_writers(&mut self) -> FsResult<()> {
        if let Some(writer) = self.cur_writer.take() {
            self.cache_writers.insert(writer.block_id(), writer);
        };

        let Self {
            cache_writers,
            file_blocks,
            durable_blocks,
            ..
        } = self;
        complete_writers_in_place(cache_writers, |commit| {
            record_durable_commit(file_blocks, durable_blocks, commit)
        })
        .await
    }

    async fn complete0(
        &mut self,
        only_flush: bool,
        set_attr_opts: Option<SetAttrOpts>,
    ) -> FsResult<Option<FileBlocks>> {
        self.commit_all_pending_writers().await?;

        let commit_blocks = self.file_blocks.take_commit_blocks();
        // From this point onward a request may have reached the master even if
        // its response is lost. Treat every submitted block as durable before
        // crossing that ambiguity boundary so later cleanup never aborts it.
        for commit in &commit_blocks {
            self.durable_blocks.insert(commit.block_id);
        }

        let release_block_id = self.release_block_for_request();
        let result = self
            .fs_client
            .complete_file_release(
                &self.path,
                self.file_blocks.status.id,
                self.len,
                commit_blocks.clone(),
                only_flush,
                set_attr_opts,
                release_block_id,
            )
            .await;
        match result {
            Ok(v) => {
                if release_block_id.is_some() {
                    self.confirm_release();
                }
                match v {
                    Some(blocks) if only_flush => {
                        // Keep client block locs/alloc_opts in sync with master after
                        // publish so later sparse rewrites do not reuse stale opts.
                        self.file_blocks = WriteFileBlocks::new(blocks.clone());
                        self.len = self.len.max(self.file_blocks.len());
                        Ok(Some(blocks))
                    }
                    other => Ok(other),
                }
            }
            Err(e) => {
                self.restore_commit_blocks(&commit_blocks);
                Err(e)
            }
        }
    }

    async fn get_writer(&mut self) -> FsResult<&mut BlockWriter> {
        match &mut self.cur_writer {
            Some(v) if v.has_remaining() => (),

            _ => {
                let block = self.file_blocks.get_block(self.pos);
                match block {
                    // step1: If block already exists, seek operation exists, need to overwrite previous block.
                    // Multiple seek operations will automatically cache block writer, so need to check block writer cache.
                    Some((off, lb)) => {
                        let writer = match self.cache_writers.remove(&lb.id) {
                            Some(mut v) => {
                                // Writer from cache may have a different position, seek to correct offset
                                v.seek(off).await?;
                                v
                            }

                            None => {
                                let lb = if lb.should_assign() {
                                    let assign_lb = self
                                        .fs_client
                                        .assign_worker_by_id(
                                            &self.path,
                                            self.file_blocks.status.id,
                                            lb.block.clone(),
                                        )
                                        .await?;

                                    self.file_blocks.update_locate(&assign_lb)?;
                                    assign_lb
                                } else {
                                    lb
                                };
                                BlockWriter::new(
                                    self.fs_context.clone(),
                                    lb,
                                    off,
                                    self.file_blocks.status.block_size,
                                )
                                .await?
                            }
                        };

                        self.update_writer(Some(writer), true).await?;
                    }

                    None if self.pos == 0 && self.first_block.is_some() => {
                        // Empty file: write block 0 that came back with
                        // CreateFile/OpenFile, skipping the AddBlock RPC.
                        let lb = try_option!(self.first_block.take());
                        self.file_blocks.add_block(lb.clone())?;
                        let writer = self.open_fresh_writer(lb).await?;

                        self.cur_writer.replace(writer);
                    }

                    None => {
                        self.commit_all_pending_writers().await?;

                        let commit_blocks = self.file_blocks.take_commit_blocks();
                        let last_block = self.file_blocks.last_block();
                        let add_result = self
                            .fs_client
                            .add_block_by_id(
                                &self.path,
                                self.file_blocks.status.id,
                                commit_blocks.clone(),
                                self.len,
                                last_block,
                            )
                            .await;
                        let lb = match add_result {
                            Ok(block) => block,
                            Err(e) => {
                                self.restore_commit_blocks(&commit_blocks);
                                return Err(e);
                            }
                        };
                        self.file_blocks.add_block(lb.clone())?;
                        let writer = self.open_fresh_writer(lb).await?;

                        self.cur_writer.replace(writer);
                    }
                };
            }
        }

        Ok(try_option_mut!(self.cur_writer))
    }

    /// Opens a writer on a block the master just allocated. Replicas that
    /// fail to open are replaced through the master before any byte is
    /// written (#2966), and the cached block locations follow the replicas
    /// the writer actually opened.
    async fn open_fresh_writer(&mut self, lb: LocatedBlock) -> FsResult<BlockWriter> {
        let replacer = MasterReplacer {
            client: &self.fs_client,
            path: &self.path,
            inode_id: self.file_blocks.status.id,
        };
        let writer = BlockWriter::open_with_replacer(
            self.fs_context.clone(),
            lb,
            0,
            self.file_blocks.status.block_size,
            Some(&replacer),
        )
        .await?;
        self.file_blocks.update_locate(writer.located_block())?;
        Ok(writer)
    }

    // Implement seek support for random writes
    pub async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 {
            return err_box!("Cannot seek to negative position: {}", pos);
        } else if pos == self.pos() {
            return Ok(());
        } else if needs_append_block(&self.file_blocks, self.len, pos) {
            self.pos = pos;
            self.update_writer(None, true).await?;
            return Ok(());
        }

        let (block_off, seek_block) = self.file_blocks.get_block_check(pos)?;
        // Check if we have a current writer
        if let Some(writer) = &mut self.cur_writer {
            if writer.block_id() == seek_block.block.id {
                writer.seek(block_off).await?;
            } else {
                self.update_writer(None, true).await?;
            }
        }

        self.pos = pos;
        Ok(())
    }

    async fn update_writer(&mut self, cur: Option<BlockWriter>, cache: bool) -> FsResult<()> {
        let mut old = match mem::replace(&mut self.cur_writer, cur) {
            Some(v) => v,
            None => return Ok(()),
        };

        if cache && self.cache_limit > 0 {
            if self.cache_writers.len() >= self.cache_limit {
                if let Some((_, mut removed)) = self.cache_writers.pop_front() {
                    let commit_blocks = removed.complete().await?;
                    self.add_durable_commit(commit_blocks)?;
                }
            }
            self.cache_writers.insert(old.block_id(), old);
        } else {
            let commit_blocks = old.complete().await?;
            self.add_durable_commit(commit_blocks)?;
        }

        Ok(())
    }

    /// Resize the file to the specified length.
    ///
    /// This method coordinates the resize operation between client and master:
    /// 1. Submit pending blocks before resize to ensure data consistency
    /// 2. Request master to resize the file metadata, releasing the untouched
    ///    pre-allocated first block on the same request when that is safe
    /// 3. Handle blocks that need reassignment due to resize
    /// 4. Update local writer state with new file blocks
    ///
    /// # Arguments
    /// * `opts` - File allocation options containing the target length and allocation mode
    ///
    /// # Returns
    /// * `FsResult<()>` - Success if resize completed, error otherwise
    ///
    /// # Note
    /// If a block with written data needs reassignment (has workers but new alloc_opts),
    /// it will be committed before reassignment. At most one such block exists.
    pub async fn resize(&mut self, opts: FileAllocOpts) -> FsResult<()> {
        opts.validate()?;
        let len = opts.len;

        let mut file_blocks = WriteFileBlocks::new(self.resize_on_master(opts).await?);
        let block_size = file_blocks.status.block_size;
        if file_blocks.len() != len {
            return err_box!(
                "Cannot resize file: {}, expect len {}, actual len {}",
                self.path,
                len,
                file_blocks.len()
            );
        }

        // Step 3: If a block with written data triggers reassignment, request worker to reassign the block.
        // At most one such block exists.
        for lb in &mut file_blocks.block_locs {
            if lb.should_resize() {
                let mut writer =
                    BlockWriter::new(self.fs_context.clone(), lb.clone(), 0, block_size).await?;
                let commit_block = writer.complete().await?;
                self.add_durable_commit(commit_block)?;
            }
        }

        // Step 4: Reset writer state
        self.pos = self.pos.min(len);
        self.len = len;
        self.file_blocks = file_blocks;
        self.durable_blocks = FastHashSet::with_vec(
            self.file_blocks
                .block_locs
                .iter()
                .filter(|block| block.block.len > 0 && !block.locs.is_empty())
                .map(|block| block.block.id)
                .collect(),
        );

        Ok(())
    }

    /// Ask the master for the new length, releasing the pre-allocated block this
    /// writer never wrote on the same request when the leader confirms it drops
    /// it.
    ///
    /// The release rides on the resize only for a truncating growth: a physical
    /// allocation (`truncate == false`) is capacity-checked before the release
    /// would apply, so it keeps the flush that returns the block's reservation
    /// first. Every other case falls back to the legacy flush, whose CompleteFile
    /// release is understood by every master version.
    async fn resize_on_master(&mut self, opts: FileAllocOpts) -> FsResult<FileBlocks> {
        // A fallocate(2) extend on an open fd often follows fully committed
        // writes; forcing complete() whenever len > 0 can surface EIO from a
        // redundant metadata complete on an already-consistent file, so only
        // uncommitted data forces this flush.
        let publish_data = self.cur_writer.is_some()
            || !self.cache_writers.is_empty()
            || self.file_blocks.has_commit_blocks();
        let has_release = self.adopt_pending_release();
        let release_on_resize = opts.truncate && has_release;
        if should_flush_before_resize(publish_data, has_release, release_on_resize) {
            self.flush().await?;
        }

        if release_on_resize {
            if let Some(block_id) = self.release_block_for_request() {
                let release_opts = opts.clone();
                // `None` means no leader confirmed the capability for this
                // request, so the release stays pending and the flush below
                // performs it instead.
                match self
                    .fs_client
                    .resize_by_id_release(
                        &self.path,
                        self.file_blocks.status.id,
                        release_opts,
                        block_id,
                    )
                    .await
                {
                    Ok(Some(file_blocks)) => {
                        self.confirm_release();
                        return Ok(file_blocks);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        // The caller drops this writer on error, and with it the
                        // pending release id, so no later writer of the file can
                        // tell the untouched block apart from one holding data.
                        // Settle it the way every master understands before the
                        // error escapes; a block that is already gone makes that
                        // release a no-op.
                        //
                        // Unless the file was just marked for repair: there the
                        // master ignored the release and extended the block, so a
                        // flush would confirm the release, clear the record, and
                        // leave the hole for everyone else to inherit.
                        if self
                            .fs_context
                            .release_repair_for(self.file_blocks.status.id)
                            .is_some()
                        {
                            warn!(
                                "{} must be repaired before it is written again: {e}",
                                self.path.path()
                            );
                        } else if let Err(settle) = self.settle_pending_release().await {
                            warn!(
                                "could not release the untouched block before dropping the \
                                 writer: {settle}"
                            );
                        }
                        return Err(e);
                    }
                }
            }
        }

        if self.adopt_pending_release() {
            self.flush().await?;
        }
        self.fs_client
            .resize_by_id(&self.path, self.file_blocks.status.id, opts)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::FsWriterBase;
    use super::{
        complete_writers_in_place, needs_append_block, record_durable_commit,
        should_flush_before_resize, PendingBlockWriter,
    };
    use crate::file::fs_context::ORPHAN_RELEASE_CAPACITY;
    use crate::file::FsContext;
    use curvine_config::ClusterConf;
    use curvine_error::{FsError, FsResult};
    use curvine_model::{
        CommitBlock, ExtendedBlock, FileBlocks, FileStatus, FileType, LocatedBlock, StorageType,
        WriteFileBlocks,
    };
    use curvine_runtime::common::FastHashSet;
    use futures::FutureExt;
    use fxhash::FxHasher;
    use linked_hash_map::LinkedHashMap;
    use std::cell::Cell;
    use std::hash::BuildHasherDefault;
    use std::rc::Rc;

    /// FIFO cache of scripted writers, the same shape as `FsWriterBase`'s
    /// `cache_writers`.
    type WriterCache = LinkedHashMap<i64, ScriptedWriter, BuildHasherDefault<FxHasher>>;

    /// A writer for an empty file `inode`, without any live cluster: enough to
    /// exercise the release bookkeeping that never leaves the client.
    fn empty_file_writer(context: std::sync::Arc<FsContext>, inode: i64) -> FsWriterBase {
        let status = FileStatus {
            id: inode,
            ..Default::default()
        };
        FsWriterBase::new(
            context,
            curvine_fs_api::Path::from_str("/cancel.data").unwrap(),
            FileBlocks::new(status, Vec::new()),
            0,
        )
    }

    fn orphan_release_context() -> std::sync::Arc<FsContext> {
        let mut conf = ClusterConf::default();
        conf.client.master_addrs = vec![curvine_net::net::InetAddr::new("127.0.0.1", 0)];
        conf.client.init().unwrap();
        let rt = std::sync::Arc::new(conf.client.client_rpc_conf().create_runtime());
        std::sync::Arc::new(FsContext::with_rt(conf, rt).unwrap())
    }

    #[test]
    fn a_cancelled_writer_leaves_its_release_for_the_next_one() {
        let context = orphan_release_context();
        let block_id = 4_242;
        let inode = 17;

        // What the aborted buffer task leaves behind when its resize never came
        // back: the session copy of the id, attached to the file rather than to
        // the path the writer happened to open.
        assert!(context.record_orphan_release(inode, block_id));

        // The next writer of the same file has no pre-allocation of its own, but
        // adopts the id on the request that carries it, so its resize still
        // releases the untouched block.
        let mut writer = empty_file_writer(context.clone(), inode);
        assert_eq!(writer.release_block_for_request(), Some(block_id));
        assert_eq!(
            context.orphan_release_for(inode),
            Some(block_id),
            "carrying the id leaves the record in place, so a cancel keeps it"
        );

        // Answering the request is what forgets the record for good.
        writer.confirm_release();
        assert_eq!(
            context.orphan_release_for(inode),
            None,
            "an answered release leaves nothing behind"
        );

        // The resize entry point adopts it too, for a writer that reaches the
        // resize without a flush first.
        assert!(context.record_orphan_release(inode, block_id));
        let mut writer = empty_file_writer(context.clone(), inode);
        assert!(writer.adopt_pending_release());
        assert_eq!(writer.pending_release, Some(block_id));

        // A stale answer may not clear a newer obligation for the same file.
        assert!(context.record_orphan_release(inode, block_id + 1));
        writer.confirm_release();
        assert_eq!(context.orphan_release_for(inode), Some(block_id + 1));
    }

    #[test]
    fn a_resize_carries_the_release_of_the_block_it_would_extend() {
        let context = orphan_release_context();
        let inode = 23;
        // An overwrite keeps the inode: the older handle still owes the block it
        // never wrote (41), and the replacement allocation (42) is what the file
        // ends with now.
        assert!(context.record_orphan_release(inode, 41));
        assert!(context.record_orphan_release(inode, 42));

        // A writer that opened earlier and owns no pre-allocation of its own has
        // to carry the release of the tail the resize would extend in place;
        // carrying the older id would leave 42 untouched for the extension, i.e.
        // a hole nobody wrote.
        let mut writer = empty_file_writer(context.clone(), inode);
        assert_eq!(writer.release_block_for_request(), Some(42));

        // What it does not carry stays owed, so a later open still settles it.
        assert_eq!(context.orphan_releases_for(inode), vec![41, 42]);
        writer.confirm_release();
        assert_eq!(
            context.orphan_releases_for(inode),
            vec![41],
            "the id the request carried is the only one answered"
        );
    }

    #[test]
    fn a_session_that_cannot_track_another_release_still_carries_it() {
        let context = orphan_release_context();
        // The session already owes a release for every file it can track.
        let capacity = ORPHAN_RELEASE_CAPACITY as i64;
        for inode in 0..capacity {
            assert!(context.record_orphan_release(inode, 1));
        }

        let block = LocatedBlock::new(
            ExtendedBlock::new(11, 8, StorageType::Disk, FileType::File),
            Vec::new(),
        );
        let mut writer = empty_file_writer(context.clone(), 10_000).with_first_block(Some(block));

        // No slot for this file, but the write goes on: failing here would drop
        // the writer and take the only release id of the block with it.
        assert!(writer.adopt_pending_release());
        assert_eq!(writer.pending_release, Some(11));
        assert_eq!(
            context.orphan_release_for(10_000),
            None,
            "nothing was recorded for the refused file"
        );
    }

    #[test]
    fn append_at_full_block_boundary_needs_a_new_block() {
        let block_size = 128 * 1024 * 1024;
        let blocks = WriteFileBlocks::new(FileBlocks::new(
            FileStatus {
                len: block_size,
                block_size,
                ..Default::default()
            },
            vec![LocatedBlock::new(
                ExtendedBlock::new(1, block_size, StorageType::Disk, FileType::File),
                Vec::new(),
            )],
        ));

        assert!(needs_append_block(&blocks, block_size, block_size));
        assert!(!needs_append_block(&blocks, block_size - 1, block_size - 1));
    }

    /// What the next `complete()` of a scripted writer does.
    #[derive(Clone, Copy, PartialEq)]
    enum Step {
        Commit,
        Fail,
        /// Never resolves: lets a test cancel the batch mid-await.
        Pending,
    }

    /// Stands in for a cached `BlockWriter`: it reports a commit, an injected
    /// completion failure, or stays pending, without touching any worker.
    struct ScriptedWriter {
        block_id: i64,
        block_len: i64,
        step: Rc<Cell<Step>>,
        /// Optional counter so a test can assert a writer was never completed.
        completes: Option<Rc<Cell<usize>>>,
    }

    impl ScriptedWriter {
        fn new(block_id: i64, block_len: i64, step: Step) -> Self {
            Self {
                block_id,
                block_len,
                step: Rc::new(Cell::new(step)),
                completes: None,
            }
        }

        fn set_step(&self, step: Step) {
            self.step.set(step);
        }
    }

    impl PendingBlockWriter for ScriptedWriter {
        async fn complete_block(&mut self) -> FsResult<CommitBlock> {
            if let Some(completes) = &self.completes {
                completes.set(completes.get() + 1);
            }
            match self.step.get() {
                Step::Commit => Ok(CommitBlock {
                    block_id: self.block_id,
                    block_len: self.block_len,
                    locations: Vec::new(),
                }),
                Step::Fail => Err(FsError::common("injected complete failure")),
                Step::Pending => {
                    std::future::pending::<()>().await;
                    unreachable!("a pending completion is only ever cancelled")
                }
            }
        }
    }

    fn writer_cache(steps: Vec<(i64, Step)>) -> WriterCache {
        let mut writers = LinkedHashMap::with_capacity_and_hasher(
            steps.len(),
            BuildHasherDefault::<FxHasher>::default(),
        );
        for (block_id, step) in steps {
            writers.insert(block_id, ScriptedWriter::new(block_id, 64, step));
        }
        writers
    }

    /// Like [`writer_cache`], but every writer reports how often it was
    /// completed.
    fn counted_writer_cache(steps: Vec<(i64, Step)>, completes: Rc<Cell<usize>>) -> WriterCache {
        let mut writers = writer_cache(steps);
        for (_, writer) in writers.iter_mut() {
            writer.completes = Some(completes.clone());
        }
        writers
    }

    fn cached_block_ids(writers: &WriterCache) -> Vec<i64> {
        writers.keys().copied().collect()
    }

    /// Two committed-eligible blocks of one file, as `FsWriterBase` tracks them.
    fn two_block_file_blocks(block_size: i64) -> WriteFileBlocks {
        WriteFileBlocks::new(FileBlocks::new(
            FileStatus {
                len: 0,
                block_size,
                ..Default::default()
            },
            vec![
                LocatedBlock::new(
                    ExtendedBlock::new(1, 0, StorageType::Disk, FileType::File),
                    Vec::new(),
                ),
                LocatedBlock::new(
                    ExtendedBlock::new(2, 0, StorageType::Disk, FileType::File),
                    Vec::new(),
                ),
            ],
        ))
    }

    #[test]
    fn batch_commit_failure_keeps_successful_commits_durable() {
        let mut writers = writer_cache(vec![(1, Step::Commit), (2, Step::Fail)]);
        let mut file_blocks = two_block_file_blocks(64);
        let mut durable_blocks = FastHashSet::default();

        let err = futures::executor::block_on(complete_writers_in_place(&mut writers, |commit| {
            record_durable_commit(&mut file_blocks, &mut durable_blocks, commit)
        }))
        .expect_err("a failing writer must fail the batch");
        assert!(
            err.to_string().contains("injected complete failure"),
            "the writer error must be the primary error, got: {err}"
        );

        // The block finalized before the failure must stay durable: `cancel`
        // aborts every block missing from this set.
        assert!(
            durable_blocks.contains(&1),
            "the successfully committed block must be marked durable"
        );
        assert!(!durable_blocks.contains(&2));
        assert!(
            file_blocks.has_commit_blocks(),
            "the successful commit must still wait for the master"
        );
        assert_eq!(
            file_blocks.block_locs[0].block.len, 64,
            "the recorded commit must update the local block length"
        );
        assert_eq!(
            cached_block_ids(&writers),
            vec![2],
            "the failed writer must stay cached for cleanup"
        );
    }

    #[test]
    fn dropped_completion_future_keeps_pending_writers_cached() {
        let mut writers = writer_cache(vec![(1, Step::Commit), (2, Step::Pending)]);
        let mut file_blocks = two_block_file_blocks(64);
        let mut durable_blocks = FastHashSet::default();

        // Poll the batch once: block 1 completes, block 2 never does, so the
        // caller can drop the future exactly like a cancelled `flush()`.
        let pending = complete_writers_in_place(&mut writers, |commit| {
            record_durable_commit(&mut file_blocks, &mut durable_blocks, commit)
        });
        assert!(
            pending.now_or_never().is_none(),
            "the second writer must still be in flight"
        );

        assert!(durable_blocks.contains(&1));
        assert!(!durable_blocks.contains(&2));
        assert_eq!(
            cached_block_ids(&writers),
            vec![2],
            "cancelling the batch must not drop the in-flight writer"
        );

        // The surviving writer is still usable: a later retry finishes it, and
        // `cancel` would have had a writer to complete or abort.
        writers
            .get_mut(&2)
            .expect("the cancelled writer stays cached")
            .set_step(Step::Commit);
        futures::executor::block_on(complete_writers_in_place(&mut writers, |commit| {
            record_durable_commit(&mut file_blocks, &mut durable_blocks, commit)
        }))
        .expect("the retried writer completes");

        assert!(durable_blocks.contains(&2));
        assert!(writers.is_empty(), "every writer retired after its commit");
    }

    #[test]
    fn batch_commit_records_every_commit_when_all_writers_succeed() {
        let mut writers = writer_cache(vec![(1, Step::Commit), (2, Step::Commit)]);
        let mut file_blocks = two_block_file_blocks(64);
        let mut durable_blocks = FastHashSet::default();

        futures::executor::block_on(complete_writers_in_place(&mut writers, |commit| {
            record_durable_commit(&mut file_blocks, &mut durable_blocks, commit)
        }))
        .expect("every writer completes");

        assert!(durable_blocks.contains(&1));
        assert!(durable_blocks.contains(&2));
        assert!(file_blocks.has_commit_blocks());
        assert!(writers.is_empty());
    }

    /// The resize pre-step completes writers only when this predicate says so.
    /// An untouched pre-allocated block carries no data, so it must not send
    /// any writer into `complete()` just to release it.
    #[test]
    fn resize_skips_the_flush_for_an_unwritten_first_block() {
        let completes = Rc::new(Cell::new(0));
        let mut writers = counted_writer_cache(vec![(1, Step::Commit)], completes.clone());
        let mut commits = Vec::new();

        // Only the pre-allocated block is pending and the master releases it on
        // the resize request, so no writer is completed.
        let flush = should_flush_before_resize(false, true, true);
        assert!(!flush, "an untouched first block is not data to publish");
        if flush {
            futures::executor::block_on(complete_writers_in_place(&mut writers, |commit| {
                commits.push(commit.block_id);
                Ok(())
            }))
            .expect("the scripted writer completes");
        }
        assert_eq!(
            completes.get(),
            0,
            "resize must not flush an untouched block"
        );
        assert!(commits.is_empty());

        // A cached writer still forces the flush, and is completed exactly once.
        let flush = should_flush_before_resize(true, true, true);
        assert!(flush, "a cached block writer is data to publish");
        if flush {
            futures::executor::block_on(complete_writers_in_place(&mut writers, |commit| {
                commits.push(commit.block_id);
                Ok(())
            }))
            .expect("the scripted writer completes");
        }
        assert_eq!(completes.get(), 1);
        assert_eq!(commits, vec![1]);

        // A leader without the capability would extend the untouched block into
        // a hole, so the release keeps its own flush.
        assert!(should_flush_before_resize(false, true, false));
        assert!(!should_flush_before_resize(false, false, false));
        assert!(!should_flush_before_resize(false, false, true));
    }
}
