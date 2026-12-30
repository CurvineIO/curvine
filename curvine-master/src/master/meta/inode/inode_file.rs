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

use crate::master::meta::feature::{AclFeature, FileFeature, WriteFeature};
use crate::master::meta::inode::{Inode, EMPTY_PARENT_ID};
use crate::master::meta::store::InodeStore;
use crate::master::meta::{BlockMeta, InodeId};
use curvine_codec::{CodecResult, Decode, Encode, Reader, Writer};
use curvine_core_error::{err_box, err_ext, CommonResult};
use curvine_error::{FsError, FsResult};
use curvine_model::{
    is_special_file_type, BlockLocation, CommitBlock, CreateFileOpts, ExtendedBlock, FileAllocOpts,
    FileType, StoragePolicy, INTERNAL_CTIME_XATTR, MAX_FILE_BLOCKS, MAX_FILE_SIZE,
};
use curvine_runtime::common::LocalTime;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Debug;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InodeFile {
    pub(crate) id: i64,
    pub(crate) parent_id: i64,
    pub(crate) file_type: FileType,
    pub(crate) mtime: i64,
    pub(crate) atime: i64,

    pub(crate) len: i64,
    pub(crate) block_size: u32,
    pub(crate) replicas: u8,

    pub(crate) storage_policy: StoragePolicy,

    pub(crate) features: FileFeature,

    pub(crate) blocks: Vec<BlockMeta>,

    // Number of hard links to this file
    pub(crate) nlink: u32,

    // Next sequence number for block ID generation (auto-increment)
    pub(crate) next_seq: u32,

    pub(crate) target: Option<String>,
}

impl InodeFile {
    /// Largest block size an inode can store: `block_size` is a `u32`.
    ///
    /// Create options are `i64` and are narrowed with `as`, which wraps, so the
    /// master rejects anything above this before the inode is built.
    pub(crate) const MAX_BLOCK_SIZE: i64 = u32::MAX as i64;

    /// Largest replica count an inode can store: `replicas` is a `u8`.
    pub(crate) const MAX_REPLICAS: u16 = u8::MAX as u16;

    /// Reject create or overwrite options this inode cannot store, instead of
    /// letting the `as` casts in `with_opts` and `overwrite` wrap them.
    ///
    /// Callers run it before they change anything, on every path that ends in
    /// one of those two: `create_with_opts` and the O_TRUNC branch of
    /// `open_file`.
    pub(crate) fn check_storable(opts: &CreateFileOpts) -> FsResult<()> {
        if opts.replicas > Self::MAX_REPLICAS {
            return err_box!(
                "The replica number {} exceeds the {} an inode can store",
                opts.replicas,
                Self::MAX_REPLICAS
            );
        }

        if opts.block_size > Self::MAX_BLOCK_SIZE {
            return err_box!(
                "Block size {} exceeds the {} an inode can store",
                opts.block_size,
                Self::MAX_BLOCK_SIZE
            );
        }

        Ok(())
    }

    pub fn new(id: i64, time: i64) -> Self {
        Self {
            id,
            file_type: FileType::File,
            mtime: time,
            atime: time,
            len: 0,
            block_size: 0,
            replicas: 0,

            storage_policy: Default::default(),
            features: FileFeature::new(),

            blocks: vec![],
            nlink: 1,
            next_seq: 0,
            target: None,
            parent_id: EMPTY_PARENT_ID,
        }
    }

    pub fn with_opts(id: i64, time: i64, opts: CreateFileOpts) -> InodeFile {
        let (len, storage_policy) = if opts.sync_ufs_meta {
            (opts.ufs_len, StoragePolicy::with_ufs(opts.storage_policy))
        } else {
            (0, StoragePolicy::with_cv(opts.storage_policy))
        };

        let mut file = Self {
            id,
            file_type: opts.file_type,
            mtime: time,
            atime: time,
            len,
            block_size: opts.block_size as u32,
            replicas: opts.replicas as u8,

            storage_policy,
            features: FileFeature {
                x_attr: Default::default(),
                file_write: None,
                acl: AclFeature {
                    mode: opts.mode,
                    owner: opts.owner,
                    group: opts.group,
                },
            },

            blocks: vec![],
            nlink: 1,
            next_seq: 0,
            target: None,
            parent_id: EMPTY_PARENT_ID,
        };

        if !opts.sync_ufs_meta && !is_special_file_type(opts.file_type) {
            file.features.set_writing(opts.client_name);
        }
        if !opts.x_attr.is_empty() {
            file.features.set_attrs(opts.x_attr);
        }

        file.features.set_mode(opts.mode);

        file
    }

    pub fn with_link(
        id: i64,
        time: i64,
        target: impl Into<String>,
        mode: u32,
        owner: Option<String>,
        group: Option<String>,
    ) -> Self {
        Self {
            id,
            file_type: FileType::Link,
            mtime: time,
            atime: time,
            len: 0,
            block_size: 0,
            replicas: 0,

            storage_policy: Default::default(),
            features: FileFeature {
                x_attr: Default::default(),
                file_write: None,
                acl: AclFeature {
                    mode,
                    owner: owner.unwrap_or_default(),
                    group: group.unwrap_or_default(),
                },
            },

            blocks: vec![],
            nlink: 1,
            next_seq: 0,
            target: Some(target.into()),
            parent_id: EMPTY_PARENT_ID,
        }
    }

    pub fn block_ids(&self) -> Vec<i64> {
        self.blocks.iter().map(|x| x.id).collect()
    }

    pub fn is_complete(&self) -> bool {
        self.features.file_write.is_none()
    }

    pub fn is_writing(&self) -> bool {
        self.features.file_write.is_some()
    }

    pub fn write_feature(&self) -> Option<&WriteFeature> {
        self.features.file_write.as_ref()
    }

    /// Client ids currently marked as writing this file.
    pub fn writer_clients(&self) -> Vec<String> {
        self.features
            .file_write
            .as_ref()
            .map(|w| w.clients.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Drop one client's writer marker (#1880). Returns whether it existed.
    pub fn remove_writer(&mut self, client_name: impl AsRef<str>) -> bool {
        self.features.complete_write(client_name)
    }

    pub fn add_block(&mut self, id: BlockMeta) {
        self.blocks.push(id)
    }

    pub fn compute_len(&self) -> i64 {
        if self.data_exists() {
            self.blocks.iter().map(|x| x.len as i64).sum()
        } else {
            self.len
        }
    }

    pub fn commit_len(&self, last: Option<&CommitBlock>) -> i64 {
        self.compute_len() + last.map(|x| x.block_len).unwrap_or(0)
    }

    fn calc_pos(&self, pos: i32) -> usize {
        if pos < 0 {
            (self.blocks.len() as i32 + pos) as usize
        } else {
            pos as usize
        }
    }

    pub fn get_block(&self, pos: i32) -> Option<&BlockMeta> {
        let pos = self.calc_pos(pos);
        if pos < self.blocks.len() {
            Some(&self.blocks[pos])
        } else {
            None
        }
    }

    pub fn get_block_mut(&mut self, pos: i32) -> Option<&mut BlockMeta> {
        let pos = self.calc_pos(pos);
        if pos < self.blocks.len() {
            Some(&mut self.blocks[pos])
        } else {
            None
        }
    }

    pub fn get_block_check(&self, pos: i32) -> CommonResult<&BlockMeta> {
        match self.get_block(pos) {
            None => err_box!("Not found block, pos = {}", pos),
            Some(v) => Ok(v),
        }
    }

    pub fn reopen(&mut self, client_name: impl AsRef<str>) -> Option<ExtendedBlock> {
        self.features.set_writing(client_name.as_ref().to_string());
        self.storage_policy.detach_ufs();
        if let Some(last_block) = self.get_block_mut(-1) {
            let blk = ExtendedBlock {
                id: last_block.id,
                len: last_block.len as i64,
                alloc_opts: last_block.alloc_opts.clone(),
                storage_type: self.storage_policy.storage_type,
                file_type: self.file_type,
            };
            Some(blk)
        } else {
            None
        }
    }

    /// Create a new block id
    /// It is composed of the inode id + block number of the file, starting from 1.
    /// inode id + serial number 0, is the file id.
    pub fn next_block_id(&mut self) -> CommonResult<i64> {
        let seq = self.next_seq as i64;
        self.next_seq += 1;
        InodeId::create_block_id(self.id, seq)
    }

    /// Raise `next_seq` past every block the file holds, so `next_block_id`
    /// cannot hand out an id one of them already uses.
    ///
    /// An `AddBlock` journal entry carries the block list but not the
    /// allocator, so replay derives it from the list. The counter only moves
    /// up: a block the leader allocated and then released is not in the list,
    /// and lowering the counter would reissue its id.
    pub fn advance_next_seq_from_blocks(&mut self) {
        let Some(max_seq) = self.blocks.iter().map(|b| InodeId::get_seq(b.id)).max() else {
            return;
        };
        let next = u32::try_from(max_seq.saturating_add(1)).unwrap_or(u32::MAX);
        if next > self.next_seq {
            self.next_seq = next;
        }
    }

    pub fn simple_string(&self) -> String {
        format!(
            "id={}, pid={}, len={}, nlink={}, blocks={:?}",
            self.id,
            self.parent_id,
            self.len,
            self.nlink,
            self.block_ids()
        )
    }

    // Decrement link count
    pub fn decrement_nlink(&mut self, ctime: i64) -> u32 {
        if self.nlink > 0 {
            self.nlink -= 1;
            self.update_ctime(ctime);
        }
        self.nlink
    }

    // Get current link count
    pub fn nlink(&self) -> u32 {
        self.nlink
    }

    // Check if this is the last link
    pub fn is_last_link(&self) -> bool {
        self.nlink <= 1
    }

    /// Update file metadata for overwrite operation.
    ///
    /// A `sync_ufs_meta` overwrite mirrors [`InodeFile::with_opts`]: the entry
    /// keeps the UFS length and stays attached to UFS, and no writer is
    /// registered. Treating it as the start of a new write would reset
    /// `len`/`ufs_mtime` and leave a phantom writer, which makes the local
    /// cache serve an empty file and prevents later resyncs from repairing it.
    pub fn overwrite(&mut self, opts: CreateFileOpts, mtime: i64) {
        // Clear all blocks and reset file size
        self.blocks.clear();
        self.len = 0;

        // Update file metadata with new options
        self.replicas = opts.replicas as u8;
        self.block_size = opts.block_size as u32;
        let storage_policy = opts.storage_policy;
        self.storage_policy.overwrite(storage_policy.clone());
        self.mtime = mtime;
        self.update_ctime(mtime);

        if opts.sync_ufs_meta {
            // Mount resync rebuilds the inode from the UFS object: the bytes
            // live in the UFS and the stale Curvine blocks were just dropped,
            // so the inode is UFS-only and there is no writer to complete (or
            // export) it.
            self.len = opts.ufs_len;
            self.storage_policy = StoragePolicy::with_ufs(storage_policy);
        } else {
            // Reset file writing state for new write operation
            self.features.set_writing(opts.client_name);
        }
    }

    pub fn search_block_mut(&mut self, block_id: i64) -> Option<&mut BlockMeta> {
        let idx = self
            .blocks
            .binary_search_by_key(&block_id, |lb| lb.id)
            .ok()?;
        self.blocks.get_mut(idx)
    }

    pub fn search_block_mut_check(&mut self, block_id: i64) -> FsResult<&mut BlockMeta> {
        match self.search_block_mut(block_id) {
            Some(v) => Ok(v),
            None => err_box!("Not found block, block_id = {}", block_id),
        }
    }

    pub fn search_next_block(&self, previous: Option<i64>) -> Option<&BlockMeta> {
        match previous {
            None => self.blocks.first(),
            Some(previous) => {
                let idx = self
                    .blocks
                    .binary_search_by_key(&previous, |lb| lb.id)
                    .ok()?;
                self.blocks.get(idx + 1)
            }
        }
    }

    /// Swaps replicas of a block that no data has reached yet (#2966).
    ///
    /// Only the last block qualifies, and only while it is empty, uncommitted
    /// (it keeps its pre-assigned `locs`) and not fallocated: the same
    /// conditions as `release_unwritten_block`. `failed` worker ids are
    /// removed from `locs` and `added` ones appended (skipping ids already
    /// present). Returns the resulting `locs`.
    pub fn replace_unwritten_block_workers(
        &mut self,
        block_id: i64,
        failed: &[u32],
        added: &[u32],
    ) -> FsResult<Vec<BlockLocation>> {
        let locs = self.unwritten_block_locs(block_id)?.to_vec();
        let mut next: Vec<BlockLocation> = locs
            .into_iter()
            .filter(|loc| !failed.contains(&loc.worker_id))
            .collect();
        for id in added {
            if !next.iter().any(|loc| loc.worker_id == *id) {
                next.push(BlockLocation::with_id(*id));
            }
        }
        // unwritten_block_locs checked that the last block is this block.
        if let Some(block) = self.blocks.last_mut() {
            block.locs = Some(next.clone());
        }
        Ok(next)
    }

    /// Pre-assigned `locs` of the last block, if it is still unwritten (see
    /// `replace_unwritten_block_workers`); an error otherwise.
    pub fn unwritten_block_locs(&self, block_id: i64) -> FsResult<&[BlockLocation]> {
        match self.blocks.last() {
            Some(block)
                if block.id == block_id && block.is_empty() && block.alloc_opts.is_none() =>
            {
                match &block.locs {
                    Some(locs) => Ok(locs),
                    None => err_box!("Block {} is already committed", block_id),
                }
            }
            Some(block) if block.id == block_id => {
                err_box!("Block {} already has data", block_id)
            }
            _ => err_box!(
                "Block {} is not the last block of file {}",
                block_id,
                self.id
            ),
        }
    }

    /// Drops a block that was pre-allocated for a writer but never written.
    ///
    /// Only the last block is a candidate, and only while it is still empty
    /// and uncommitted (it keeps its pre-assigned `locs`), so a block another
    /// writer has already committed data to is never touched and no file
    /// offset shifts.
    pub fn release_unwritten_block(&mut self, block_id: i64) -> Option<BlockMeta> {
        if self.is_releasable_tail(block_id) {
            self.blocks.pop()
        } else {
            None
        }
    }

    /// Whether `block_id` is this file's last block and still empty and
    /// uncommitted, i.e. exactly what [`Self::release_unwritten_block`] drops.
    ///
    /// Read-only so a caller can size up the file it gets after the release
    /// before mutating anything.
    pub fn is_releasable_tail(&self, block_id: i64) -> bool {
        self.blocks.last().is_some_and(|block| {
            block.id == block_id
                && block.is_empty()
                && block.locs.is_some()
                && block.alloc_opts.is_none()
        })
    }

    pub fn complete(
        &mut self,
        len: i64,
        commit_blocks: &[CommitBlock],
        client_name: impl AsRef<str>,
        only_flush: bool,
    ) -> FsResult<()> {
        if len > MAX_FILE_SIZE {
            return err_ext!(FsError::file_too_large(len));
        }
        // Validate every block and length before applying any commit: a
        // rejected batch must leave all blocks unchanged, not only those
        // after the offending one.
        for block in commit_blocks {
            self.search_block_mut_check(block.block_id)?
                .checked_len(block)?;
        }
        // Validate the resulting length before applying any commit either:
        // advance the inode length only after the whole batch is known to be
        // accepted, so a mismatch leaves len and blocks exactly as they were.
        // The data-existence branch mirrors compute_len on the post-update
        // state: with a non-zero len and no blocks there is no Curvine data
        // (e.g. an fs-mode UFS file) and compute_len defers to self.len.
        let next_len = self.len.max(len);
        let data_exists = next_len == 0 || (self.cv_exists() && !self.blocks.is_empty());
        if data_exists {
            // Fold the batch by block id keeping the max block_len, the same
            // fold BlockMeta::commit applies, so duplicate ids in one batch
            // are validated against the length they actually produce, and the
            // scan stays O(N + M) while complete_file0 holds the fs_dir
            // write lock.
            let mut pending: HashMap<i64, i64> = HashMap::with_capacity(commit_blocks.len());
            for c in commit_blocks {
                pending
                    .entry(c.block_id)
                    .and_modify(|l| *l = (*l).max(c.block_len))
                    .or_insert(c.block_len);
            }
            let complete_len: i64 = self
                .blocks
                .iter()
                .map(|b| (b.len as i64).max(pending.get(&b.id).copied().unwrap_or(0)))
                .sum();
            if complete_len != next_len {
                return err_box!(
                    "Complete len is not equal to file len, complete_len = {}, file_len = {}",
                    complete_len,
                    next_len
                );
            }
        }
        for block in commit_blocks {
            self.search_block_mut_check(block.block_id)?.commit(block)?;
        }
        self.len = next_len;

        let mtime = LocalTime::mills() as i64;
        self.mtime = mtime;
        self.update_ctime(mtime);
        if !only_flush {
            self.features.complete_write(client_name);
        }
        Ok(())
    }

    pub fn free(&mut self, mtime: i64) -> bool {
        if self.storage_policy.free() {
            self.mtime = mtime;
            self.update_ctime(mtime);
            self.blocks.clear();
            true
        } else {
            false
        }
    }

    /// Invalidates the Curvine cache copy of a UFS-backed file without
    /// detaching its source metadata. The next cache-mode read can then use
    /// the normal UFS cache-miss path to load a replacement copy.
    pub fn invalidate_cache(&mut self) -> bool {
        if self.storage_policy.invalidate_cache() {
            self.blocks.clear();
            true
        } else {
            false
        }
    }

    /// Search for block by file position
    /// Returns the block reference if found
    pub fn search_block_mut_by_pos(&mut self, file_pos: i64) -> Option<&mut BlockMeta> {
        if file_pos < 0 {
            return None;
        }

        let mut current = 0i64;
        for block in &mut self.blocks {
            let block_end = current + block.len as i64;
            if file_pos >= current && file_pos < block_end {
                return Some(block);
            }
            current = block_end;
        }
        None
    }

    pub fn last_block_start_off(&self) -> i64 {
        self.tail_start_off(self.blocks.len())
    }

    /// Offset where the tail of a file that keeps `keep` blocks begins.
    ///
    /// Also used for the file left behind by releasing a pre-allocated tail,
    /// which moves the tail offset back one block.
    fn tail_start_off(&self, keep: usize) -> i64 {
        if keep == 0 {
            return 0;
        }
        self.blocks[..keep - 1]
            .iter()
            .map(|block| block.len as i64)
            .sum()
    }

    /// Resize the file to the specified length.
    ///
    /// This method handles three cases:
    /// - If the new length equals the current length, no operation is needed
    /// - If the new length is smaller, truncate the file (remove excess blocks)
    /// - If the new length is larger, extend the file (allocate new blocks)
    ///
    /// # Arguments
    /// * `opts` - File allocation options containing the target length
    ///
    /// # Returns
    /// * `Vec<BlockMeta>` - Blocks that were removed during truncation (empty if extended or unchanged)
    pub fn resize(&mut self, opts: FileAllocOpts) -> FsResult<Vec<BlockMeta>> {
        self.resize_keeping(opts, self.blocks.len(), None)
    }

    /// Drop `release_block_id` and resize in one step.
    ///
    /// The release is only applied when the resize it enables can actually be
    /// applied: a request the inode rejects must leave the block list untouched
    /// and keep the block releasable for the client's retry. The extension is
    /// validated against the post-release file, so the tail offset it needs is
    /// computed once and handed to [`Self::extend`] instead of walking the
    /// block list again under the namespace write lock.
    pub(crate) fn resize_releasing(
        &mut self,
        opts: FileAllocOpts,
        release_block_id: i64,
    ) -> FsResult<(Vec<BlockMeta>, Option<BlockMeta>)> {
        opts.validate()?;
        let keep = self.blocks.len() - usize::from(self.is_releasable_tail(release_block_id));
        let start = (opts.len > self.len)
            .then(|| self.checked_extend(opts.len, keep))
            .transpose()?;

        let released = self.release_unwritten_block(release_block_id);
        let del_blocks = self.resize_keeping(opts, self.blocks.len(), start)?;
        Ok((del_blocks, released))
    }

    /// Resize a file that will hold `keep` blocks, with the extension start
    /// offset already validated when the caller has it.
    fn resize_keeping(
        &mut self,
        opts: FileAllocOpts,
        keep: usize,
        extend_start: Option<i64>,
    ) -> FsResult<Vec<BlockMeta>> {
        opts.validate()?;

        if self.len == opts.len {
            return Ok(vec![]);
        }

        let del_blocks = if opts.len < self.len {
            self.truncate(opts)
        } else {
            let start = match extend_start {
                Some(start) => start,
                None => self.checked_extend(opts.len, keep)?,
            };
            self.extend(opts, start)?;
            vec![]
        };
        self.storage_policy.detach_ufs();
        Ok(del_blocks)
    }

    /// Reject an extension a file of `keep` blocks cannot apply, and return the
    /// tail offset the extension starts from.
    ///
    /// One scan of the block lengths; every later step reuses the offset.
    fn checked_extend(&self, expect_len: i64, keep: usize) -> FsResult<i64> {
        let block_size = self.block_size as i64;
        if block_size <= 0 {
            return err_ext!(FsError::invalid_argument(
                "cannot extend a file whose block size is zero"
            ));
        }
        // Every block boundary becomes a `BlockMeta` in this inode, and the whole
        // inode is one raft entry. Refuse sizes whose live block count would
        // overflow the replication frame before allocating anything: a
        // `truncate(1e15)` used to build ~7.4M blocks (a ~536 MiB frame) that no
        // follower could accept, and the leader wedged retrying it forever.
        let start = self.tail_start_off(keep);
        let appended = self.appended_block_count(expect_len, block_size, start, keep);
        if expect_len > MAX_FILE_SIZE || keep as i64 + appended > MAX_FILE_BLOCKS {
            return err_ext!(FsError::file_too_large(expect_len));
        }
        // `next_block_id` names each new block with `next_seq` and refuses ids
        // past `InodeId::SEQ_MASK`, so an extension may only append what that
        // sequence can still name. Checked here because a release applied
        // before a failing extension would be journaled with a block list the
        // failed resize never produced.
        let available_ids = InodeId::SEQ_MASK - self.next_seq as i64 + 1;
        if appended > available_ids {
            return err_ext!(FsError::file_too_large(expect_len));
        }

        Ok(start)
    }

    /// Blocks an extension to `expect_len` appends to a file that keeps `keep`
    /// blocks whose tail starts at `start`.
    fn appended_block_count(
        &self,
        expect_len: i64,
        block_size: i64,
        start: i64,
        keep: usize,
    ) -> i64 {
        if block_size <= 0 {
            return i64::MAX;
        }
        let mut start = start;
        if keep > 0 {
            // The existing tail is resized in place; the cursor then advances a
            // full block regardless of how short that tail was before.
            start += block_size;
        }
        if start < expect_len {
            (expect_len - start + block_size - 1) / block_size
        } else {
            0
        }
    }

    /// Extend the file to the specified length by allocating new blocks or extending existing ones.
    ///
    /// This method processes blocks from the last block's start position to the target length.
    /// For each block boundary:
    /// - If a block exists at the position, extend its length
    /// - If no block exists, create a new allocated block
    ///
    /// # Arguments
    /// * `opts` - File allocation options containing the target length
    fn extend(&mut self, opts: FileAllocOpts, start: i64) -> FsResult<()> {
        let expect_len = opts.len;
        let block_size = self.block_size as i64;
        let mut start = start;

        // Only the existing tail block can overlap the extension boundary.
        if let Some(last_block) = self.blocks.last_mut() {
            let resize_len = block_size.min(expect_len - start);
            last_block.len = resize_len as u32;
            // Refresh sizing only while the tail still carries alloc_opts (unplaced /
            // assigned-but-uncommitted). After BlockMeta::commit(), both locs and
            // alloc_opts are cleared; locs.is_none() therefore does NOT mean "not yet
            // placed". Re-attaching alloc_opts on a committed tail forces the client
            // (LocatedBlock::should_resize) to open+rewrite the whole block on every
            // sparse seek+write that crosses a block boundary (e.g. LTP sendfile09).
            if last_block.alloc_opts.is_some() {
                last_block
                    .alloc_opts
                    .replace(opts.clone_with_len(resize_len));
            }
            start += block_size;
        }

        // Append new blocks directly; searching the growing vector here makes large
        // fallocate requests quadratic while the master metadata write lock is held.
        while start < expect_len {
            let resize_len = block_size.min(expect_len - start);
            let block_opts = opts.clone_with_len(resize_len);
            let new_block_id = self.next_block_id()?;
            self.add_block(BlockMeta::with_alloc(new_block_id, block_opts));
            start += block_size;
        }

        self.len = expect_len;
        Ok(())
    }

    /// Truncate the file to the specified length by removing blocks beyond the target length.
    ///
    /// This method handles three cases:
    /// - If a block starts beyond the target length, remove it and all subsequent blocks
    /// - If a block spans the target length, truncate it and remove subsequent blocks
    /// - If a block ends before the target length, keep it unchanged
    ///
    /// # Arguments
    /// * `opts` - File allocation options containing the target length
    ///
    /// # Returns
    /// * `Vec<BlockMeta>` - Blocks that were removed during truncation
    fn truncate(&mut self, opts: FileAllocOpts) -> Vec<BlockMeta> {
        let expect_len = opts.len;
        let mut remove_start = None;

        let mut start = 0i64;
        for (idx, block) in self.blocks.iter_mut().enumerate() {
            let end = start + block.len as i64;

            if start >= expect_len {
                // Current block's start position exceeds expect_len, delete all blocks starting from current block
                remove_start.replace(idx);
                break;
            } else if end > expect_len {
                // Current block spans expect_len, needs truncation
                let new_len = expect_len - start;
                if new_len > 0 {
                    // Truncate current block, keep first new_len bytes
                    block.len = new_len as u32;
                    block.alloc_opts.replace(opts.clone_with_len(new_len));
                    remove_start.replace(idx + 1); // Delete subsequent blocks
                } else {
                    // new_len == 0, delete current block and subsequent blocks
                    remove_start.replace(idx);
                }
                break;
            }
            // end <= expect_len, keep current block, continue processing next

            start = end;
        }

        let mut del_blocks = vec![];
        if let Some(start_idx) = remove_start {
            // start_idx may equal blocks.len(), drain won't panic, just returns empty iterator
            for block in self.blocks.drain(start_idx..) {
                del_blocks.push(block);
            }
        }

        self.len = expect_len;
        del_blocks
    }

    /// Blocks with their locations for reading; a block with no location is omitted.
    pub fn get_locs(&self, store: &InodeStore) -> CommonResult<HashMap<i64, Vec<BlockLocation>>> {
        let mut res = HashMap::new();
        for meta in &self.blocks {
            if let Some(locs) = &meta.locs {
                res.insert(meta.id, locs.clone());
            } else {
                let locs = store.get_locations(meta.id)?;
                if !locs.is_empty() {
                    res.insert(meta.id, locs);
                }
            }
        }

        Ok(res)
    }

    /// Like `get_locs`, but a block with no location is listed with an empty
    /// list so release consumers see every block the file gives up. Uses one
    /// batched location read instead of one per block.
    pub fn get_release_locs(
        &self,
        store: &InodeStore,
    ) -> CommonResult<HashMap<i64, Vec<BlockLocation>>> {
        let mut res = store.get_file_locations_with_inline(self)?;
        for meta in &self.blocks {
            res.entry(meta.id).or_default();
        }
        Ok(res)
    }

    pub fn get_locs_bytes(&self, locs: &HashMap<i64, Vec<BlockLocation>>) -> i64 {
        let mut bytes = 0;
        for block in &self.blocks {
            if let Some(locs) = locs.get(&block.id) {
                bytes += (locs.len() as i64) * (block.len as i64);
            }
        }
        bytes
    }

    pub fn ufs_exists(&self) -> bool {
        self.storage_policy.ufs_exists()
    }

    pub fn ufs_only(&self) -> bool {
        self.storage_policy.ufs_only()
    }

    pub fn cv_exists(&self) -> bool {
        self.storage_policy.cv_exists()
    }

    pub fn data_exists(&self) -> bool {
        if self.len == 0 {
            true
        } else {
            self.cv_exists() && !self.blocks.is_empty()
        }
    }

    pub fn update_mtime(&mut self, time: i64) {
        if time > self.mtime {
            self.mtime = time;
            self.update_ctime(time);
        }
    }

    pub fn update_ctime(&mut self, time: i64) {
        if time > self.ctime() {
            self.features.x_attr.insert(
                INTERNAL_CTIME_XATTR.to_string(),
                time.to_le_bytes().to_vec(),
            );
        }
    }
}

impl Inode for InodeFile {
    fn id(&self) -> i64 {
        self.id
    }

    fn parent_id(&self) -> i64 {
        self.parent_id
    }

    fn is_dir(&self) -> bool {
        false
    }

    fn mtime(&self) -> i64 {
        self.mtime
    }

    fn atime(&self) -> i64 {
        self.atime
    }

    fn ctime(&self) -> i64 {
        self.features
            .x_attr
            .get(INTERNAL_CTIME_XATTR)
            .and_then(|bytes| bytes.as_slice().try_into().ok())
            .map(i64::from_le_bytes)
            .unwrap_or(self.mtime)
    }

    fn nlink(&self) -> u32 {
        self.nlink
    }
}

impl PartialEq for InodeFile {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Encode for InodeFile {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.reserve(self.blocks.len().saturating_mul(16).saturating_add(256));
        writer.put_i64(self.id)?;
        writer.put_i64(self.parent_id)?;
        self.file_type.encode(writer)?;
        writer.put_i64(self.mtime)?;
        writer.put_i64(self.atime)?;
        writer.put_i64(self.len)?;
        writer.put_u32(self.block_size)?;
        writer.put_u8(self.replicas)?;
        self.storage_policy.encode(writer)?;
        self.features.encode(writer)?;
        self.blocks.encode(writer)?;
        writer.put_u32(self.nlink)?;
        writer.put_u32(self.next_seq)?;
        self.target.encode(writer)
    }
}

impl Decode for InodeFile {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        Ok(Self {
            id: reader.get_i64()?,
            parent_id: reader.get_i64()?,
            file_type: FileType::decode(reader)?,
            mtime: reader.get_i64()?,
            atime: reader.get_i64()?,
            len: reader.get_i64()?,
            block_size: reader.get_u32()?,
            replicas: reader.get_u8()?,
            storage_policy: StoragePolicy::decode(reader)?,
            features: FileFeature::decode(reader)?,
            blocks: Vec::<BlockMeta>::decode(reader)?,
            nlink: reader.get_u32()?,
            next_seq: reader.get_u32()?,
            target: Option::<String>::decode(reader)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{FileAllocMode, StorageState, StorageType, TtlAction, WorkerAddress};

    fn test_file(block_size: i64) -> InodeFile {
        let mut opts = CreateFileOpts::with_create(false);
        opts.block_size = block_size;
        InodeFile::with_opts(1, 0, opts)
    }

    /// Replaying `AddBlock` restores the block list only. The allocator must
    /// follow it up, and never move down (#1716).
    #[test]
    fn advance_next_seq_from_blocks_only_moves_up() {
        let mut leader = test_file(1 << 20);
        for _ in 0..3 {
            let id = leader.next_block_id().unwrap();
            leader.add_block(BlockMeta::with_pre(id, &[]));
        }

        let mut replayed = test_file(1 << 20);
        replayed.advance_next_seq_from_blocks();
        assert_eq!(replayed.next_seq, 0, "no blocks, nothing to advance");

        replayed.blocks = leader.blocks.clone();
        replayed.advance_next_seq_from_blocks();
        assert_eq!(replayed.next_seq, leader.next_seq);
        let next = replayed.next_block_id().unwrap();
        assert!(leader.blocks.iter().all(|b| b.id != next));

        // A shorter list (a block was released) must not lower the counter.
        let before = replayed.next_seq;
        replayed.blocks.truncate(1);
        replayed.advance_next_seq_from_blocks();
        assert_eq!(replayed.next_seq, before);
    }

    /// A truncate whose live block count would exceed `MAX_FILE_BLOCKS` must
    /// fail with EFBIG before allocating any block metadata: one `BlockMeta`
    /// per block is journaled as a single raft entry, and the oversized entry
    /// used to wedge the leader instead of returning an error.
    #[test]
    fn extend_rejects_more_blocks_than_max() {
        let block_size = 1 << 20;
        let mut file = test_file(block_size);
        let too_many = (MAX_FILE_BLOCKS + 1) * block_size;

        let err = file
            .resize(FileAllocOpts::with_truncate(too_many))
            .unwrap_err();

        assert!(matches!(err, FsError::InvalidFileSize(_)), "{err:?}");
        assert_eq!(file.len, 0);
        assert!(file.blocks.is_empty());
    }

    #[test]
    fn extend_rejects_size_above_max_file_size() {
        let mut file = test_file(128 << 20);

        let err = file
            .resize(FileAllocOpts::with_truncate(MAX_FILE_SIZE + 1))
            .unwrap_err();

        assert!(matches!(err, FsError::InvalidFileSize(_)), "{err:?}");
        assert_eq!(file.len, 0);
    }

    /// The guard must be off-by-one safe: exactly `MAX_FILE_BLOCKS` blocks pass.
    #[test]
    fn extend_accepts_exactly_max_blocks() {
        let block_size = 1 << 20;
        let mut file = test_file(block_size);
        let max_len = MAX_FILE_BLOCKS * block_size;

        file.resize(FileAllocOpts::with_truncate(max_len)).unwrap();

        assert_eq!(file.len, max_len);
        assert_eq!(file.blocks.len() as i64, MAX_FILE_BLOCKS);
    }

    /// Partially filled leading blocks consume logical length without consuming
    /// a full block slot, so the appended tail can exceed the cap even though
    /// `ceil(len / block_size)` equals it. The guard must count real records.
    #[test]
    fn extend_counts_partially_filled_blocks() {
        let block_size = 1 << 20;
        let mut file = test_file(block_size);
        for id in 0..2 {
            file.add_block(BlockMeta::with_alloc(id, FileAllocOpts::with_truncate(1)));
        }
        let target = MAX_FILE_BLOCKS * block_size;
        assert_eq!(
            file.blocks.len() as i64
                + file.appended_block_count(
                    target,
                    block_size,
                    file.last_block_start_off(),
                    file.blocks.len()
                ),
            MAX_FILE_BLOCKS + 1
        );

        let err = file
            .resize(FileAllocOpts::with_truncate(target))
            .unwrap_err();

        assert!(matches!(err, FsError::InvalidFileSize(_)), "{err:?}");
        assert_eq!(file.blocks.len(), 2);
        assert_eq!(file.len, 0);
    }

    #[test]
    fn extend_rejects_zero_block_size() {
        let mut file = test_file(0);

        let err = file.resize(FileAllocOpts::with_truncate(1)).unwrap_err();

        assert!(matches!(err, FsError::InvalidArgument(_)), "{err:?}");
    }

    #[test]
    fn extend_updates_tail_once_and_appends_blocks_in_order() {
        let mut file = test_file(4);
        file.resize(FileAllocOpts::with_alloc(10, FileAllocMode::DEFAULT))
            .unwrap();
        let original_ids = file.block_ids();

        file.resize(FileAllocOpts::with_alloc(15, FileAllocMode::DEFAULT))
            .unwrap();

        assert_eq!(file.len, 15);
        assert_eq!(
            file.blocks
                .iter()
                .map(|block| block.len)
                .collect::<Vec<_>>(),
            vec![4, 4, 4, 3]
        );
        assert_eq!(&file.block_ids()[..original_ids.len()], original_ids);
    }

    #[test]
    fn extend_does_not_force_alloc_opts_on_located_tail_block() {
        let mut file = test_file(8);
        file.resize(FileAllocOpts::with_truncate(3)).unwrap();
        assert!(file.blocks[0].alloc_opts.is_some());

        // Simulate a block that has already been written to workers.
        file.blocks[0].locs = Some(vec![BlockLocation::with_id(1)]);
        file.blocks[0].alloc_opts = None;

        file.resize(FileAllocOpts::with_truncate(5)).unwrap();

        assert_eq!(file.len, 5);
        assert_eq!(file.blocks[0].len, 5);
        assert!(
            file.blocks[0].alloc_opts.is_none(),
            "located tail must not get alloc_opts on sparse extend"
        );

        // Crossing into a new block still allocates the unplaced block with opts.
        file.resize(FileAllocOpts::with_truncate(12)).unwrap();
        assert_eq!(file.blocks.len(), 2);
        assert!(file.blocks[0].alloc_opts.is_none());
        assert_eq!(file.blocks[0].len, 8);
        assert!(file.blocks[1].alloc_opts.is_some());
        assert_eq!(file.blocks[1].len, 4);
    }

    #[test]
    fn extend_does_not_force_alloc_opts_on_committed_tail_block() {
        let mut file = test_file(8);
        file.resize(FileAllocOpts::with_truncate(3)).unwrap();
        assert!(file.blocks[0].alloc_opts.is_some());

        // Shape produced by BlockMeta::commit(): locs and alloc_opts cleared after
        // locations are persisted in the location store. Client resize() completes
        // pending writers first, so the common sparse-extend path sees this state.
        file.blocks[0].locs = None;
        file.blocks[0].alloc_opts = None;
        assert!(file.blocks[0].len > 0);

        file.resize(FileAllocOpts::with_truncate(5)).unwrap();

        assert_eq!(file.len, 5);
        assert_eq!(file.blocks[0].len, 5);
        assert!(
            file.blocks[0].alloc_opts.is_none(),
            "committed tail (locs=None, alloc_opts=None) must not regain alloc_opts"
        );

        // Crossing into a new block still allocates the unplaced block with opts.
        file.resize(FileAllocOpts::with_truncate(12)).unwrap();
        assert_eq!(file.blocks.len(), 2);
        assert!(file.blocks[0].alloc_opts.is_none());
        assert_eq!(file.blocks[0].len, 8);
        assert!(file.blocks[1].alloc_opts.is_some());
        assert_eq!(file.blocks[1].len, 4);
    }

    #[test]
    fn complete_advances_existing_independent_ctime_with_mtime() {
        let mut file = InodeFile::new(1, 1);
        file.features.x_attr.insert(
            INTERNAL_CTIME_XATTR.to_string(),
            2_i64.to_le_bytes().to_vec(),
        );

        file.complete(0, &[], "", true).unwrap();

        assert!(file.mtime > 2);
        assert_eq!(file.ctime(), file.mtime);
    }

    /// A rejected commit batch must leave the whole inode untouched: applying
    /// it one block at a time committed the earlier blocks before the
    /// out-of-range block failed, so the error left the inode inconsistent.
    #[test]
    fn complete_rejects_the_batch_before_touching_any_block() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };
        let mut file = test_file(8);
        for id in [10, 11] {
            file.blocks
                .push(BlockMeta::with_pre(id, std::slice::from_ref(&worker)));
        }
        let before_len = file.len;
        let before_mtime = file.mtime;

        let first = CommitBlock {
            block_id: 10,
            block_len: 4,
            locations: vec![],
        };
        let too_big = CommitBlock {
            block_id: 11,
            block_len: u32::MAX as i64 + 1,
            locations: vec![],
        };

        file.complete(12, &[first, too_big], "client", false)
            .expect_err("an out-of-range commit must reject the whole batch");

        assert_eq!(file.len, before_len);
        assert_eq!(file.mtime, before_mtime);
        for block in &file.blocks {
            assert_eq!(block.len, 0);
            assert!(block.locs.is_some(), "locs must survive a rejected batch");
            assert!(block.alloc_opts.is_none());
        }
    }

    /// A completion whose caller-supplied len does not match the committed
    /// blocks must be rejected without touching the inode: the mismatch was
    /// checked after the commit loop and the length advance, so the rejected
    /// call left an advanced len and committed blocks behind.
    #[test]
    fn complete_rejects_a_len_mismatch_before_touching_any_block() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };
        let mut file = test_file(8);
        let commit = CommitBlock {
            block_id: 10,
            block_len: 4,
            locations: vec![],
        };
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));
        file.complete(4, &[commit], "client", false).unwrap();
        assert_eq!(file.len, 4);

        let before_len = file.len;

        // A commit in the rejected batch must not be applied either: a
        // commit-before-validation regression would leave block.len == 5.
        let bad = CommitBlock {
            block_id: 10,
            block_len: 5,
            locations: vec![],
        };
        file.complete(6, &[bad], "client", false)
            .expect_err("a mismatched len must reject the completion");

        assert_eq!(file.len, before_len);
        assert_eq!(file.blocks[0].len, 4);
    }

    /// Duplicate block ids in one batch are folded to the max block_len, the
    /// same fold the apply loop performs, so a batch like [(10, 4), (10, 8)]
    /// is rejected or accepted against the length it will actually produce.
    #[test]
    fn complete_folds_duplicate_block_ids_to_the_max_len() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };
        let mut file = test_file(8);
        let commits = [
            CommitBlock {
                block_id: 10,
                block_len: 4,
                locations: vec![],
            },
            CommitBlock {
                block_id: 10,
                block_len: 8,
                locations: vec![],
            },
        ];
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));

        // The max fold makes the batch produce len 8, so claiming 4 is a
        // mismatch and must be rejected without committing either entry.
        file.complete(4, &commits, "client", false)
            .expect_err("the folded batch len exceeds the caller len");
        assert_eq!(file.len, 0);
        assert_eq!(file.blocks[0].len, 0);

        file.complete(8, &commits, "client", false).unwrap();
        assert_eq!(file.len, 8);
        assert_eq!(file.blocks[0].len, 8);
    }

    /// A release must only be applied when the resize it enables can be
    /// applied: a rejected request leaves the block list and the length
    /// untouched, so the block stays releasable for the client's retry.
    #[test]
    fn resize_releasing_keeps_the_tail_when_the_resize_is_rejected() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };
        let block_size = 1 << 20;
        let mut file = test_file(block_size);
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));

        // One block above the live block cap: cheap to reject because the
        // extension is validated before anything is allocated.
        let target = (MAX_FILE_BLOCKS + 1) * block_size;
        let err = file
            .resize_releasing(FileAllocOpts::with_truncate(target), 10)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidFileSize(_)), "{err:?}");
        assert_eq!(file.blocks.len(), 1, "the release must not be applied");
        assert!(file.is_releasable_tail(10));
        assert_eq!(file.len, 0);
    }

    /// The extension may only append block ids the u32 sequence can still
    /// name: a release applied before such an extension would be journaled
    /// with a block list the failed resize never produced.
    #[test]
    fn resize_releasing_keeps_the_tail_when_the_block_id_sequence_is_exhausted() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };
        let mut file = test_file(1 << 20);
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));
        // The sequence already handed out its last block id.
        file.next_seq = InodeId::SEQ_MASK as u32 + 1;

        let err = file
            .resize_releasing(FileAllocOpts::with_truncate(1 << 20), 10)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidFileSize(_)), "{err:?}");
        assert_eq!(file.blocks.len(), 1, "the release must not be applied");
        assert!(file.is_releasable_tail(10));
        assert_eq!(file.len, 0);

        // The last id the sequence can name is still usable: the same request
        // then applies both steps.
        file.next_seq = InodeId::SEQ_MASK as u32;
        let (del_blocks, released) = file
            .resize_releasing(FileAllocOpts::with_truncate(1 << 20), 10)
            .unwrap();
        assert!(del_blocks.is_empty());
        assert_eq!(released.map(|b| b.id), Some(10));
        assert_eq!(file.len, 1 << 20);
        assert_eq!(
            InodeId::get_seq(file.blocks[0].id),
            InodeId::SEQ_MASK,
            "the fresh block takes the last usable sequence"
        );
    }

    #[test]
    fn release_unwritten_block_only_drops_an_empty_pre_allocated_tail() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };

        // Empty pre-allocated tail: released.
        let mut file = test_file(8);
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));
        assert_eq!(file.release_unwritten_block(10).map(|b| b.id), Some(10));
        assert!(file.blocks.is_empty());

        // Unknown id, or a block that is not the tail: kept.
        let mut file = test_file(8);
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));
        file.blocks
            .push(BlockMeta::with_pre(11, std::slice::from_ref(&worker)));
        assert!(file.release_unwritten_block(99).is_none());
        assert!(file.release_unwritten_block(10).is_none());
        assert_eq!(file.block_ids(), vec![10, 11]);

        // Committed (non-empty, locs cleared by commit): kept.
        let mut file = test_file(8);
        let mut block = BlockMeta::with_pre(10, &[worker]);
        block.len = 4;
        block.locs = None;
        file.blocks.push(block);
        assert!(file.release_unwritten_block(10).is_none());

        // fallocate block: kept.
        let mut file = test_file(8);
        file.resize(FileAllocOpts::with_truncate(0)).unwrap();
        file.blocks
            .push(BlockMeta::with_alloc(12, FileAllocOpts::with_truncate(0)));
        assert!(file.release_unwritten_block(12).is_none());
    }

    /// A resize that carries the release must drop the untouched block before
    /// it extends, so the extension allocates a block the client can
    /// materialize instead of turning the released one into a hole no worker
    /// ever wrote.
    #[test]
    fn resize_allocates_a_fresh_block_after_releasing_the_pre_allocated_tail() {
        let worker = WorkerAddress {
            worker_id: 1,
            ..Default::default()
        };

        let mut file = test_file(8);
        file.blocks
            .push(BlockMeta::with_pre(10, std::slice::from_ref(&worker)));

        assert!(file.release_unwritten_block(10).is_some());
        file.resize(FileAllocOpts::with_truncate(16)).unwrap();

        assert_eq!(file.blocks.len(), 2, "16 bytes of block size 8");
        assert!(
            !file.block_ids().contains(&10),
            "the released block must not come back in the block list"
        );
        for block in &file.blocks {
            assert!(
                block.alloc_opts.is_some(),
                "every extended block must be a fresh allocation"
            );
            assert!(block.locs.is_none(), "a fresh allocation has no workers");
        }
    }

    #[test]
    fn inode_file_round_trips_all_fields() {
        let file = InodeFile {
            id: 101,
            parent_id: 7,
            file_type: FileType::Link,
            mtime: 1_000,
            atime: 2_000,
            len: 3_000_000,
            block_size: 4096,
            replicas: 2,
            storage_policy: StoragePolicy {
                storage_type: StorageType::SpdkDisk,
                ttl_ms: 600_000,
                ttl_action: TtlAction::Free,
                ufs_mtime: 1_234,
                state: StorageState::Both,
            },
            features: FileFeature {
                x_attr: HashMap::from([("user.k".to_string(), vec![9, 8, 7])]),
                file_write: Some(WriteFeature {
                    clients: std::collections::HashSet::from(["writer-1".to_string()]),
                }),
                acl: AclFeature {
                    owner: "owner".to_string(),
                    group: "group".to_string(),
                    mode: 0o755,
                },
            },
            blocks: vec![
                BlockMeta {
                    id: 900,
                    len: 4096,
                    replicas: 1,
                    locs: Some(vec![BlockLocation::new(11, StorageType::Ssd)]),
                    alloc_opts: None,
                },
                BlockMeta {
                    id: 901,
                    len: 0,
                    replicas: 0,
                    locs: None,
                    alloc_opts: Some(FileAllocOpts {
                        truncate: false,
                        off: 0,
                        len: 8192,
                        mode: FileAllocMode::KEEP_SIZE,
                    }),
                },
            ],
            nlink: 3,
            next_seq: 42,
            target: Some("ufs://bucket/key".to_string()),
        };

        let mut writer = Writer::new(1).unwrap();
        file.encode(&mut writer).unwrap();
        let bytes = writer.into_inner();
        let mut reader = Reader::new(&bytes, 1).unwrap();
        let decoded = InodeFile::decode(&mut reader).unwrap();
        assert!(reader.is_empty());

        assert_eq!(decoded.id, file.id);
        assert_eq!(decoded.parent_id, file.parent_id);
        assert_eq!(decoded.file_type, file.file_type);
        assert_eq!(decoded.mtime, file.mtime);
        assert_eq!(decoded.atime, file.atime);
        assert_eq!(decoded.len, file.len);
        assert_eq!(decoded.block_size, file.block_size);
        assert_eq!(decoded.replicas, file.replicas);
        assert_eq!(decoded.storage_policy, file.storage_policy);
        assert_eq!(decoded.features.x_attr, file.features.x_attr);
        assert_eq!(
            decoded.features.file_write.as_ref().map(|w| &w.clients),
            file.features.file_write.as_ref().map(|w| &w.clients)
        );
        assert_eq!(decoded.features.acl.owner, file.features.acl.owner);
        assert_eq!(decoded.features.acl.group, file.features.acl.group);
        assert_eq!(decoded.features.acl.mode, file.features.acl.mode);
        assert_eq!(decoded.nlink, file.nlink);
        assert_eq!(decoded.next_seq, file.next_seq);
        assert_eq!(decoded.target, file.target);

        assert_eq!(decoded.blocks.len(), 2);
        assert_eq!(decoded.blocks[0].id, 900);
        assert_eq!(decoded.blocks[0].len, 4096);
        assert_eq!(decoded.blocks[0].replicas, 1);
        let locs = decoded.blocks[0].locs.as_ref().expect("locs");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].worker_id, 11);
        assert_eq!(locs[0].storage_type, StorageType::Ssd);
        assert!(decoded.blocks[0].alloc_opts.is_none());

        assert_eq!(decoded.blocks[1].id, 901);
        assert_eq!(decoded.blocks[1].len, 0);
        assert_eq!(decoded.blocks[1].replicas, 0);
        assert!(decoded.blocks[1].locs.is_none());
        let opts = decoded.blocks[1].alloc_opts.as_ref().expect("alloc_opts");
        assert!(!opts.truncate);
        assert_eq!(opts.off, 0);
        assert_eq!(opts.len, 8192);
        assert_eq!(opts.mode, FileAllocMode::KEEP_SIZE);
    }
}
