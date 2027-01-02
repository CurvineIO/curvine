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

use crate::master::fs::DeleteResult;
use crate::master::meta::inode::ttl::TtlBucketList;
use crate::master::meta::inode::{Inode, InodeFile, InodePath, InodePtr, InodeView, ROOT_INODE_ID};
use crate::master::meta::store::{ClientOwnerIndex, InodeWriteBatch, RocksInodeStore};
use crate::master::meta::{FileSystemStats, FsDir, LockMeta};
use crate::master::Master;
use crate::master::MetadataCodec;
use curvine_core_error::{err_box, try_err, try_option, CommonResult};
use curvine_model::{BlockLocation, CommitBlock, FileLock, FileStatus, MountInfo};
use curvine_rocksdb::{DBConf, DBEngine, RocksUtils};
use curvine_runtime::common::{FileUtils, TimeSpent, Utils};
use log::{info, warn};
use std::collections::{HashMap, HashSet, LinkedList, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Private helper structs for bulk-load snapshot restore (Issue #964)
// ---------------------------------------------------------------------------

/// Bulk-loaded metadata from RocksDB, used as input for in-memory tree assembly.
struct SnapshotData {
    /// parent_id -> list of (child_name, child_id) edges, in name order
    edges: HashMap<i64, Vec<(String, i64)>>,
    /// Directories, decoded whole: they become nodes of the tree.
    dirs: HashMap<i64, InodeView>,
    /// Files sorted by id, reduced to what assembling the tree needs.
    files: Vec<(i64, FileSlot)>,
    /// Derived client ownership hints collected during the scan.
    writer_owners: Vec<(String, i64)>,
    lock_owners: Vec<(String, i64)>,
}

/// What one inode-range scan produced: its directories, files, and writer hints.
type InodeRangePart = (
    Vec<(i64, InodeView)>,
    Vec<(i64, FileSlot)>,
    Vec<(String, i64)>,
);
/// All directories by id, all files sorted by id, and all writer hints.
type LoadedInodes = (
    HashMap<i64, InodeView>,
    Vec<(i64, FileSlot)>,
    Vec<(String, i64)>,
);

/// Upper bound on restore scan threads.
const RESTORE_MAX_THREADS: usize = 16;
/// Id spans below this are scanned by one thread.
const RESTORE_MIN_SPLIT_SPAN: i64 = 65_536;
/// Files indexed in the TTL buckets per lock acquisition during a restore.
const RESTORE_TTL_BATCH: usize = 65_536;

/// What assembling the tree needs from a file inode.
#[derive(Debug, Clone, Copy)]
struct FileSlot {
    ttl: FileTtl,
    /// Set by the first edge that reaches the file; later edges are hard links.
    linked: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileTtl {
    Never,
    ExpiresAt(i64),
    /// The storage policy could not be read.
    Unreadable,
}

impl FileTtl {
    fn of(inode: &InodeView) -> Self {
        match inode.expiration_ms() {
            Ok(Some(ms)) => FileTtl::ExpiresAt(ms),
            Ok(None) => FileTtl::Never,
            Err(_) => FileTtl::Unreadable,
        }
    }
}

/// Lightweight phase-timing / counter collector for create_tree restore.
struct RestoreTimer {
    phases: Vec<(&'static str, u64)>,
    edge_count: usize,
    inode_count: usize,
    orphaned_count: usize,
    repair_count: usize,
    file_count: i64,
    dir_count: i64,
    last_mark: std::time::Instant,
}

impl RestoreTimer {
    fn new() -> Self {
        Self {
            phases: Vec::new(),
            edge_count: 0,
            inode_count: 0,
            orphaned_count: 0,
            repair_count: 0,
            file_count: 0,
            dir_count: 0,
            last_mark: std::time::Instant::now(),
        }
    }

    fn mark(&mut self, name: &'static str) {
        let elapsed = self.last_mark.elapsed().as_millis() as u64;
        self.phases.push((name, elapsed));
        self.last_mark = std::time::Instant::now();
    }

    fn log_summary(&self) {
        let phase_str: Vec<String> = self
            .phases
            .iter()
            .map(|(name, ms)| format!("{}={}ms", name, ms))
            .collect();
        info!(
            "create_tree: edges={}, inodes={}, orphaned={}, repairs={}, files={}, dirs={}, phases=[{}]",
            self.edge_count,
            self.inode_count,
            self.orphaned_count,
            self.repair_count,
            self.file_count,
            self.dir_count,
            phase_str.join(", "),
        );
    }
}

/// One namespace entry removed by [`InodeStore::apply_purge`].
pub struct PurgeItem {
    /// Parent directory metadata with the batch's mtime/nlink updates applied.
    /// Directory edges live in their own column family, so children are absent.
    pub parent: InodeView,
    /// The removed dentry: a directory's metadata, or the id of the file inode
    /// released by a file or `FileEntry` dentry.
    pub target: PurgeTarget,
    pub name: String,
}

/// What a client owns on an inode, as recorded in the ownership index (#1880).
///
/// The index is derived state: it is rebuilt from the inode/lock records if it is
/// ever lost, and every entry is verified against the inode before it is acted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OwnerKind {
    /// A lock in the per-inode lock table (session-owned owners only).
    Lock,
    /// A writer marker inside the inode (`WriteFeature`).
    Writer,
}

pub enum PurgeTarget {
    Dir(InodeView),
    File(i64),
}

// Currently, only RockSDB is supported.
// Note: InodeStore is intentionally NOT Clone.
// Cloning InodeStore increases Arc<RocksInodeStore> refcount, which prevents
// the RocksDB lock from being released during Raft snapshot restore.
// If you need to share InodeStore, use Arc<InodeStore> or access it via FsDir.
pub struct InodeStore {
    pub(crate) store: Arc<RocksInodeStore>,
    pub(crate) fs_stats: Arc<FileSystemStats>,
    ttl_bucket_list: Arc<TtlBucketList>,
    client_owners: ClientOwnerIndex,
}

impl InodeStore {
    const META_REBUILD_MARKER: &'static str = "metadata-rebuild-in-progress";

    pub fn new(store: RocksInodeStore, ttl_bucket_list: Arc<TtlBucketList>) -> CommonResult<Self> {
        Ok(InodeStore {
            store: Arc::new(store),
            fs_stats: Arc::new(FileSystemStats::new()?),
            ttl_bucket_list,
            client_owners: ClientOwnerIndex::new(),
        })
    }

    pub fn get_ttl_bucket_list(&self) -> Arc<TtlBucketList> {
        self.ttl_bucket_list.clone()
    }

    /// Record one ownership hint. The inode writer markers and lock table are
    /// the source of truth; this is only used by focused tests.
    #[cfg(test)]
    pub fn add_client_owner(&self, client_id: &str, kind: OwnerKind, ino: i64) -> CommonResult<()> {
        self.client_owners.add(client_id, kind, ino);
        Ok(())
    }

    /// Ownership hints held by `client_id`, for the session reaper (#1884).
    pub fn get_client_owners(&self, client_id: &str) -> CommonResult<Vec<(OwnerKind, i64)>> {
        Ok(self.client_owners.get_client_owners(client_id))
    }

    /// At most `limit` hints of `client_id`, optionally of one `kind` (#1884).
    pub fn get_client_owners_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> CommonResult<Vec<(OwnerKind, i64)>> {
        Ok(self
            .client_owners
            .get_client_owners_limited(client_id, kind, limit))
    }

    /// At most `limit` highest-inode hints of `client_id`, optionally of one
    /// `kind`, for the reaper's O(1) tail removals.
    pub fn get_client_owners_tail_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> CommonResult<Vec<(OwnerKind, i64)>> {
        Ok(self
            .client_owners
            .get_client_owners_tail_limited(client_id, kind, limit))
    }

    /// Resumable scan over the lock hints of every client (#1884).
    #[allow(clippy::type_complexity)]
    pub fn scan_lock_owners(
        &self,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> CommonResult<(Vec<(String, i64, Vec<u8>)>, Option<Vec<u8>>)> {
        self.client_owners.scan_lock_owners(cursor, limit)
    }

    /// Drop one ownership hint. The reaper calls this after acting on a hint, and
    /// also when the hint turned out to be stale (inode or ownership already
    /// gone), which is what keeps stale hints from accumulating.
    pub fn remove_client_owner(
        &self,
        client_id: &str,
        kind: OwnerKind,
        ino: i64,
    ) -> CommonResult<()> {
        self.client_owners.remove(client_id, kind, ino);
        Ok(())
    }

    pub fn apply_add(&self, parent: &InodeView, child: &InodeView) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.write_inode(child)?;
        batch.write_inode(parent)?;
        batch.add_child(parent.id(), child.name(), child.id())?;

        batch.commit()?;

        // A freshly allocated inode has no stored predecessor, so every writer
        // marker it carries is new (#1880).
        if let InodeView::File(file) = child {
            if let Some(write) = file.write_feature() {
                for client in &write.clients {
                    self.client_owners
                        .add(client, OwnerKind::Writer, child.id());
                }
            }
        }

        self.ttl_bucket_list.add(child);

        match child {
            InodeView::File(_) => self.fs_stats.increment_file_count(),
            InodeView::Dir(d) => {
                // Don't count root directory
                if d.id != ROOT_INODE_ID {
                    self.fs_stats.increment_dir_count();
                }
            }
            InodeView::FileEntry(..) => self.fs_stats.increment_file_count(),
        }

        Ok(())
    }

    /// Removes a bounded batch of namespace entries with a single store commit.
    ///
    /// Directories are removed as empty inodes only: descendants are never
    /// walked, so the caller must ensure every listed directory is empty once
    /// the earlier paths of the batch are gone. In-memory indexes (TTL buckets
    /// and file counts) and the returned block lists are published only after
    /// the batch commits, so a failed commit applies nothing instead of leaving
    /// paths durable without their reclamation results.
    pub fn apply_purge(&self, items: Vec<PurgeItem>, ctime: i64) -> CommonResult<DeleteResult> {
        let mut batch = self.store.new_batch();
        // Multiple names (hard links) of one inode may appear in a batch; the
        // cache makes each decrement see the staged value instead of re-reading
        // the pre-batch nlink from the store. `None` marks an inode deleted by
        // an earlier item.
        let mut staged: HashMap<i64, Option<InodeView>> = HashMap::new();
        let mut ttl_removals = Vec::new();
        let mut owner_removals = Vec::new();
        let mut del_res = DeleteResult::new();
        let mut deleted_files = 0i64;
        let mut deleted_dirs = 0i64;

        for item in items {
            let PurgeItem {
                parent,
                target,
                name,
            } = item;

            batch.write_inode(&parent)?;
            batch.delete_child(parent.id(), &name)?;

            match target {
                PurgeTarget::Dir(dir) => {
                    batch.delete_inode(dir.id())?;
                    if dir.id() != ROOT_INODE_ID {
                        deleted_dirs += 1;
                    }
                    ttl_removals.push(dir);
                }
                PurgeTarget::File(inode_id) => {
                    let res = self.stage_decrement_nlink(
                        inode_id,
                        ctime,
                        &mut batch,
                        &mut staged,
                        &mut ttl_removals,
                        &mut owner_removals,
                    )?;
                    del_res.inodes += res.inodes;
                    del_res.bytes += res.bytes;
                    del_res.blocks.extend(res.blocks);
                    deleted_files += 1;
                }
            }
        }

        batch.commit()?;
        self.client_owners.remove_writers(&owner_removals);

        for inode in &ttl_removals {
            self.ttl_bucket_list.remove(inode);
        }
        if deleted_files > 0 {
            self.fs_stats.add_file_count(-deleted_files);
        }
        if deleted_dirs > 0 {
            self.fs_stats.add_dir_count(-deleted_dirs);
        }

        Ok(del_res)
    }

    pub fn apply_delete(
        &self,
        parent: &InodeView,
        del: &InodeView,
        del_name: &str,
        ctime: i64,
    ) -> CommonResult<DeleteResult> {
        let mut batch = self.store.new_batch();
        batch.write_inode(parent)?;

        let mut stack = LinkedList::new();
        // The caller keeps the namespace stable until this batch commits.
        // Borrow nodes while walking instead of repeatedly cloning subtrees.
        stack.push_back((parent.id(), del_name, del));
        let mut del_res = DeleteResult::new();
        let mut owner_removals = Vec::new();
        let mut deleted_files = 0i64;
        let mut deleted_dirs = 0i64;

        while let Some((parent_id, edge_name, inode)) = stack.pop_front() {
            // Delete inode edges
            batch.delete_child(parent_id, edge_name)?;

            match inode {
                InodeView::Dir(dir) => {
                    batch.delete_inode(inode.id())?;
                    self.ttl_bucket_list.remove(inode);

                    // Don't count root directory
                    if dir.id != ROOT_INODE_ID {
                        deleted_dirs += 1;
                    }
                    for item in dir.children_iter() {
                        stack.push_back((inode.id(), item.name(), item))
                    }
                }

                _ => {
                    deleted_files += 1;
                    let res = self.decrement_inode_nlink(
                        inode.id(),
                        ctime,
                        &mut batch,
                        &mut owner_removals,
                    )?;
                    del_res.inodes += res.inodes;
                    del_res.bytes += res.bytes;
                    del_res.blocks.extend(res.blocks);
                }
            }
        }

        batch.commit()?;
        self.client_owners.remove_writers(&owner_removals);

        if deleted_files > 0 {
            self.fs_stats.add_file_count(-deleted_files);
        }
        if deleted_dirs > 0 {
            self.fs_stats.add_dir_count(-deleted_dirs);
        }

        Ok(del_res)
    }

    /// Refresh TTL bucket entries for a batch of persisted inodes. Single-inode
    /// updates stay allocation-free; multi-inode batches acquire the TTL index
    /// lock once.
    fn refresh_ttl_inodes(&self, inodes: &[InodeView]) {
        if inodes.is_empty() {
            return;
        }
        if inodes.len() == 1 {
            self.ttl_bucket_list.add(&inodes[0]);
            return;
        }
        let mut updates = Vec::with_capacity(inodes.len());
        for inode in inodes {
            if inode.is_file_entry() {
                self.ttl_bucket_list.add(inode);
                continue;
            }
            match inode.expiration_ms() {
                Ok(expiration_ms) => updates.push((inode.id(), expiration_ms)),
                Err(_) => self.ttl_bucket_list.add(inode),
            }
        }
        self.ttl_bucket_list.add_expirations(updates);
    }

    pub fn apply_free(&self, inodes: Vec<InodeView>) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        for inode in &inodes {
            batch.write_inode(inode)?;
        }
        batch.commit()?;
        // A released `Free` file no longer owes TTL work, and a deferred free
        // may now be worth retrying: let the index re-read the expiration.
        self.refresh_ttl_inodes(&inodes);
        Ok(())
    }

    pub fn apply_cache_invalidations(&self, inodes: Vec<InodeView>) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        for inode in &inodes {
            batch.write_inode(inode)?;
        }
        batch.commit()?;
        // A failed or re-opened invalidation changes what the TTL scan may
        // retry, so the index must not keep the pre-write entry.
        self.refresh_ttl_inodes(&inodes);
        Ok(())
    }

    pub fn apply_rename(
        &self,
        src_parent: &InodeView,
        src_inode: &InodeView,
        src_name: &str,
        dst_parent: &InodeView,
        dst_inode: &InodeView,
    ) -> CommonResult<()> {
        if src_inode.id() != dst_inode.id() {
            return err_box!(
                "rename inode id mismatch: source id {}, destination id {}",
                src_inode.id(),
                dst_inode.id()
            );
        }

        let mut batch = self.store.new_batch();

        // The edge name is the namespace key. The inode name is duplicated metadata
        // and may lag behind after older bugs or checkpoint restore.
        batch.delete_child(src_parent.id(), src_name)?;

        // Add new node.
        batch.write_inode(dst_inode)?;
        batch.add_child(dst_parent.id(), dst_inode.name(), dst_inode.id())?;

        // Update the modification time of the previous node.
        batch.write_inode(src_parent)?;
        batch.write_inode(dst_parent)?;

        batch.commit()?;

        // Moving a name into or out of trash changes whether the inode owes
        // TTL cleanup at all, so the live index has to follow the move.
        if src_inode.is_trash_entry() != dst_inode.is_trash_entry() {
            self.ttl_bucket_list.add(dst_inode);
        }

        Ok(())
    }

    pub fn apply_exchange(
        &self,
        src_parent: &InodeView,
        src_name: &str,
        dst_parent: &InodeView,
        dst_name: &str,
        at_src: &InodeView,
        at_dst: &InodeView,
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.delete_child(src_parent.id(), src_name)?;
        batch.delete_child(dst_parent.id(), dst_name)?;
        batch.write_inode(at_src)?;
        batch.write_inode(at_dst)?;
        batch.add_child(src_parent.id(), at_src.name(), at_src.id())?;
        batch.add_child(dst_parent.id(), at_dst.name(), at_dst.id())?;
        batch.write_inode(src_parent)?;
        batch.write_inode(dst_parent)?;

        batch.commit()?;

        Ok(())
    }

    pub fn apply_new_block(
        &self,
        file: &InodeView,
        commit_blocks: &[CommitBlock],
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.write_inode(file)?;
        for commit in commit_blocks {
            for item in &commit.locations {
                batch.add_location(commit.block_id, item)?;
            }
        }

        batch.commit()
    }

    pub fn apply_complete_file(
        &self,
        file: &InodeView,
        writers_before: &[String],
        commit_blocks: &[CommitBlock],
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.write_inode(file)?;
        for commit in commit_blocks {
            for item in &commit.locations {
                batch.add_location(commit.block_id, item)?;
            }
        }

        batch.commit()?;
        self.sync_file_writer_owners(file, writers_before);

        // Refresh TTL index in case set_attr_opts changed ttl_ms/ttl_action or
        // file.complete() advanced mtime (TTL expiration = mtime + ttl_ms).
        self.ttl_bucket_list.add(file);

        Ok(())
    }

    pub fn apply_overwrite_file(
        &self,
        file: &InodeView,
        writers_before: &[String],
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        batch.write_inode(file)?;
        batch.commit()?;
        self.sync_file_writer_owners(file, writers_before);
        Ok(())
    }

    pub fn apply_reopen_file(
        &self,
        file: &InodeView,
        writers_before: &[String],
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        batch.write_inode(file)?;
        batch.commit()?;
        self.sync_file_writer_owners(file, writers_before);
        Ok(())
    }

    fn sync_file_writer_owners(&self, file: &InodeView, writers_before: &[String]) {
        let writers_after = file.writer_clients();
        self.client_owners
            .sync_writers(file.id(), writers_before, &writers_after);
    }

    pub fn apply_set_attr(&self, inodes: Vec<InodeView>) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        for inode in &inodes {
            batch.write_inode(inode)?;
        }
        batch.commit()?;

        // The whole batch was written; refresh once instead of taking the TTL
        // index lock per inode.
        self.refresh_ttl_inodes(&inodes);
        Ok(())
    }

    /// Persists a symlink inode and its directory edge under `parent`.
    /// `is_add`: create a new symlink dentry (adds a directory entry); bump live file count.
    /// `!is_add`: update an existing symlink dentry in place; file count unchanged.
    pub fn apply_symlink(
        &self,
        parent: &InodeView,
        new_inode: &InodeView,
        is_add: bool,
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.write_inode(parent)?;
        batch.write_inode(new_inode)?;
        batch.add_child(parent.id(), new_inode.name(), new_inode.id())?;

        batch.commit()?;

        if is_add {
            self.fs_stats.increment_file_count();
        }

        Ok(())
    }

    pub fn apply_link(
        &self,
        parent: &InodeView,
        new_entry: &InodeView,
        original_inode_id: i64,
        ctime: i64,
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();

        batch.write_inode(parent)?;

        //link is a edge, link to same inode
        batch.add_child(parent.id(), new_entry.name(), original_inode_id)?;

        // Increment nlink count of the original inode (in the same batch for atomicity)
        self.increment_inode_nlink(original_inode_id, ctime, &mut batch)?;

        batch.commit()?;

        self.fs_stats.increment_file_count();

        Ok(())
    }

    fn increment_inode_nlink(
        &self,
        inode_id: i64,
        ctime: i64,
        batch: &mut InodeWriteBatch<'_>,
    ) -> CommonResult<()> {
        if let Some(mut inode_view) = self.get_inode(inode_id, None)? {
            match &mut inode_view {
                InodeView::File(_) => {
                    inode_view.incr_nlink(ctime);
                    batch.write_inode(&inode_view)?;
                }
                _ => {
                    return err_box!("Cannot increment nlink for non-file inode {}", inode_id);
                }
            }
        } else {
            return err_box!("Inode {} not found when incrementing nlink", inode_id);
        }
        Ok(())
    }

    pub fn apply_unlink(
        &self,
        parent: &InodeView,
        child: &InodeView,
        child_name: &str,
        ctime: i64,
    ) -> CommonResult<DeleteResult> {
        let mut batch = self.store.new_batch();

        // Write the updated parent directory (child will be removed by the caller)
        batch.write_inode(parent)?;

        // Remove the child from the parent's children list
        batch.delete_child(parent.id(), child_name)?;

        // Decrement nlink count of the file being unlinked.
        // If nlink reaches 0 the inode is also deleted and del_res.blocks will be populated.
        let mut owner_removals = Vec::new();
        let del_res = if let InodeView::File(_) = child {
            self.decrement_inode_nlink(child.id(), ctime, &mut batch, &mut owner_removals)?
        } else {
            DeleteResult::new()
        };

        batch.commit()?;
        self.client_owners.remove_writers(&owner_removals);

        self.fs_stats.decrement_file_count();

        Ok(del_res)
    }

    pub fn apply_unlink_file_entry(
        &self,
        parent: &InodeView,
        child: &InodeView,
        child_name: &str,
        inode_id: i64,
        ctime: i64,
    ) -> CommonResult<DeleteResult> {
        if child.id() != inode_id {
            return err_box!(
                "unlink FileEntry->inode id mismatch: entry references inode id {}, caller passed inode id {}",
                child.id(),
                inode_id
            );
        }

        let mut batch = self.store.new_batch();

        // Write the updated parent directory
        batch.write_inode(parent)?;

        // Remove the FileEntry from the parent's children list
        batch.delete_child(parent.id(), child_name)?;

        // Decrement nlink count of the original inode.
        // If nlink reaches 0 the inode is also deleted and del_res.blocks will be populated.
        let mut owner_removals = Vec::new();
        let del_res =
            self.decrement_inode_nlink(inode_id, ctime, &mut batch, &mut owner_removals)?;

        batch.commit()?;
        self.client_owners.remove_writers(&owner_removals);

        self.fs_stats.decrement_file_count();

        Ok(del_res)
    }

    // Helper method to decrement nlink count of an inode
    fn decrement_inode_nlink(
        &self,
        inode_id: i64,
        ctime: i64,
        batch: &mut InodeWriteBatch<'_>,
        owner_removals: &mut Vec<(String, i64)>,
    ) -> CommonResult<DeleteResult> {
        let mut staged = HashMap::new();
        let mut ttl_removals = Vec::new();
        let del_res = self.stage_decrement_nlink(
            inode_id,
            ctime,
            batch,
            &mut staged,
            &mut ttl_removals,
            owner_removals,
        )?;

        for inode in &ttl_removals {
            self.ttl_bucket_list.remove(inode);
        }
        Ok(del_res)
    }

    // Stages one nlink decrement, reading through `staged` so repeated names of
    // the same inode inside a purge batch accumulate instead of resetting.
    #[allow(clippy::too_many_arguments)]
    fn stage_decrement_nlink(
        &self,
        inode_id: i64,
        ctime: i64,
        batch: &mut InodeWriteBatch<'_>,
        staged: &mut HashMap<i64, Option<InodeView>>,
        ttl_removals: &mut Vec<InodeView>,
        owner_removals: &mut Vec<(String, i64)>,
    ) -> CommonResult<DeleteResult> {
        let mut del_res = DeleteResult::new();
        let mut inode_view = match staged.remove(&inode_id) {
            Some(Some(inode)) => inode,
            Some(None) => return err_box!("Inode {} not found when decrementing nlink", inode_id),
            None => match self.get_inode(inode_id, None)? {
                Some(inode) => inode,
                None => return err_box!("Inode {} not found when decrementing nlink", inode_id),
            },
        };

        let last_link = match &mut inode_view {
            InodeView::File(f) => {
                if f.decrement_nlink(ctime) == 0 {
                    // Collect block info
                    let locs = f.get_release_locs(self)?;
                    del_res.inodes = 1;
                    del_res.bytes = u64::try_from(f.get_locs_bytes(&locs)).unwrap_or(0);
                    del_res.blocks.extend(locs);
                    true
                } else {
                    false
                }
            }
            _ => {
                return err_box!("Cannot decrement nlink for non-file inode {}", inode_id);
            }
        };

        if last_link {
            // The inode is about to disappear, so no client can own writer state
            // on it any more. Applied to the index only after the batch commits,
            // which also covers recursive delete and purge (#1880).
            if let InodeView::File(file) = &inode_view {
                if let Some(write) = file.write_feature() {
                    for client in &write.clients {
                        owner_removals.push((client.clone(), inode_id));
                    }
                }
            }
            batch.delete_inode(inode_id)?;
            ttl_removals.push(inode_view);
            staged.insert(inode_id, None);
        } else {
            // Write the updated inode back to storage
            batch.write_inode(&inode_view)?;
            staged.insert(inode_id, Some(inode_view));
        }

        Ok(del_res)
    }

    pub fn create_blank_tree(&self) -> CommonResult<(i64, InodeView)> {
        let root = FsDir::create_root();
        self.fs_stats.set_counts(0, 0);
        Ok((ROOT_INODE_ID, root))
    }

    // Restore to a directory tree from rocksdb.
    //
    // Two-phase bulk-load approach (Issue #964):
    //   Phase 1: Scan the `edges` column family into a parent -> children map,
    //            and the `inodes` column family in parallel id ranges. Only
    //            directories are kept whole; each file is reduced to its TTL as
    //            soon as it is decoded, because the tree keeps just a name and
    //            an id per file. Holding every decoded file at once used to set
    //            the restore's peak memory.
    //   Phase 2: Assemble the in-memory directory tree breadth first. Each
    //            directory's children are built in one pass from its edges,
    //            which arrive sorted by name, with the same repair logic as the
    //            previous per-inode-lookup implementation.
    pub fn create_tree(&self) -> CommonResult<(i64, InodeView)> {
        let mut timer = RestoreTimer::new();

        let data = self.load_snapshot_data(&mut timer)?;
        let (mut last_inode_id, root) = self.build_tree_from_data(data, &mut timer)?;

        // The live tree may sit far below the historical max inode id after TTL
        // deletes; the checkpoint-persisted watermark keeps the allocator
        // monotonic across restarts (#2064).
        if let Some(watermark) = self.store.get_last_inode_id()? {
            if watermark > last_inode_id {
                log::info!(
                    "create_tree: allocator watermark {} exceeds live max inode id {}",
                    watermark,
                    last_inode_id
                );
                last_inode_id = watermark;
            }
        }

        self.fs_stats.set_counts(timer.file_count, timer.dir_count);
        timer.log_summary();

        Ok((last_inode_id, root))
    }

    /// Phase 1: Bulk-load all edges and inodes from RocksDB into memory.
    fn load_snapshot_data(&self, timer: &mut RestoreTimer) -> CommonResult<SnapshotData> {
        // --- 1a. Scan edges CF → group by parent_id, in name order ---
        let mut edges: HashMap<i64, Vec<(String, i64)>> = HashMap::new();
        let edges_iter = self.store.bulk_scan_edges()?;
        for item in edges_iter {
            let (key, value) = try_err!(item);
            let (parent_id, child_name) = RocksUtils::i64_str_from_bytes(&key)?;
            let child_id = RocksUtils::i64_from_bytes(&value)?;
            edges
                .entry(parent_id)
                .or_default()
                .push((child_name.to_string(), child_id));
            timer.edge_count += 1;
        }
        timer.mark("scan_edges");

        // --- 1b. Scan and decode inodes CF in parallel id ranges ---
        let (dirs, files, writer_owners) = self.load_inodes()?;
        timer.inode_count = dirs.len() + files.len();
        timer.mark("scan_inodes");

        let mut lock_owners = Vec::new();
        self.store.scan_locks(|ino, meta| {
            let (plock, flock) = meta.locks();
            for lock in plock.values().flatten().chain(flock.values()) {
                if lock.session_owned {
                    lock_owners.push((lock.client_id.clone(), ino));
                }
            }
        })?;

        Ok(SnapshotData {
            edges,
            dirs,
            files,
            writer_owners,
            lock_owners,
        })
    }

    /// Reads the inodes column family with one thread per id range. Ranges are
    /// disjoint and ordered, so concatenating their files keeps them sorted by
    /// id for the binary search in the tree build. A negative id breaks that:
    /// keys are big-endian, so it scans after every positive id.
    fn load_inodes(&self) -> CommonResult<LoadedInodes> {
        let Some((first, last)) = self.store.inode_id_bounds()? else {
            return Ok((HashMap::new(), Vec::new(), Vec::new()));
        };
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(RESTORE_MAX_THREADS);
        let ranges = Self::split_id_range(first, last, threads);

        let store = &self.store;
        let parts = std::thread::scope(|s| -> CommonResult<Vec<InodeRangePart>> {
            let handles: Vec<_> = ranges
                .into_iter()
                .map(|range| s.spawn(move || Self::scan_inode_range(store, range)))
                .collect();
            let mut parts = Vec::with_capacity(handles.len());
            for handle in handles {
                match handle.join() {
                    Ok(part) => parts.push(part?),
                    Err(_) => return err_box!("thread panicked during inode scan"),
                }
            }
            Ok(parts)
        })?;

        let dir_count = parts.iter().map(|(d, _, _)| d.len()).sum();
        let file_count = parts.iter().map(|(_, f, _)| f.len()).sum();
        let owner_count = parts.iter().map(|(_, _, o)| o.len()).sum();
        let mut dirs = HashMap::with_capacity(dir_count);
        let mut files = Vec::with_capacity(file_count);
        let mut writer_owners = Vec::with_capacity(owner_count);
        for (part_dirs, part_files, part_owners) in parts {
            dirs.extend(part_dirs);
            files.extend(part_files);
            writer_owners.extend(part_owners);
        }
        if !files.is_sorted_by_key(|(id, _)| *id) {
            files.sort_unstable_by_key(|(id, _)| *id);
        }
        Ok((dirs, files, writer_owners))
    }

    /// Splits the ids `first..=last` into up to `parts` ordered ranges
    /// `[start, end)`; the last one is open. Falls back to one full scan when
    /// the key order is not the numeric order (a negative id sorts after the
    /// positive ones) or the range is too small to be worth splitting.
    fn split_id_range(first: i64, last: i64, parts: usize) -> Vec<Option<(i64, Option<i64>)>> {
        let span = last.saturating_sub(first);
        if parts <= 1 || first < 0 || last < first || span < RESTORE_MIN_SPLIT_SPAN {
            return vec![None];
        }
        let step = span / parts as i64 + 1;
        (0..parts as i64)
            .map(|k| {
                let start = first + k * step;
                let end = start + step;
                Some((start, (end <= last).then_some(end)))
            })
            .take_while(|range| range.is_some_and(|(start, _)| start <= last))
            .collect()
    }

    /// Decodes one id range (`None`: the whole column family). Directories are
    /// kept whole; files are reduced to their TTL right away.
    fn scan_inode_range(
        store: &RocksInodeStore,
        range: Option<(i64, Option<i64>)>,
    ) -> CommonResult<InodeRangePart> {
        let iter = match range {
            Some((start, end)) => store.bulk_scan_inodes_range(start, end)?,
            None => store.bulk_scan_inodes()?,
        };
        let mut dirs = Vec::new();
        let mut files = Vec::new();
        let mut writer_owners = Vec::new();
        for item in iter {
            let (key, value) = try_err!(item);
            let id = RocksUtils::i64_from_bytes(&key)?;
            let inode: InodeView = MetadataCodec::decode(&value)?;
            if inode.is_dir() {
                dirs.push((id, inode));
            } else {
                if let InodeView::File(file) = &inode {
                    if let Some(write) = file.write_feature() {
                        for client in &write.clients {
                            writer_owners.push((client.clone(), id));
                        }
                    }
                }
                let slot = FileSlot {
                    ttl: FileTtl::of(&inode),
                    linked: false,
                };
                files.push((id, slot));
            }
        }
        Ok((dirs, files, writer_owners))
    }

    /// For every directory inode that more than one edge points at, pick the
    /// single `(parent_id, name)` edge to keep; the others are dropped by the
    /// restore. A directory cannot have several parents, so which edge survives
    /// decides which path the directory is reachable under.
    ///
    /// The keeper is the edge the directory's own inode record names (same
    /// parent and name), because a rename rewrites that record together with
    /// its edge. A stale second edge, for example `_temporary` left behind next
    /// to the committed `dayno=...`, then loses regardless of scan order. When
    /// no edge matches, prefer one under the recorded parent, then the smallest
    /// `(parent_id, name)`, so the result never depends on hash or scan order.
    /// Edges under a parent that is not a known directory are only used when
    /// nothing else is left, since the tree could not attach them anyway.
    ///
    /// The inode record is the best available signal, not an invariant: its
    /// name can lag behind the edge name after older bugs or a checkpoint
    /// restore (see `apply_rename`). When it does, the first rule matches
    /// nothing and the fallbacks still give a deterministic, but possibly
    /// stale, choice.
    ///
    /// Out of scope: this only chooses the surviving edge. It does not
    /// recompute the parents' `nlink`, and it cannot recover a directory whose
    /// record an earlier restore already rewrote to the stale name; for those,
    /// restore an older checkpoint.
    fn canonical_directory_edges(data: &SnapshotData) -> HashMap<i64, (i64, String)> {
        let is_dir = |id: i64| data.dirs.contains_key(&id);

        let mut seen: HashSet<i64> = HashSet::new();
        let mut duplicated: HashSet<i64> = HashSet::new();
        for children in data.edges.values() {
            for (_, child_id) in children {
                if is_dir(*child_id) && !seen.insert(*child_id) {
                    duplicated.insert(*child_id);
                }
            }
        }

        let mut canonical = HashMap::new();
        if duplicated.is_empty() {
            return canonical;
        }

        let mut candidates: HashMap<i64, Vec<(i64, &str)>> = HashMap::new();
        for (parent_id, children) in &data.edges {
            for (name, child_id) in children {
                if duplicated.contains(child_id) {
                    candidates
                        .entry(*child_id)
                        .or_default()
                        .push((*parent_id, name.as_str()));
                }
            }
        }

        for (child_id, mut edges) in candidates {
            let Some(inode) = data.dirs.get(&child_id) else {
                continue;
            };
            edges.sort_unstable();
            let attachable: Vec<(i64, &str)> = edges
                .iter()
                .copied()
                .filter(|&(parent_id, _)| parent_id == ROOT_INODE_ID || is_dir(parent_id))
                .collect();
            let edges = if attachable.is_empty() {
                edges
            } else {
                attachable
            };

            let recorded_parent = inode.as_dir_ref().ok().map(|dir| dir.parent_id());
            let recorded_name = inode.name();
            let keep = edges
                .iter()
                .find(|edge| Some(edge.0) == recorded_parent && edge.1 == recorded_name)
                .or_else(|| edges.iter().find(|edge| Some(edge.0) == recorded_parent))
                .unwrap_or(&edges[0]);
            canonical.insert(child_id, (keep.0, keep.1.to_string()));
        }
        canonical
    }

    /// Phase 2 + 3: Assemble the in-memory directory tree from bulk-loaded data.
    ///
    /// Repair logic: orphaned edges, duplicate directory edges and name/parent
    /// mismatches. Duplicate directory edges are resolved up front by
    /// `canonical_directory_edges`; the rest is unchanged from the previous
    /// implementation.
    fn build_tree_from_data(
        &self,
        data: SnapshotData,
        timer: &mut RestoreTimer,
    ) -> CommonResult<(i64, InodeView)> {
        // Decide which edge survives for every directory with more than one,
        // before the BFS consumes `data`. Empty in the common case.
        let canonical_dir_edges = Self::canonical_directory_edges(&data);

        let SnapshotData {
            mut edges,
            mut dirs,
            mut files,
            writer_owners,
            lock_owners,
        } = data;

        // Load root metadata from the bulk-loaded inodes (or create default).
        let mut root = dirs
            .remove(&ROOT_INODE_ID)
            .unwrap_or_else(FsDir::create_root);

        // BFS queue: (parent_ptr, parent_id)
        let mut queue: VecDeque<(InodePtr, i64)> = VecDeque::new();
        queue.push_back((root.as_ptr(), ROOT_INODE_ID));

        let mut last_inode_id = ROOT_INODE_ID;
        let mut ttl_batch: Vec<(i64, FileTtl)> = Vec::with_capacity(RESTORE_TTL_BATCH);
        let mut repair_batch = self.store.new_batch();
        let mut has_repairs = false;

        while let Some((mut parent, parent_id)) = queue.pop_front() {
            // Take the edges over: their names move into the tree uncopied.
            let Some(parent_edges) = edges.remove(&parent_id) else {
                continue;
            };
            let mut children = Vec::with_capacity(parent_edges.len());

            for (edge_name, child_id) in parent_edges {
                last_inode_id = last_inode_id.max(child_id);

                // A directory reached by several edges keeps only the canonical
                // one, chosen from the directory's own inode record rather than
                // from whichever edge the scan meets first (#1717).
                if let Some((keep_parent, keep_name)) = canonical_dir_edges.get(&child_id) {
                    if *keep_parent != parent_id || *keep_name != edge_name {
                        warn!(
                            "create_tree: directory inode {} has multiple parent edges: keeping parent {} name '{}', dropping parent {} name '{}'",
                            child_id, keep_parent, keep_name, parent_id, edge_name
                        );
                        repair_batch.delete_child(parent_id, &edge_name)?;
                        has_repairs = true;
                        timer.repair_count += 1;
                        continue;
                    }
                }

                // `canonical_directory_edges` leaves exactly one edge per
                // directory, so a directory is attached at most once here.
                if let Some(mut dir) = dirs.remove(&child_id) {
                    // Name / parent_id mismatch repair
                    if dir.name() != edge_name.as_str()
                        || dir.as_dir_ref()?.parent_id() != parent_id
                    {
                        dir.change_name(edge_name);
                        dir.set_parent_id(parent_id);
                        repair_batch.write_inode(&dir)?;
                        has_repairs = true;
                        timer.repair_count += 1;
                    }
                    self.ttl_bucket_list.add(&dir);
                    // Don't count root directory
                    if child_id != ROOT_INODE_ID {
                        timer.dir_count += 1;
                    }
                    children.push(dir);
                    continue;
                }

                match files.binary_search_by_key(&child_id, |(id, _)| *id) {
                    Ok(index) => {
                        // Files can have multiple parent edges (hard links); each
                        // edge gets its own FileEntry, the inode is indexed once.
                        let slot = &mut files[index].1;
                        if !slot.linked {
                            slot.linked = true;
                            ttl_batch.push((child_id, slot.ttl));
                            if ttl_batch.len() >= RESTORE_TTL_BATCH {
                                self.index_file_ttls(ttl_batch.drain(..));
                            }
                        }
                        timer.file_count += 1;
                        children.push(InodeView::new_entry(edge_name, child_id));
                    }
                    Err(_) => {
                        // Orphaned edge: inode was deleted but edge was not cleaned up
                        // by older buggy metadata updates. Drop the edge durably so
                        // recovery does not keep replaying the same broken namespace entry.
                        warn!(
                            "create_tree: orphaned edge detected, parent_id={}, edge_name='{}', child_id={} has no inode, dropping edge",
                            parent_id,
                            edge_name,
                            child_id
                        );
                        repair_batch.delete_child(parent_id, &edge_name)?;
                        has_repairs = true;
                        timer.orphaned_count += 1;
                        timer.repair_count += 1;
                    }
                }
            }

            for dir_ptr in parent.as_dir_mut()?.set_sorted_children(children) {
                let dir_id = dir_ptr.id();
                queue.push_back((dir_ptr, dir_id));
            }
        }
        self.index_file_ttls(ttl_batch);

        // Commit repairs atomically
        if has_repairs {
            repair_batch.commit()?;
        }
        self.client_owners.rebuild(writer_owners, lock_owners);
        timer.mark("build_tree");

        Ok((last_inode_id, root))
    }

    /// Indexes restored files in the TTL buckets, one lock per batch. An
    /// unreadable policy is logged and counted, as `TtlBucketList::add` does.
    fn index_file_ttls(&self, items: impl IntoIterator<Item = (i64, FileTtl)>) {
        let items = items.into_iter().filter_map(|(id, ttl)| match ttl {
            FileTtl::Never => Some((id, None)),
            FileTtl::ExpiresAt(ms) => Some((id, Some(ms))),
            FileTtl::Unreadable => {
                warn!(
                    "ttl_bucket: skip add for inode {}: unreadable storage policy",
                    id
                );
                if let Ok(metrics) = Master::get_metrics() {
                    metrics.ttl_skipped_inodes.inc();
                }
                None
            }
        });
        self.ttl_bucket_list.add_expirations(items);
    }

    pub fn get_file_locations(
        &self,
        file: &InodeFile,
    ) -> CommonResult<HashMap<i64, Vec<BlockLocation>>> {
        if file.blocks.len() > 1 {
            return self
                .store
                .get_locations_many(file.blocks.iter().map(|meta| meta.id));
        }
        let mut res = HashMap::with_capacity(file.blocks.len());
        for meta in &file.blocks {
            let locs = self.store.get_locations(meta.id)?;
            res.insert(meta.id, locs);
        }

        Ok(res)
    }

    /// Cache publication needs the same inline precedence as InodeFile::get_locs,
    /// but must not construct a separate RocksDB iterator for every block.
    pub fn get_file_locations_with_inline(
        &self,
        file: &InodeFile,
    ) -> CommonResult<HashMap<i64, Vec<BlockLocation>>> {
        let ids: Vec<i64> = file
            .blocks
            .iter()
            .filter(|meta| meta.locs.is_none())
            .map(|meta| meta.id)
            .collect();
        let mut locations = if ids.is_empty() {
            HashMap::new()
        } else {
            self.store.get_locations_many(ids)?
        };
        locations.retain(|_, locs| !locs.is_empty());
        for meta in &file.blocks {
            if let Some(locs) = &meta.locs {
                locations.insert(meta.id, locs.clone());
            }
        }
        Ok(locations)
    }

    pub fn get_block_locations(&self, block_id: i64) -> CommonResult<Vec<BlockLocation>> {
        self.store.get_locations(block_id)
    }

    pub fn add_block_location(&self, block_id: i64, location: BlockLocation) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        batch.add_location(block_id, &location)?;
        batch.commit()?;
        Ok(())
    }

    //get_inode should return the inode with the name of the FileEntry
    //TODO refactor: remove seq name from store_inode
    pub fn get_inode(&self, id: i64, name: Option<&str>) -> CommonResult<Option<InodeView>> {
        let mut inode_view = self.store.get_inode(id)?;
        if let Some(name) = name {
            if let Some(ref mut inode) = inode_view {
                inode.change_name(name.to_string());
            }
        }
        Ok(inode_view)
    }

    pub fn batched_get_inodes(
        &self,
        inp: &InodePath,
        list: Vec<&InodeView>,
    ) -> CommonResult<Vec<FileStatus>> {
        if list.is_empty() {
            return Ok(vec![]);
        }

        let mut out = vec![FileStatus::default(); list.len()];
        let mut scan_inodes = Vec::with_capacity(list.len());

        for (index, inode) in list.iter().enumerate() {
            if inode.is_file_entry() {
                scan_inodes.push((index, RocksUtils::i64_to_bytes(inode.id())));
            } else {
                let child_path = inp.child_path(inode.name());
                out[index] = inode.to_file_status(&child_path)?;
            }
        }

        if scan_inodes.is_empty() {
            return Ok(out);
        }

        let keys = scan_inodes.iter().map(|x| &x.1);
        let batch_res = self.store.batched_multi_get_inodes(keys, false)?;
        for (i, item) in batch_res.into_iter().enumerate() {
            let index = try_option!(
                scan_inodes.get(i),
                "batched_get_inodes: missing scan entry for batch result index {}",
                i
            )
            .0;
            let file_entry = try_option!(
                list.get(index),
                "batched_get_inodes: file entry index {} out of range, list len {}",
                index,
                list.len()
            );

            if let Some(bytes) = try_err!(item) {
                let mut inode: InodeView = MetadataCodec::decode(bytes.as_ref())?;
                if inode.id() != file_entry.id() {
                    return err_box!(
                        "batched_get_inodes: inode id mismatch for key index {} (expected id {}, stored inode id {})",
                        i,
                        file_entry.id(),
                        inode.id()
                    );
                }

                inode.change_name(file_entry.name().to_owned());
                let child_path = inp.child_path(file_entry.name());
                out[index] = inode.to_file_status(&child_path)?;
            } else {
                return err_box!(
                    "batched_get_inodes: inode missing in store path {}, id {}",
                    inp.child_path(file_entry.name()),
                    file_entry.id()
                );
            }
        }

        Ok(out)
    }

    pub fn cf_hash(&self, cf: &str) -> CommonResult<u128> {
        let iter = self.store.iter_cf(cf)?;
        let mut hash = 0;
        for inode in iter {
            let kv = inode?;
            hash += Utils::crc32(kv.0.as_ref()) as u128;
            hash += Utils::crc32(kv.1.as_ref()) as u128;
        }
        Ok(hash)
    }

    // Create a checkpoint and record its total duration, also when it fails.
    // The inode id allocator high-water mark is persisted alongside the tree (#2064):
    // create_tree rebuilds `last_inode_id` as the max *live* inode id, so without
    // this key the allocator regresses after TTL-heavy churn and reuses ids.
    pub fn create_checkpoint(&self, id: u64, last_inode_id: i64) -> CommonResult<String> {
        let spend = TimeSpent::new();
        let result = self
            .save_last_inode_id(last_inode_id)
            .and_then(|_| self.store.db.create_checkpoint(id));

        if let Ok(metrics) = Master::get_metrics() {
            metrics.record_checkpoint(spend.used_ms(), result.is_ok());
        }
        result
    }

    /// Persist `last_inode_id`, never lowering the watermark an earlier checkpoint
    /// already recorded: the persisted value must be monotonic even if a caller
    /// passes a stale allocator value.
    fn save_last_inode_id(&self, last_inode_id: i64) -> CommonResult<()> {
        let watermark = match self.store.get_last_inode_id()? {
            Some(stored) if stored > last_inode_id => stored,
            _ => last_inode_id,
        };
        self.store.save_last_inode_id(watermark)
    }

    /// Path of the durable marker that records an in-progress metadata reset.
    /// Startup validation uses it to accept a member whose derived store was
    /// discarded but not yet rebuilt.
    pub(crate) fn rebuild_marker_path(conf: &DBConf) -> PathBuf {
        Path::new(&conf.base_dir).join(Self::META_REBUILD_MARKER)
    }

    fn write_rebuild_marker(&self) -> CommonResult<()> {
        let path = Self::rebuild_marker_path(self.store.db.conf());
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)?;

        let tmp = parent.join(format!(
            ".{}.tmp-{}",
            Self::META_REBUILD_MARKER,
            Utils::rand_id()
        ));
        {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)?;
            file.write_all(b"metadata rebuild in progress\n")?;
            file.sync_all()?;
        }
        let linked = std::fs::hard_link(&tmp, &path);
        let _ = std::fs::remove_file(&tmp);

        match linked {
            Ok(()) => {
                // Directory fsync is not portable (e.g. Windows rejects opening
                // a directory); the marker file itself is already synced.
                let _ = std::fs::File::open(parent).and_then(|f| f.sync_all());
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    fn clear_rebuild_marker(&self) -> CommonResult<()> {
        let path = Self::rebuild_marker_path(self.store.db.conf());
        match std::fs::remove_file(&path) {
            Ok(()) => {
                if let Some(parent) = path.parent() {
                    let _ = std::fs::File::open(parent).and_then(|f| f.sync_all());
                }
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn validate_restore_checkpoint(&self, path: &str) -> CommonResult<()> {
        let mut conf = self.store.db.conf().clone();
        conf.data_dir = path.to_string();
        let _db = DBEngine::open_read_only(conf)?;
        Ok(())
    }

    pub fn restore<T: AsRef<str>>(&mut self, path: T) -> CommonResult<()> {
        self.reopen(Some(path.as_ref()))?;
        // A completed restore supersedes any interrupted reset.
        self.clear_rebuild_marker()
    }

    /// Discard the RocksDB contents. The caller must replay the journal
    /// afterwards; this method only resets the derived store.
    pub fn reset(&mut self) -> CommonResult<()> {
        // Mark the reset before deleting anything: if the process dies between
        // the delete and the reopen, startup validation must still accept this
        // member instead of refusing it as meta-missing/journal-present.
        self.write_rebuild_marker()?;
        self.reopen(None)?;
        self.clear_rebuild_marker()?;

        // A restore rebuilds these from the checkpoint tree through
        // create_tree; a reset leaves an empty store, so clear them here.
        self.fs_stats.set_counts(0, 0);
        self.ttl_bucket_list.clear();
        Ok(())
    }

    /// Release the DB lock, drop the current data dir and reopen it. `source`
    /// is the checkpoint to copy in; `None` reopens an empty store.
    fn reopen(&mut self, source: Option<&str>) -> CommonResult<()> {
        // Wait for an in-flight preflush (and any other holder) to release the
        // store before checking the refcount and swapping the DB out.
        let gate = self.store.flush_gate();
        let _flush_guard = gate.lock().unwrap_or_else(|e| e.into_inner());

        // Check if there are other references to the Arc, which would prevent the lock from being released
        let ref_count = Arc::strong_count(&self.store);
        if ref_count > 1 {
            return err_box!(
                "cannot reopen the inode store: RocksInodeStore has {} references (expected 1). \
                Other components are still holding clones of InodeStore, \
                which prevents RocksDB lock from being released.",
                ref_count
            );
        }

        let conf = self.store.db.conf().clone();
        let data_dir = conf.data_dir.clone();
        self.client_owners.clear();

        // The database points to a temporary directory, which releases the lock.
        let tmp_path = Utils::temp_file();
        self.store = Arc::new(RocksInodeStore::new(DBConf::new(tmp_path.clone()), false)?);

        match Self::rebuild_store(conf, source) {
            Ok(store) => {
                // The temporary store is no longer referenced; drop its on-disk DB too.
                self.store = store;
                if let Err(e) = FileUtils::delete_path(&tmp_path, true) {
                    warn!("failed to remove temporary inode store {}: {}", tmp_path, e);
                }
            }
            Err(e) => {
                // The temporary store is still referenced, so it stays open and
                // its directory can only be reported here.
                warn!(
                    "failed to reopen the inode store at {}: {}; \
                     leaving the temporary store at {}",
                    data_dir, e, tmp_path
                );
                return Err(e);
            }
        }
        Ok(())
    }

    /// Delete the configured data dir and reopen an empty store there, copying
    /// the checkpoint in first when `source` is given.
    fn rebuild_store(conf: DBConf, source: Option<&str>) -> CommonResult<Arc<RocksInodeStore>> {
        FileUtils::delete_path(&conf.data_dir, true)?;
        if let Some(path) = source {
            // A metadata snapshot directory also carries the journal entries
            // the UFS replayer still owes. That payload is installed into the
            // log store, not into the metadata database.
            FileUtils::copy_dir_skipping(
                path,
                &conf.data_dir,
                &[curvine_raft::raft::OWED_ENTRIES_FILE],
            )?;
        }
        Ok(Arc::new(RocksInodeStore::new(conf, false)?))
    }

    pub fn get_checkpoint_path(&self, id: u64) -> String {
        self.store.db.get_checkpoint_path(id)
    }

    pub fn new_batch(&self) -> InodeWriteBatch<'_> {
        self.store.new_batch()
    }

    pub fn apply_mount(&self, id: u32, info: &MountInfo) -> CommonResult<()> {
        self.store.add_mountpoint(id, info)
    }

    pub fn apply_umount(&self, id: u32) -> CommonResult<()> {
        self.store.remove_mountpoint(id)
    }

    pub fn get_mount_point(&self, id: u32) -> CommonResult<Option<MountInfo>> {
        self.store.get_mount_info(id)
    }

    pub fn get_mount_table(&self) -> CommonResult<Vec<MountInfo>> {
        self.store.get_mount_table()
    }

    pub fn is_mount_root(&self, path: &str) -> CommonResult<bool> {
        self.store.is_mount_root(path)
    }

    pub fn get_file_counts(&self) -> (i64, i64) {
        self.fs_stats.counts()
    }

    pub fn get_locations(&self, block_id: i64) -> CommonResult<Vec<BlockLocation>> {
        self.store.get_locations(block_id)
    }

    pub fn get_locks(&self, id: i64) -> CommonResult<LockMeta> {
        self.store.get_locks(id)
    }

    pub fn apply_set_locks(
        &self,
        id: i64,
        before: &HashSet<String>,
        locks: &[FileLock],
    ) -> CommonResult<()> {
        let mut batch = self.store.new_batch();
        batch.set_locks(id, locks)?;
        batch.commit()?;
        self.client_owners.sync_locks(id, before, locks);
        Ok(())
    }

    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.store.get_rocksdb_metrics()
    }

    pub fn store(&self) -> &RocksInodeStore {
        &self.store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::meta::inode::ttl::TtlBucketList;
    use crate::master::meta::inode::{Inode, InodeDir, InodeFile, ROOT_INODE_ID};
    use crate::master::Master;

    fn new_store_with_disable_wal(name: &str, disable_wal: bool) -> CommonResult<InodeStore> {
        Master::init_test_metrics();
        let conf = DBConf::new(Utils::test_sub_dir(format!(
            "inode-store-test/{}-{}",
            name,
            Utils::rand_str(6)
        )))
        .set_disable_wal(disable_wal);
        let rocks = RocksInodeStore::new(conf, true)?;
        InodeStore::new(rocks, Arc::new(TtlBucketList::new(60_000)?))
    }

    fn new_store(name: &str) -> CommonResult<InodeStore> {
        new_store_with_disable_wal(name, true)
    }

    // Counters only increase, so delta assertions stay valid even when other
    // tests in this binary create checkpoints concurrently.
    #[test]
    fn create_checkpoint_records_checkpoint_metrics() -> CommonResult<()> {
        let store = new_store("checkpoint-metrics")?;
        let metrics = Master::get_metrics()?;
        let count = metrics.checkpoint_count.get();

        let dir = store.create_checkpoint(1, ROOT_INODE_ID)?;

        assert!(FileUtils::exists(&dir));
        assert!(
            metrics.checkpoint_count.get() > count,
            "every checkpoint must be counted"
        );

        Ok(())
    }

    #[test]
    fn failed_checkpoint_is_counted_as_a_failure() -> CommonResult<()> {
        let store = new_store("checkpoint-failure")?;
        let metrics = Master::get_metrics()?;
        let count = metrics.checkpoint_count.get();
        let fail_count = metrics.checkpoint_fail_count.get();

        // A regular file where the checkpoint directory should be makes RocksDB
        // fail to create the checkpoint.
        let checkpoint_dir = store.store.db.conf().checkpoint_dir.clone();
        FileUtils::create_parent_dir(&checkpoint_dir, true)?;
        std::fs::write(&checkpoint_dir, b"not a directory")?;

        assert!(store.create_checkpoint(1, ROOT_INODE_ID).is_err());
        assert!(metrics.checkpoint_count.get() > count);
        assert!(
            metrics.checkpoint_fail_count.get() > fail_count,
            "a failed checkpoint must be counted as a failure"
        );

        Ok(())
    }

    // Regression test for #2064: after TTL churn deletes the highest-id inodes,
    // create_tree must not rebuild the allocator below the checkpoint-persisted
    // high-water mark, or the master reuses already-allocated inode ids.
    #[test]
    fn create_tree_restores_allocator_watermark_above_live_max() -> CommonResult<()> {
        let mut store = new_store("inode-id-watermark")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("dir".to_string(), InodeDir::new(2_001, 0));
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "dir", dir.id())?;
            batch.commit()?;
        }

        // Historical max inode id (145164) far above the max live inode id (2001).
        let checkpoint_dir = store.create_checkpoint(1, 145_164)?;

        let (last_inode_id, _) = store.create_tree()?;
        assert_eq!(last_inode_id, 145_164);

        // The watermark also survives a checkpoint/restore round-trip.
        store.restore(&checkpoint_dir)?;
        let (restored_inode_id, _) = store.create_tree()?;
        assert_eq!(restored_inode_id, 145_164);

        Ok(())
    }

    #[test]
    fn checkpoint_never_persists_a_lower_watermark() -> CommonResult<()> {
        let store = new_store("watermark-monotonic")?;
        store.create_checkpoint(1, 9000)?;
        // A stale caller value must not lower the value already recorded.
        store.create_checkpoint(2, 5)?;
        assert_eq!(store.store.get_last_inode_id()?, Some(9000));

        Ok(())
    }

    #[test]
    fn reopen_waits_for_inflight_preflush() -> CommonResult<()> {
        let mut store = new_store("reopen-waits-preflush")?;
        let gate = store.store.flush_gate();
        let held = Arc::clone(&store.store);

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let flush = std::thread::spawn(move || {
            let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            drop(held);
        });
        started_rx.recv().unwrap();

        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            release_tx.send(()).unwrap();
        });

        store.reset()?;
        releaser.join().unwrap();
        flush.join().unwrap();
        Ok(())
    }

    #[test]
    fn rocks_inode_store_preserves_configured_disable_wal() -> CommonResult<()> {
        let wal_store = new_store_with_disable_wal("wal-config-off", false)?;
        assert!(
            !wal_store.store.db.conf().disable_wal,
            "explicit disable_wal=false must not be overridden"
        );

        let no_wal_store = new_store_with_disable_wal("wal-config-on", true)?;
        assert!(no_wal_store.store.db.conf().disable_wal);

        Ok(())
    }

    #[test]
    fn wal_enabled_checkpoint_restores_unflushed_data_and_watermark() -> CommonResult<()> {
        let mut store = new_store_with_disable_wal("wal-checkpoint-restore", false)?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("wal-dir".to_string(), InodeDir::new(2_001, 0));
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "wal-dir", dir.id())?;
            batch.commit()?;
        }

        let checkpoint_dir = store.create_checkpoint(1, 9_999)?;
        let has_wal = std::fs::read_dir(&checkpoint_dir)?
            .filter_map(|e| e.ok())
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".log"));
        assert!(
            has_wal,
            "WAL-enabled checkpoint must carry a WAL file: {}",
            checkpoint_dir
        );

        store.restore(&checkpoint_dir)?;
        let (last_inode_id, _) = store.create_tree()?;
        assert_eq!(last_inode_id, 9_999);
        let restored = store.get_inode(dir.id(), Some("wal-dir"))?;
        assert!(
            restored.is_some(),
            "unflushed inode writes must survive restore through WAL replay"
        );

        Ok(())
    }

    #[test]
    fn apply_rename_deletes_source_edge_name_not_directory_inode_name() -> CommonResult<()> {
        let store = new_store("rename-source-edge-name")?;
        let root = FsDir::create_root();
        let src_parent = root.clone();
        let dst_parent = root.clone();
        let src_inode = InodeView::new_dir("inode-name".to_string(), InodeDir::new(2001, 0));
        let mut dst_inode = src_inode.clone();
        dst_inode.change_name("renamed".to_string());

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&src_inode)?;
            batch.add_child(ROOT_INODE_ID, "edge-name", src_inode.id())?;
            batch.commit()?;
        }

        store.apply_rename(
            &src_parent,
            &src_inode,
            "edge-name",
            &dst_parent,
            &dst_inode,
        )?;

        let (_, restored) = store.create_tree()?;
        let names: Vec<&str> = restored
            .children()
            .into_iter()
            .map(|child| child.name())
            .collect();
        assert_eq!(names, vec!["renamed"]);

        Ok(())
    }

    #[test]
    fn create_tree_drops_duplicate_directory_edges() -> CommonResult<()> {
        let store = new_store("drop-dir-alias")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("dir".to_string(), InodeDir::new(2002, 0));

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "a", dir.id())?;
            batch.add_child(ROOT_INODE_ID, "b", dir.id())?;
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["a"]);

        let edge_count = store.store.edges_iter(ROOT_INODE_ID)?.count();
        assert_eq!(edge_count, 1);

        Ok(())
    }

    /// #1717: `_temporary` sorts before `dayno=...`, so keeping the first edge
    /// scanned kept the stale name, dropped the committed partition and renamed
    /// the directory to match. The directory's own record names the keeper.
    #[test]
    fn create_tree_keeps_the_edge_the_directory_inode_names() -> CommonResult<()> {
        let store = new_store("keep-recorded-dir-edge")?;
        let root = FsDir::create_root();
        let mut dir = InodeView::new_dir("dayno=20260917".to_string(), InodeDir::new(2101, 0));
        dir.set_parent_id(ROOT_INODE_ID);

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "_temporary", dir.id())?;
            batch.add_child(ROOT_INODE_ID, "dayno=20260917", dir.id())?;
            batch.commit()?;
        }

        // The repair is durable: a second restart sees the same namespace.
        for _ in 0..2 {
            let (_, restored) = store.create_tree()?;
            let names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
            assert_eq!(names, vec!["dayno=20260917"]);
        }

        assert_eq!(store.store.edges_iter(ROOT_INODE_ID)?.count(), 1);
        let persisted = store
            .store
            .get_inode(dir.id())?
            .expect("directory inode should still exist");
        assert_eq!(persisted.name(), "dayno=20260917");

        Ok(())
    }

    /// Two edges under different parents: the one under the directory's
    /// recorded parent survives, even though the other parent is scanned first.
    #[test]
    fn create_tree_keeps_the_edge_under_the_recorded_parent() -> CommonResult<()> {
        let store = new_store("keep-recorded-dir-parent")?;
        let root = FsDir::create_root();
        let mut a = InodeView::new_dir("a".to_string(), InodeDir::new(2201, 0));
        a.set_parent_id(ROOT_INODE_ID);
        let mut b = InodeView::new_dir("b".to_string(), InodeDir::new(2202, 0));
        b.set_parent_id(ROOT_INODE_ID);
        let mut x = InodeView::new_dir("x".to_string(), InodeDir::new(2203, 0));
        x.set_parent_id(b.id());

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&a)?;
            batch.write_inode(&b)?;
            batch.write_inode(&x)?;
            batch.add_child(ROOT_INODE_ID, "a", a.id())?;
            batch.add_child(ROOT_INODE_ID, "b", b.id())?;
            batch.add_child(a.id(), "x", x.id())?;
            batch.add_child(b.id(), "x", x.id())?;
            batch.commit()?;
        }

        // The repair is durable: a second restart sees the same namespace.
        for _ in 0..2 {
            let (_, restored) = store.create_tree()?;
            let kept_a = restored.get_child("a").expect("directory a should exist");
            assert!(kept_a.children().is_empty());
            let kept_b = restored.get_child("b").expect("directory b should exist");
            assert!(kept_b.get_child("x").is_some());
        }

        assert_eq!(store.store.edges_iter(a.id())?.count(), 0);
        assert_eq!(store.store.edges_iter(b.id())?.count(), 1);

        Ok(())
    }

    /// No edge matches the record exactly: prefer one under the recorded
    /// parent, so the directory is not moved to an unrelated parent.
    #[test]
    fn create_tree_prefers_the_recorded_parent_when_no_edge_matches_the_name() -> CommonResult<()> {
        let store = new_store("prefer-recorded-dir-parent")?;
        let root = FsDir::create_root();
        let mut a = InodeView::new_dir("a".to_string(), InodeDir::new(2301, 0));
        a.set_parent_id(ROOT_INODE_ID);
        let mut b = InodeView::new_dir("b".to_string(), InodeDir::new(2302, 0));
        b.set_parent_id(ROOT_INODE_ID);
        let mut x = InodeView::new_dir("x".to_string(), InodeDir::new(2303, 0));
        x.set_parent_id(b.id());

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&a)?;
            batch.write_inode(&b)?;
            batch.write_inode(&x)?;
            batch.add_child(ROOT_INODE_ID, "a", a.id())?;
            batch.add_child(ROOT_INODE_ID, "b", b.id())?;
            batch.add_child(a.id(), "y", x.id())?;
            batch.add_child(b.id(), "z", x.id())?;
            batch.commit()?;
        }

        // The repair is durable: a second restart sees the same namespace.
        for _ in 0..2 {
            let (_, restored) = store.create_tree()?;
            let kept_a = restored.get_child("a").expect("directory a should exist");
            assert!(kept_a.children().is_empty());
            let kept_b = restored.get_child("b").expect("directory b should exist");
            assert!(kept_b.get_child("z").is_some());
        }

        assert_eq!(store.store.edges_iter(a.id())?.count(), 0);
        assert_eq!(store.store.edges_iter(b.id())?.count(), 1);

        Ok(())
    }

    /// Every edge to the directory sits under a parent that is not a directory,
    /// so none can be attached. The choice must still be deterministic: no edge
    /// matches the record, so the smallest `(parent_id, name)` is kept.
    #[test]
    fn canonical_directory_edges_keeps_smallest_when_no_parent_is_attachable() {
        let mut x = InodeView::new_dir("x".to_string(), InodeDir::new(7003, 0));
        x.set_parent_id(9999);
        let mut data = SnapshotData {
            edges: HashMap::new(),
            dirs: HashMap::new(),
            files: Vec::new(),
        };
        data.dirs.insert(x.id(), x);
        // 7001 and 7002 are not in `dirs`, i.e. they are not directories.
        data.edges.insert(7002, vec![("x".to_string(), 7003)]);
        data.edges.insert(7001, vec![("x".to_string(), 7003)]);

        let canonical = InodeStore::canonical_directory_edges(&data);
        assert_eq!(canonical.len(), 1);
        assert_eq!(canonical.get(&7003), Some(&(7001, "x".to_string())));
    }

    /// The record names a parent that is not a directory, while another edge
    /// sits under the root. The attachable edge must win, so the directory
    /// stays reachable.
    #[test]
    fn canonical_directory_edges_skips_a_recorded_parent_that_is_not_a_directory() {
        let mut x = InodeView::new_dir("x".to_string(), InodeDir::new(7103, 0));
        x.set_parent_id(7101);
        let mut data = SnapshotData {
            edges: HashMap::new(),
            dirs: HashMap::new(),
            files: Vec::new(),
        };
        data.dirs.insert(x.id(), x);
        // 7101 is not in `dirs`; the root edge is the only one that can attach.
        data.edges.insert(7101, vec![("x".to_string(), 7103)]);
        data.edges
            .insert(ROOT_INODE_ID, vec![("y".to_string(), 7103)]);

        let canonical = InodeStore::canonical_directory_edges(&data);
        assert_eq!(canonical.len(), 1);
        assert_eq!(
            canonical.get(&7103),
            Some(&(ROOT_INODE_ID, "y".to_string()))
        );
    }

    #[test]
    fn create_tree_persists_directory_edge_hydration() -> CommonResult<()> {
        let store = new_store("persist-dir-edge-hydration")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("stale-name".to_string(), InodeDir::new(2003, 0));

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "edge-name", dir.id())?;
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let child = restored
            .get_child("edge-name")
            .expect("edge name should be hydrated into restored tree");
        assert_eq!(child.name(), "edge-name");

        let persisted = store
            .store
            .get_inode(dir.id())?
            .expect("directory inode should still exist");
        assert_eq!(persisted.name(), "edge-name");
        assert_eq!(persisted.as_dir_ref()?.parent_id(), ROOT_INODE_ID);

        Ok(())
    }

    /// Regression test for the seen_ids-before-lookup bug (PR #978 review):
    /// Two edges point to the same missing inode. The first edge takes the
    /// orphan path; the second must NOT be misclassified as a hard-link.
    #[test]
    fn create_tree_handles_duplicate_orphaned_edges() -> CommonResult<()> {
        let store = new_store("dup-orphan-edges")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("real-dir".to_string(), InodeDir::new(2020, 0));

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "real-dir", dir.id())?;
            // Two orphan edges pointing to the same missing inode (9999).
            batch.add_child(ROOT_INODE_ID, "orphan1", 9999)?;
            batch.add_child(ROOT_INODE_ID, "orphan2", 9999)?;
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
        // Only the real directory should be in the tree; both orphaned edges are skipped.
        assert_eq!(names, vec!["real-dir"]);

        Ok(())
    }

    #[test]
    fn create_tree_handles_orphaned_edge() -> CommonResult<()> {
        let store = new_store("orphaned-edge")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("real-dir".to_string(), InodeDir::new(2010, 0));

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.add_child(ROOT_INODE_ID, "real-dir", dir.id())?;
            // Add an orphaned edge: edge points to an inode that does not exist.
            batch.add_child(ROOT_INODE_ID, "orphan", 9999)?;
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
        // Only the real directory should be in the tree; orphaned edge is skipped.
        assert_eq!(names, vec!["real-dir"]);

        Ok(())
    }

    #[test]
    fn create_tree_large_tree_counts() -> CommonResult<()> {
        let store = new_store("large-tree-counts")?;
        let root = FsDir::create_root();

        let num_dirs = 100;
        let files_per_dir = 10;
        let mut next_id: i64 = 3000;

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;

            for i in 0..num_dirs {
                let dir_id = next_id;
                next_id += 1;
                let dir_name = format!("d{}", i);
                let dir = InodeView::new_dir(dir_name.clone(), InodeDir::new(dir_id, 0));
                batch.write_inode(&dir)?;
                batch.add_child(ROOT_INODE_ID, &dir_name, dir_id)?;

                for j in 0..files_per_dir {
                    let file_id = next_id;
                    next_id += 1;
                    let file_name = format!("f{}", j);
                    let file = InodeView::new_file(file_name.clone(), InodeFile::new(file_id, 0));
                    batch.write_inode(&file)?;
                    batch.add_child(dir_id, &file_name, file_id)?;
                }
            }
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;

        // create_tree ends by publishing the restored totals through
        // FileSystemStats, which is what the overview endpoint reports
        // (router_handler.rs). The counters are instance-local since #2888
        // (`6c6209c6`), so this reads only this store's numbers.
        assert_eq!(
            store.get_file_counts(),
            (num_dirs as i64, (num_dirs * files_per_dir) as i64)
        );

        // The same totals counted from the tree. This also fails when a restore
        // drops one directory edge and duplicates another, which a count alone
        // cannot see.
        let mut names: Vec<String> = restored
            .children()
            .into_iter()
            .map(|c| c.name().to_string())
            .collect();
        names.sort();
        let mut expected_dirs: Vec<String> = (0..num_dirs).map(|i| format!("d{}", i)).collect();
        expected_dirs.sort();
        assert_eq!(names, expected_dirs);

        for dir in restored.children() {
            assert!(dir.is_dir(), "{} should be a directory", dir.name());
            assert_eq!(dir.children().len(), files_per_dir as usize);
            assert!(
                dir.children().iter().all(|child| child.is_file()),
                "{} should hold files only",
                dir.name()
            );
        }

        Ok(())
    }

    #[test]
    fn load_snapshot_data_correctness() -> CommonResult<()> {
        let store = new_store("snapshot-data-correctness")?;
        let root = FsDir::create_root();
        let dir = InodeView::new_dir("subdir".to_string(), InodeDir::new(5001, 0));
        let file = InodeView::new_file("note.txt".to_string(), InodeFile::new(5002, 0));

        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&dir)?;
            batch.write_inode(&file)?;
            batch.add_child(ROOT_INODE_ID, "subdir", dir.id())?;
            batch.add_child(dir.id(), "note.txt", file.id())?;
            batch.commit()?;
        }

        let mut timer = RestoreTimer::new();
        let data = store.load_snapshot_data(&mut timer)?;

        // Verify edges
        assert_eq!(data.edges.len(), 2);
        let root_children = data.edges.get(&ROOT_INODE_ID).expect("root edges");
        assert_eq!(root_children.len(), 1);
        assert_eq!(root_children[0].0, "subdir");
        assert_eq!(root_children[0].1, dir.id());

        let dir_children = data.edges.get(&dir.id()).expect("dir edges");
        assert_eq!(dir_children.len(), 1);
        assert_eq!(dir_children[0].0, "note.txt");
        assert_eq!(dir_children[0].1, file.id());

        // Directories are kept whole, files only as compact slots.
        assert_eq!(data.dirs.len(), 2);
        assert!(data.dirs.contains_key(&ROOT_INODE_ID));
        assert!(data.dirs.contains_key(&dir.id()));
        assert_eq!(data.files.len(), 1);
        assert_eq!(data.files[0].0, file.id());
        assert_eq!(data.files[0].1.ttl, FileTtl::Never);

        Ok(())
    }

    fn ttl_file(name: &str, id: i64, ttl_ms: i64) -> InodeView {
        let mut file = InodeFile::new(id, 1_000);
        file.storage_policy.ttl_ms = ttl_ms;
        file.storage_policy.ttl_action = curvine_model::TtlAction::Delete;
        InodeView::new_file(name.to_string(), file)
    }

    // A hard-linked file appears under every edge but is indexed for TTL once;
    // files without a TTL are not indexed.
    #[test]
    fn create_tree_restores_hard_links_and_indexes_ttl_once() -> CommonResult<()> {
        let store = new_store("hard-link-ttl")?;
        let root = FsDir::create_root();
        let linked = ttl_file("a", 6001, 5_000);
        let plain = InodeView::new_file("p".to_string(), InodeFile::new(6002, 0));
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            batch.write_inode(&linked)?;
            batch.write_inode(&plain)?;
            batch.add_child(ROOT_INODE_ID, "a", linked.id())?;
            batch.add_child(ROOT_INODE_ID, "b", linked.id())?;
            batch.add_child(ROOT_INODE_ID, "p", plain.id())?;
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let children: Vec<(&str, i64)> = restored
            .children()
            .into_iter()
            .map(|c| (c.name(), c.id()))
            .collect();
        assert_eq!(children, vec![("a", 6001), ("b", 6001), ("p", 6002)]);
        // create_tree publishes the restored totals; instance-local since #2888.
        assert_eq!(store.get_file_counts(), (0, 3));
        assert!(restored.children().iter().all(|child| child.is_file()));
        assert_eq!(store.get_ttl_bucket_list().total_inodes(), 1);

        Ok(())
    }

    // Sparse ids spread the inodes over several scan ranges; every inode must
    // come back exactly once, in name order under its parent.
    #[test]
    fn create_tree_reads_every_id_range() -> CommonResult<()> {
        let store = new_store("id-ranges")?;
        let root = FsDir::create_root();
        let mut expected = Vec::new();
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            for k in 0..300i64 {
                let dir_id = 10_000 + k * 2_000;
                let dir_name = format!("d{:03}", 299 - k);
                let dir = InodeView::new_dir(dir_name.clone(), InodeDir::new(dir_id, 0));
                batch.write_inode(&dir)?;
                batch.add_child(ROOT_INODE_ID, &dir_name, dir_id)?;
                for j in 0..3i64 {
                    let file_id = dir_id + 1 + j;
                    let name = format!("f{}", 2 - j);
                    batch.write_inode(&ttl_file(&name, file_id, 60_000))?;
                    batch.add_child(dir_id, &name, file_id)?;
                }
                expected.push(dir_name);
            }
            batch.commit()?;
        }
        expected.sort();

        let (last_inode_id, restored) = store.create_tree()?;
        assert_eq!(last_inode_id, 10_000 + 299 * 2_000 + 3);
        let names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
        assert_eq!(names, expected);
        for dir in restored.children() {
            let files: Vec<&str> = dir.children().into_iter().map(|c| c.name()).collect();
            assert_eq!(files, vec!["f0", "f1", "f2"], "under {}", dir.name());
            assert!(dir.get_child("f1").is_some());
        }
        // create_tree publishes the restored totals; instance-local since #2888.
        assert_eq!(store.get_file_counts(), (300, 900));

        // And the same counts taken from the tree itself.
        assert_eq!(restored.children().len(), 300);
        assert_eq!(
            restored
                .children()
                .iter()
                .map(|dir| dir.children().len())
                .sum::<usize>(),
            900
        );
        // Every file carries a TTL; directories do not.
        assert_eq!(store.get_ttl_bucket_list().total_inodes(), 900);

        Ok(())
    }

    // Big-endian keys scan a negative id after every positive one, so the file
    // records leave the scan out of numeric order. Every file must still be
    // found, not repaired away as an orphan.
    #[test]
    fn create_tree_finds_files_with_negative_ids() -> CommonResult<()> {
        let store = new_store("negative-ids")?;
        let root = FsDir::create_root();
        let ids = [-2i64, -1, 1_001, 1_002];
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;
            for id in ids {
                let name = format!("f{id}");
                batch.write_inode(&ttl_file(&name, id, 60_000))?;
                batch.add_child(ROOT_INODE_ID, &name, id)?;
            }
            batch.commit()?;
        }

        let (_, restored) = store.create_tree()?;
        let mut names: Vec<&str> = restored.children().into_iter().map(|c| c.name()).collect();
        names.sort();
        assert_eq!(names, vec!["f-1", "f-2", "f1001", "f1002"]);
        assert!(restored.children().iter().all(|child| child.is_file()));

        // The edges survive: a second restore sees the same files.
        let (_, again) = store.create_tree()?;
        assert_eq!(again.children().len(), 4);
        Ok(())
    }

    #[test]
    fn split_id_range_covers_every_id_once() {
        // Small, single-thread and non-numeric orders scan the whole family.
        assert_eq!(InodeStore::split_id_range(1_000, 2_000, 8), vec![None]);
        assert_eq!(InodeStore::split_id_range(1_000, 10_000_000, 1), vec![None]);
        assert_eq!(InodeStore::split_id_range(-5, 10_000_000, 8), vec![None]);
        assert_eq!(InodeStore::split_id_range(10_000_000, 1_000, 8), vec![None]);

        let (first, last) = (1_000, 1_000_000);
        let ranges: Vec<(i64, Option<i64>)> = InodeStore::split_id_range(first, last, 7)
            .into_iter()
            .map(Option::unwrap)
            .collect();
        assert_eq!(ranges.first().unwrap().0, first);
        assert_eq!(ranges.last().unwrap().1, None, "the last range is open");
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].1, Some(pair[1].0), "ranges are contiguous");
        }
        assert!(ranges.len() <= 7);
    }

    /// Regression benchmark: 100 dirs × 1000 files = ~100K inodes.
    /// Run with: cargo test -p curvine-server --lib --release -- \
    ///   master::meta::store::inode_store::tests::bench_create_tree_large --ignored --nocapture
    #[test]
    #[ignore]
    fn bench_create_tree_large() -> CommonResult<()> {
        let store = new_store("bench-large")?;
        let root = FsDir::create_root();

        let num_dirs = 100;
        let files_per_dir = 1000;
        let mut next_id: i64 = 100000;

        // Write all inodes and edges in a single batch for speed.
        {
            let mut batch = store.new_batch();
            batch.write_inode(&root)?;

            for i in 0..num_dirs {
                let dir_id = next_id;
                next_id += 1;
                let dir_name = format!("d{}", i);
                let dir = InodeView::new_dir(dir_name.clone(), InodeDir::new(dir_id, 0));
                batch.write_inode(&dir)?;
                batch.add_child(ROOT_INODE_ID, &dir_name, dir_id)?;

                for j in 0..files_per_dir {
                    let file_id = next_id;
                    next_id += 1;
                    let file_name = format!("f{}", j);
                    let file = InodeView::new_file(file_name.clone(), InodeFile::new(file_id, 0));
                    batch.write_inode(&file)?;
                    batch.add_child(dir_id, &file_name, file_id)?;
                }
            }
            batch.commit()?;
        }

        let total_inodes = 1 + num_dirs + num_dirs * files_per_dir;
        println!(
            "bench: {} inodes ({} dirs × {} files + root)",
            total_inodes, num_dirs, files_per_dir
        );

        let start = std::time::Instant::now();
        let (last_inode_id, _root) = store.create_tree()?;
        let elapsed_ms = start.elapsed().as_millis();

        let (dir_count, file_count) = store.get_file_counts();
        println!(
            "bench: create_tree total={} ms, last_inode_id={}, dir_count={}, file_count={}",
            elapsed_ms, last_inode_id, dir_count, file_count
        );

        assert_eq!(file_count, (num_dirs * files_per_dir) as i64);
        assert_eq!(dir_count, num_dirs as i64);

        // Assert total < 10 seconds for ~100K inodes.
        assert!(
            elapsed_ms < 10_000,
            "create_tree took {} ms (> 10s) for {} inodes",
            elapsed_ms,
            total_inodes
        );

        Ok(())
    }
    #[test]
    fn read_cache_batch_locations_preserve_inline_precedence() -> CommonResult<()> {
        use crate::master::meta::BlockMeta;
        let store = new_store("read-cache-locations")?;
        let mut file = InodeFile::new(1234, 0);
        for id in 1..=128 {
            let mut block = BlockMeta::new(id, 4);
            if id == 1 {
                block.locs = Some(vec![BlockLocation::with_id(91)]);
            }
            if id == 2 {
                block.locs = Some(vec![]);
            }
            file.blocks.push(block);
            if id != 128 {
                store.add_block_location(id, BlockLocation::with_id(7))?;
            }
        }
        let expected = file.get_locs(&store)?;
        let actual = store.get_file_locations_with_inline(&file)?;
        assert_eq!(actual.len(), expected.len());
        for (id, locs) in expected {
            let summarize = |locs: &[BlockLocation]| {
                locs.iter()
                    .map(|l| (l.worker_id, l.storage_type))
                    .collect::<Vec<_>>()
            };
            assert_eq!(summarize(&actual[&id]), summarize(&locs));
        }
        assert_eq!(actual[&1][0].worker_id, 91);
        assert!(actual[&2].is_empty());
        assert!(!actual.contains_key(&128));
        Ok(())
    }

    /// Release reader: same inline precedence as `get_locs`, plus every
    /// location-less block listed with `[]`; `get_locs_bytes` is unchanged.
    #[test]
    fn release_locs_list_every_block_and_keep_inline_precedence() -> CommonResult<()> {
        use crate::master::meta::BlockMeta;
        let store = new_store("release-locations")?;
        let mut file = InodeFile::new(1234, 0);
        for id in 1..=300 {
            let mut block = BlockMeta::new(id, 4);
            if id == 1 {
                block.locs = Some(vec![BlockLocation::with_id(91)]);
            }
            if id == 2 {
                block.locs = Some(vec![]);
            }
            file.blocks.push(block);
            // Every third block has no stored location.
            if id > 2 && id % 3 != 0 {
                store.add_block_location(id, BlockLocation::with_id(7))?;
            }
        }
        let read = file.get_locs(&store)?;
        let release = file.get_release_locs(&store)?;

        assert_eq!(release.len(), 300, "every block of the file is listed");
        for (id, locs) in &read {
            assert_eq!(release[id].len(), locs.len(), "block {id}");
        }
        assert_eq!(release[&1][0].worker_id, 91, "inline non-empty wins");
        assert!(release[&2].is_empty(), "inline empty is listed as []");
        for id in (3..=300).filter(|id| id % 3 == 0) {
            assert!(!read.contains_key(&id), "read path omits {id}");
            assert!(release[&id].is_empty(), "release path lists {id} as []");
        }
        let bytes = |m: &HashMap<i64, Vec<BlockLocation>>| {
            m.values().map(|l| l.len() as i64 * 4).sum::<i64>()
        };
        assert_eq!(bytes(&release), bytes(&read), "empty entries free no bytes");
        Ok(())
    }
}
