// Copyright 2026 OPPO.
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

use crate::master::fs::MasterFilesystem;
use crate::master::journal::*;
use crate::master::meta::inode::InodeView::File;
use crate::master::meta::inode::{InodePath, InodeView, EMPTY_PARENT_ID};
use crate::master::meta::InodeId;
use crate::master::{Master, MasterMetrics, MountManager, SyncFsDir};
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsError;
use curvine_model::RenameFlags;
use curvine_raft::proto::raft::{AppliedIndex, FsmState};
use curvine_runtime::common::TimeSpent;
use log::{debug, warn};
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard};

/// Installs journal operations into the metadata store.
///
/// The applier owns the FSM watermarks and the gauges derived from them: the
/// raft-rs loader and the openraft state machine both drive it and keep
/// acknowledgement and replay-skip logic on their own side.
#[derive(Clone)]
pub struct JournalApplier {
    fs_dir: SyncFsDir,
    mnt_mgr: Arc<MountManager>,
    fsm_state: Arc<Mutex<FsmState>>,
    metrics: &'static MasterMetrics,
}

impl JournalApplier {
    pub fn new(
        fs_dir: SyncFsDir,
        mnt_mgr: Arc<MountManager>,
        fsm_state: Arc<Mutex<FsmState>>,
    ) -> CommonResult<Self> {
        Ok(Self {
            fs_dir,
            mnt_mgr,
            fsm_state,
            metrics: Master::get_metrics()?,
        })
    }

    /// Shared handle on the watermarks, for the UFS replay control that reads
    /// them and compares its skip registrations against them.
    pub(crate) fn fsm_state_handle(&self) -> Arc<Mutex<FsmState>> {
        self.fsm_state.clone()
    }

    fn fsm_state(&self) -> CommonResult<MutexGuard<'_, FsmState>> {
        match self.fsm_state.lock() {
            Ok(state) => Ok(state),
            Err(e) => err_box!("fsm_state lock poisoned: {}", e),
        }
    }

    fn publish_metrics(&self, state: &FsmState) {
        self.metrics.journal_applied.set(state.applied.index as i64);
        self.metrics
            .journal_ufs_applied
            .set(state.ufs_applied.index as i64);
    }

    pub fn refresh_metrics(&self) -> CommonResult<()> {
        let state = self.fsm_state()?;
        self.publish_metrics(&state);
        Ok(())
    }

    pub fn fsm_state_snapshot(&self) -> CommonResult<FsmState> {
        Ok(self.fsm_state()?.clone())
    }

    pub fn get_applied(&self) -> CommonResult<AppliedIndex> {
        Ok(self.fsm_state()?.applied.clone())
    }

    /// Publish the metadata watermark one committed entry advanced to.
    pub fn set_applied(&self, applied: AppliedIndex) -> CommonResult<()> {
        let mut state = self.fsm_state()?;
        state.applied = applied;
        self.publish_metrics(&state);
        Ok(())
    }

    /// Replace both watermarks, as an installed snapshot recorded them.
    pub fn set_fsm_state(&self, state: FsmState) -> CommonResult<()> {
        let mut lock = self.fsm_state()?;
        *lock = state;
        self.publish_metrics(&lock);
        Ok(())
    }

    pub fn create_checkpoint(&self, id: u64) -> CommonResult<String> {
        let fs_dir = self.fs_dir.read();
        fs_dir.create_checkpoint(id)
    }

    pub fn validate_checkpoint(&self, dir: &str) -> CommonResult<()> {
        let fs_dir = self.fs_dir.read();
        fs_dir.store.validate_restore_checkpoint(dir)
    }

    /// Replace the metadata store with a checkpoint directory and reserve the
    /// op-id watermark the snapshot carried, under the same write lock so a
    /// concurrent writer cannot allocate an id below the restored watermark.
    ///
    /// An empty checkpoint never replaces populated metadata: a restore from a
    /// zero-byte checkpoint used to surface as FileNotFound after quorum loss
    /// (CurvineIO/curvine#1207).
    ///
    /// Returns `(fs_dir_restore_ms, mount_restore_ms)`.
    pub fn restore_checkpoint(
        &self,
        snapshot_id: u64,
        dir: &str,
        checkpoint_size: u64,
        op_id: u64,
    ) -> CommonResult<(u64, u64)> {
        {
            let fs_dir = self.fs_dir.read();
            let (dir_count, file_count) = fs_dir.get_file_counts();
            if checkpoint_size == 0 && (dir_count > 0 || file_count > 0) {
                return err_box!(
                    "refusing to apply empty snapshot {} at {} ({} bytes) over filesystem with {} files and {} dirs",
                    snapshot_id,
                    dir,
                    checkpoint_size,
                    file_count,
                    dir_count
                );
            }
        }

        let spend = TimeSpent::new();
        {
            let mut fs_dir = self.fs_dir.write();
            let restore_size = if log::log_enabled!(log::Level::Info) {
                checkpoint_size
            } else {
                0
            };
            fs_dir.restore(dir, restore_size)?;
            fs_dir.update_op_id(op_id);
        }
        let fs_ms = spend.used_ms();

        let spend = TimeSpent::new();
        self.mnt_mgr.restore_best_effort();
        let mount_ms = spend.used_ms();
        Ok((fs_ms, mount_ms))
    }

    /// Discard the derived metadata store so the journal can rebuild it.
    pub fn reset_storage(&self) -> CommonResult<()> {
        {
            let mut fs_dir = self.fs_dir.write();
            fs_dir.reset_storage()?;
        }
        self.set_fsm_state(FsmState::default())?;
        self.mnt_mgr.restore_best_effort();
        Ok(())
    }

    pub(crate) fn advance_op_ids(&self, entry: &JournalEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.read();
        fs_dir.update_op_id(entry.op_id());
        if let Some(inode_id) = entry.inode_id() {
            fs_dir.update_last_inode_id(inode_id)?;
        }
        Ok(())
    }

    /// Advance the op-id and inode-id watermarks, then install `entry`.
    pub fn apply_op(&self, entry: &JournalEntry) -> CommonResult<()> {
        self.advance_op_ids(entry)?;
        self.apply_entry(entry.clone())
    }

    pub fn apply_entry(&self, entry: JournalEntry) -> CommonResult<()> {
        debug!("replay entry: {:?}", entry);

        match entry {
            JournalEntry::Mkdir(e) => self.mkdir(e),

            JournalEntry::CreateFile(e) => self.create_file(e),

            JournalEntry::OverWriteFile(e) => self.overwrite_file(e),

            JournalEntry::AddBlock(e) => self.add_block(e),

            JournalEntry::CompleteFile(e) => self.complete_file(e),

            JournalEntry::Rename(e) => self.rename(e),

            JournalEntry::Delete(e) => self.delete(e),

            JournalEntry::Free(e) => self.free(e),

            JournalEntry::CacheInvalidation(e) => self.cache_invalidation(e),

            JournalEntry::ReopenFile(e) => self.reopen_file(e),

            JournalEntry::Mount(e) => self.mount(e),

            JournalEntry::UnMount(e) => self.unmount(e),

            JournalEntry::SetAttr(e) => self.set_attr(e),

            JournalEntry::Symlink(e) => self.symlink(e),

            JournalEntry::Link(e) => self.link(e),

            JournalEntry::SetLocks(e) => self.set_locks(e),
            JournalEntry::ReleaseWriter(e) => self.release_writer(e),

            JournalEntry::BindMount(e) => self.bind_mount(e),

            JournalEntry::UfsApplied(e) => self.ufs_applied_observed(e),

            JournalEntry::TrashPurge(e) => self.trash_purge(e),

            _ => Ok(()),
        }
    }

    fn trash_purge(&self, entry: TrashPurgeEntry) -> CommonResult<()> {
        debug!(
            "TrashPurge: entry={} paths={}",
            entry.entry,
            entry.paths.len()
        );

        let mut fs_dir = self.fs_dir.write();
        let res = fs_dir.purge_paths(&entry.paths, entry.mtime)?;
        debug!(
            "TrashPurge: entry={} removed inodes={} bytes={}",
            entry.entry, res.inodes, res.bytes
        );
        Ok(())
    }

    fn cache_invalidation(&self, entry: CacheInvalidationEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        fs_dir.store.apply_cache_invalidations(entry.inodes)
    }

    fn mkdir(&self, entry: MkdirEntry) -> CommonResult<()> {
        self.replay_create(entry.op_id, &entry.path, entry.dir.parent_id, |name| {
            InodeView::new_dir(name, entry.dir)
        })
    }

    fn create_file(&self, entry: CreateFileEntry) -> CommonResult<()> {
        self.replay_create(entry.op_id, &entry.path, entry.file.parent_id, |name| {
            InodeView::new_file(name, entry.file)
        })
    }

    fn replay_create(
        &self,
        op_id: u64,
        path: &str,
        expected_parent: i64,
        make_child: impl FnOnce(String) -> InodeView,
    ) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store)?;
        // add_child assigns the resolved parent's ID and apply_add persists the
        // edge. Check the journal identity before either can change the tree.
        let parent = inp.get_inode(-2);
        let valid_parent = match &parent {
            Some(parent) => {
                parent.is_dir()
                    && (expected_parent == EMPTY_PARENT_ID || parent.id() == expected_parent)
            }
            None => inp.is_root() && expected_parent == EMPTY_PARENT_ID,
        };
        if !valid_parent {
            return err_box!(
                "Cannot replay create op_id={} path={}: expected_parent={} resolved_parent={:?} resolved_depth={}/{} first_missing={:?}",
                op_id, path, expected_parent, parent.as_ref().map(|p| p.id()),
                inp.existing_len(), inp.len(), inp.get_components().get(inp.existing_len())
            );
        }
        let child = make_child(inp.name().to_string());
        if let Some(existing) = inp.get_last_inode() {
            if existing.id() == child.id() && existing.is_dir() == child.is_dir() {
                return Ok(());
            }
            return err_box!(
                "Conflicting replay create op_id={} path={}: recorded inode={} dir={}, existing inode={} dir={}",
                op_id, path, child.id(), child.is_dir(), existing.id(), existing.is_dir()
            );
        }
        fs_dir.add_last_inode(inp, child)?;
        Ok(())
    }

    fn reopen_file(&self, entry: ReopenFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;

        let mut inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("reopen_file: file not found: {:?}", entry);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();
        let _ = mem::replace(file, entry.file);

        fs_dir
            .store
            .apply_reopen_file(inode.as_ref(), &writers_before)?;

        Ok(())
    }

    fn overwrite_file(&self, entry: OverWriteFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;

        let mut inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("overwrite_file: file not found: {:?}", entry);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();
        let _ = mem::replace(file, entry.file);

        fs_dir
            .store
            .apply_overwrite_file(inode.as_ref(), &writers_before)?;

        Ok(())
    }

    fn add_block(&self, entry: AddBlockEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();

        let inode_id = entry.blocks.first().map(|v| InodeId::get_id(v.id));

        let mut inode = match MasterFilesystem::resolve_file_inode(&fs_dir, &entry.path, inode_id) {
            Ok(v) => v,
            Err(e) => {
                warn!("add_block: file not found: {:?} {}", entry, e);
                return Ok(());
            }
        };
        let file = inode.as_file_mut()?;
        let _ = mem::replace(&mut file.blocks, entry.blocks);
        // The entry does not carry the block allocator. Without this a
        // promoted follower reissues a block id the file already holds.
        file.advance_next_seq_from_blocks();
        fs_dir
            .store
            .apply_new_block(inode.as_ref(), &entry.commit_block)?;

        Ok(())
    }

    fn complete_file(&self, entry: CompleteFileEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();

        let mut inode =
            match MasterFilesystem::resolve_file_inode(&fs_dir, &entry.path, Some(entry.file.id)) {
                Ok(v) => v,
                Err(e) => {
                    warn!("complete_file: file not found: {:?} {}", entry, e);
                    return Ok(());
                }
            };
        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();

        let _ = mem::replace(file, entry.file);
        // Update block location
        fs_dir
            .store
            .apply_complete_file(inode.as_ref(), &writers_before, &entry.commit_blocks)?;

        Ok(())
    }

    pub(crate) fn rename(&self, entry: RenameEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let entry_src = entry.src;
        let src_inp = InodePath::resolve(fs_dir.root_ptr(), &entry_src, &fs_dir.store)?;
        let dst_inp = InodePath::resolve(fs_dir.root_ptr(), entry.dst, &fs_dir.store)?;
        if src_inp.get_last_inode().is_none() {
            warn!("Rename: source path not found: {}", entry_src);
            return Ok(());
        }
        fs_dir.unprotected_rename(
            &src_inp,
            &dst_inp,
            entry.mtime,
            RenameFlags::new(entry.flags),
            if RenameFlags::new(entry.flags).exchange_mode()
                && entry.src_inode_id != 0
                && entry.dst_inode_id != 0
            {
                Some((entry.src_inode_id, entry.dst_inode_id))
            } else {
                None
            },
        )?;

        Ok(())
    }

    pub(crate) fn delete(&self, entry: DeleteEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let entry_path = entry.path;
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry_path, &fs_dir.store)?;
        if inp.get_last_inode().is_none() {
            warn!("Delete: path not found: {}", entry_path);
            return Ok(());
        }
        fs_dir.unprotected_delete(&inp, entry.mtime)?;
        Ok(())
    }

    pub(crate) fn free(&self, entry: FreeEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;
        let Some(inode) = inp.get_last_inode() else {
            warn!("Free: path not found: {:?}", entry);
            return Ok(());
        };
        fs_dir.unprotected_free(inode, entry.mtime, entry.recursive)?;
        Ok(())
    }

    pub(crate) fn mount(&self, entry: MountEntry) -> CommonResult<()> {
        self.mnt_mgr.unprotected_add_mount(entry.info.clone())?;

        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_store_mount(entry.info)?;
        Ok(())
    }

    pub(crate) fn bind_mount(&self, entry: MountEntry) -> CommonResult<()> {
        self.mnt_mgr
            .unprotected_add_bind_mount(entry.info.clone())?;

        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_store_bind_mount(entry.info)?;
        Ok(())
    }

    pub(crate) fn unmount(&self, entry: UnMountEntry) -> CommonResult<()> {
        if !self.mnt_mgr.has_mounted(entry.id)? {
            warn!("Unmount: id already unmounted: {:?}", entry);
            return Ok(());
        }
        self.mnt_mgr.unprotected_umount_by_id(entry.id)?;
        let mut fs_dir = self.fs_dir.write();
        fs_dir.unprotected_unmount(entry.id)?;
        Ok(())
    }

    pub(crate) fn set_attr(&self, entry: SetAttrEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &entry.path, &fs_dir.store)?;
        let last_inode = match inp.get_last_inode() {
            Some(v) => v,
            None => {
                warn!("SetAttr: path not found: {:?}", entry);
                return Ok(());
            }
        };

        fs_dir.unprotected_set_attr(last_inode, entry.opts)?;
        Ok(())
    }

    pub(crate) fn symlink(&self, entry: SymlinkEntry) -> CommonResult<()> {
        let link_path = entry.link;
        let mut fs_dir = self.fs_dir.write();
        let inp = InodePath::resolve(fs_dir.root_ptr(), &link_path, &fs_dir.store)?;
        match fs_dir.unprotected_symlink(inp, entry.new_inode, entry.force) {
            Ok(_) => Ok(()),
            Err(FsError::FileAlreadyExists(_)) => {
                warn!("Symlink: file already exists: {:?}", link_path);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn link(&self, entry: LinkEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        let old_path = InodePath::resolve(fs_dir.root_ptr(), &entry.src_path, &fs_dir.store)?;
        let new_path = InodePath::resolve(fs_dir.root_ptr(), &entry.dst_path, &fs_dir.store)?;

        let original_inode_id = match old_path.get_last_inode() {
            Some(inode) => inode.id(),
            None => {
                warn!("Link: source path not found: {:?}", entry);
                return Ok(());
            }
        };

        if let Some(mut inode_ptr) = old_path.get_last_inode() {
            if let File(_) = inode_ptr.as_mut() {
                inode_ptr.incr_nlink(entry.mtime);
            }
        }

        match fs_dir.unprotected_link(new_path, original_inode_id, entry.mtime as u64) {
            Ok(_) => Ok(()),
            Err(FsError::FileAlreadyExists(_)) => {
                warn!("Link: dst_path already exists: {:?}", entry);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn set_locks(&self, entry: SetLocksEntry) -> CommonResult<()> {
        let fs_dir = self.fs_dir.write();
        let before = fs_dir.store.get_locks(entry.ino)?.session_owned_clients();
        fs_dir
            .store
            .apply_set_locks(entry.ino, &before, &entry.locks)
    }

    pub(crate) fn release_writer(&self, entry: ReleaseWriterEntry) -> CommonResult<()> {
        let mut fs_dir = self.fs_dir.write();
        fs_dir.release_writer(entry.ino, &entry.client)?;
        Ok(())
    }

    pub(crate) fn ufs_applied_observed(&self, entry: UfsAppliedEntry) -> CommonResult<()> {
        let mut lock = self.fsm_state()?;
        if entry.index <= lock.ufs_applied.index {
            return Ok(());
        }
        lock.ufs_applied = AppliedIndex {
            op_id: entry.op_id,
            rpc_id: entry.rpc_id,
            term: entry.term,
            index: entry.index,
        };
        self.publish_metrics(&lock);
        Ok(())
    }

    /// Advance `ufs_applied` as the UFS replayer catches up.
    pub(crate) fn advance_ufs_applied(&self, applied: AppliedIndex) -> CommonResult<()> {
        let mut state = self.fsm_state()?;
        if applied.index >= state.ufs_applied.index {
            state.ufs_applied = applied;
        }
        self.publish_metrics(&state);
        Ok(())
    }
}
