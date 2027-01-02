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

use crate::master::fs::{BlockInodeState, DeleteResult, ReplicaRole, WorkerManager};
use crate::master::journal::{JournalEntry, JournalWriter};
use crate::master::meta::inode::ttl::TtlBucketList;
use crate::master::meta::inode::InodeView::{Dir, File, FileEntry};
use crate::master::meta::inode::*;
use crate::master::meta::store::{
    InodeStore, LinkAliases, PurgeItem, PurgeTarget, RocksInodeStore,
};
use crate::master::meta::{trash, BlockMeta, InodeId, LockValidity};
use crate::master::quota::eviction::evictor::Evictor;
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, err_ext, try_option, CommonResult};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_error::{MAX_FILE_BLOCKS, MAX_FILE_SIZE};
use curvine_model::{
    BlockLocation, CommitBlock, CreateFileOpts, ExtendedBlock, FileAllocOpts, FileLock, FileStatus,
    FreeResult, LeaderSnapshotInfo, ListOptions, ListResult, MkdirOpts, MountInfo, RenameFlags,
    SetAttrOpts, TrashEntry, TtlAction, WorkerAddress, INTERNAL_CTIME_XATTR,
};
use curvine_runtime::common::{LocalTime, TimeSpent};
use curvine_runtime::sync::AtomicCounter;
use log::{debug, info, warn};
use std::collections::{HashMap, HashSet, LinkedList};
use std::mem;
use std::sync::Arc;

const MODE_SETGID: u32 = 0o2000;

/// Note: The modification operation uses &mut self, which is a necessary improvement. We use the unsafe API to perform modifications.
pub struct FsDir {
    pub(crate) root_dir: InodeView,
    pub(crate) inode_id: InodeId,
    pub(crate) store: InodeStore,
    pub(crate) journal_writer: Arc<JournalWriter>,
    pub(crate) evictor: Arc<dyn Evictor>,
    pub(crate) op_id: AtomicCounter,
    /// Bumped whenever a snapshot restore replaces the in-memory tree. A
    /// journal batch carries the value it saw while its handler mutated the
    /// tree; the leader skips replaying it only while this is unchanged.
    preapply_epoch: AtomicCounter,
    /// Width of the `/.Trash/<checkpoint>` directories new entries land in.
    pub(crate) trash_checkpoint_ms: i64,
    /// The extra names that share an inode, keyed by inode id.
    ///
    /// [`Self::link`] stores every additional name as a `FileEntry` edge, while
    /// the inode itself records only its canonical `(parent, name)`. That is
    /// enough to walk up from a live canonical edge, but not when the canonical
    /// name is unlinked and an alias survives: a file handle still names a live
    /// file and must resolve ([`Self::resolve_live_inode_path`]).
    ///
    /// Each recorded edge is a hint. It is re-proved against the parent's live
    /// edge before it is used, so a stale entry can never name another inode.
    /// A restore derives the map while it builds the tree: an edge is recorded
    /// when it names a file but is not the canonical name the file's record
    /// stores, so single-link files cost nothing and databases written before
    /// the map existed need no migration.
    link_aliases: LinkAliases,
}

#[derive(Default)]
pub(crate) struct CacheInvalidationResult {
    pub delete_result: DeleteResult,
    pub invalidated_block_ids: HashSet<i64>,
    /// Number of UFS-backed files whose cache copy was invalidated to UFS-only.
    pub invalidated_files: usize,
}

impl CacheInvalidationResult {
    pub(crate) fn extend(&mut self, other: Self) {
        self.delete_result.inodes += other.delete_result.inodes;
        for (block_id, locations) in other.delete_result.blocks {
            self.delete_result
                .blocks
                .entry(block_id)
                .or_default()
                .extend(locations);
        }
        self.invalidated_block_ids
            .extend(other.invalidated_block_ids);
        self.invalidated_files += other.invalidated_files;
    }
}

// One path claimed by a purge batch. Kept until the store batch commits so the
// in-memory tree can be updated with the same state that was persisted.
// The claimed child is not kept as a pointer: `InodePath::resolve` hydrates a
// terminal `FileEntry` into an owned inode that is freed when the path drops.
struct PurgeClaim {
    parent: InodePtr,
    child_id: i64,
    name: String,
    expired: bool,
    is_dir: bool,
    dir_meta: Option<InodeView>,
}

// One page of a trash listing. `next` is the sort key of the last scanned
// entry and is set only when more names remain, so the caller can resume
// without rescanning what it already received.
pub struct TrashListing {
    pub entries: Vec<TrashEntry>,
    pub next: Option<trash::TrashCursor>,
}

#[derive(Debug)]
pub struct RestoredTrashEntry {
    pub dst: String,
    pub status: FileStatus,
    pub replaced: Option<DeleteResult>,
}

#[derive(Debug, Clone)]
pub(crate) struct ReplicationBlockState {
    pub replicas: u8,
    pub locations: Vec<BlockLocation>,
}

impl ReplicationBlockState {
    pub(crate) fn needs_replica(&self, workers: &WorkerManager) -> bool {
        workers.counted_replicas(&self.locations) < usize::from(self.replicas)
    }
}

/// One bounded page of a low-cost trash scan. Only expired entry paths are
/// materialized; `next_after` is the cursor for the next page, or `None` when
/// the bin has been fully scanned.
#[derive(Debug, Default)]
pub struct TrashScanPage {
    pub paths: Vec<String>,
    pub next_after: Option<String>,
}

impl FsDir {
    pub fn new(
        conf: &ClusterConf,
        journal_writer: Arc<JournalWriter>,
        ttl_bucket_list: Arc<TtlBucketList>,
        evictor: Arc<dyn Evictor>,
    ) -> FsResult<Self> {
        let db_conf = conf.db_conf();

        let store = RocksInodeStore::new(db_conf, conf.format_master)?;
        let state = InodeStore::new(store, ttl_bucket_list)?;
        let (last_inode_id, root_dir) = state.create_blank_tree()?;

        let fs_dir = Self {
            root_dir,
            inode_id: InodeId::new(),
            store: state,
            journal_writer,
            evictor,
            op_id: AtomicCounter::new(0),
            preapply_epoch: AtomicCounter::new(0),
            trash_checkpoint_ms: conf
                .master
                .trash_checkpoint_interval_ms()
                .min(i64::MAX as u64) as i64,
            link_aliases: HashMap::new(),
        };
        fs_dir.update_last_inode_id(last_inode_id)?;

        Ok(fs_dir)
    }

    // Create root directory
    pub fn create_root() -> InodeView {
        InodeView::new_dir(ROOT_INODE_NAME.to_string(), InodeDir::new(ROOT_INODE_ID, 0))
    }

    pub fn root_ptr(&self) -> InodePtr {
        InodePtr::from_ref(&self.root_dir)
    }

    pub fn root_dir(&self) -> &InodeView {
        &self.root_dir
    }

    /// Record that `name` under `parent_id` is an extra link to `inode_id`.
    fn record_link_alias(&mut self, inode_id: i64, parent_id: i64, name: &str) {
        let aliases = self.link_aliases.entry(inode_id).or_default();
        if !aliases.iter().any(|(p, n)| *p == parent_id && n == name) {
            aliases.push((parent_id, name.to_string()));
        }
    }

    /// Drop a recorded alias edge, and the inode's entry once it names none.
    fn forget_link_alias(&mut self, inode_id: i64, parent_id: i64, name: &str) {
        if let Some(aliases) = self.link_aliases.get_mut(&inode_id) {
            aliases.retain(|(p, n)| !(*p == parent_id && n == name));
            if aliases.is_empty() {
                self.link_aliases.remove(&inode_id);
            }
        }
    }

    /// Whether `name` under `parent_id` is a recorded extra link of `inode_id`
    /// rather than its canonical name.
    fn is_link_alias(&self, inode_id: i64, parent_id: i64, name: &str) -> bool {
        self.link_aliases
            .get(&inode_id)
            .is_some_and(|aliases| aliases.iter().any(|(p, n)| *p == parent_id && n == name))
    }

    /// The canonical `(parent, name)` the store records for `inode_id`.
    fn canonical_name(&self, inode_id: i64) -> CommonResult<Option<(i64, String)>> {
        let Some(inode) = self.store.get_inode(inode_id, None)? else {
            return Ok(None);
        };
        let parent_id = match &inode {
            Dir(dir) => dir.parent_id(),
            File(file) => file.parent_id(),
            FileEntry(_) => return Ok(None),
        };
        Ok(Some((parent_id, inode.name().to_string())))
    }

    /// The canonical name of `inode_id` when `name` under `parent_id` is one of
    /// its extra links, read before a rename or exchange moves that link.
    ///
    /// Moving a link rewrites the inode record under the link's new name, so the
    /// new name becomes canonical and the old canonical name becomes an extra
    /// link. The tree cannot tell: a resolved path never ends at a `FileEntry`.
    /// `None` when `name` is not a recorded alias.
    fn canonical_name_before_link_move(
        &self,
        inode_id: i64,
        parent_id: i64,
        name: &str,
    ) -> CommonResult<Option<(i64, String)>> {
        if self.is_link_alias(inode_id, parent_id, name) {
            self.canonical_name(inode_id)
        } else {
            Ok(None)
        }
    }

    /// Keep the alias map honest after a rename or exchange moved the extra link
    /// `name` under `parent_id` onto `new_name` under `new_parent`, which made
    /// that the canonical name of `inode_id`. The moved name stops being an
    /// alias. The former canonical name becomes one if it still names the
    /// inode, unless the link moved onto it and it is canonical again.
    fn retire_moved_link_alias(
        &mut self,
        inode_id: i64,
        (parent_id, name): (i64, &str),
        (new_parent, new_name): (i64, &str),
        former_canonical: (i64, String),
    ) -> CommonResult<()> {
        self.forget_link_alias(inode_id, parent_id, name);
        let (former_parent, former_name) = former_canonical;
        if (former_parent, former_name.as_str()) != (new_parent, new_name)
            && self.store.get_child_id(former_parent, &former_name)? == Some(inode_id)
        {
            self.record_link_alias(inode_id, former_parent, &former_name);
        }
        Ok(())
    }

    /// The aliases recorded for `inode_id`, in recording order.
    #[cfg(test)]
    pub(crate) fn link_aliases_of(&self, inode_id: i64) -> Vec<(i64, String)> {
        self.link_aliases
            .get(&inode_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Every recorded alias as `(inode, parent, name)`, sorted: the map's
    /// content, independent of recording order.
    #[cfg(test)]
    pub(crate) fn all_link_aliases(&self) -> Vec<(i64, i64, String)> {
        let mut all: Vec<_> = self
            .link_aliases
            .iter()
            .flat_map(|(id, names)| names.iter().map(|(p, n)| (*id, *p, n.clone())))
            .collect();
        all.sort();
        all
    }

    /// The first recorded alias whose edge still names `inode_id`.
    ///
    /// The edge is read from the parent that records it, so the answer is a
    /// proven live name rather than a remembered one. An inode with aliases in
    /// several directories answers with whichever was recorded first; the
    /// export's own scope check still decides whether that name is in scope.
    fn live_link_alias(&self, inode_id: i64) -> CommonResult<Option<(i64, String)>> {
        for (parent_id, name) in self.link_aliases.get(&inode_id).into_iter().flatten() {
            if self.store.get_child_id(*parent_id, name)? == Some(inode_id) {
                return Ok(Some((*parent_id, name.clone())));
            }
        }
        Ok(None)
    }

    fn next_inode_id(&self) -> FsResult<i64> {
        let id = self.inode_id.next()?;
        Ok(id)
    }

    pub fn next_op_id(&self) -> u64 {
        self.op_id.next()
    }

    /// Rebuild the absolute path of an inode by walking parent_id links.
    ///
    /// Used when an RPC addresses a file by inode id: the caller-supplied path may be
    /// stale after rename, but journal / FileStatus / UFS export still need the current path.
    pub fn get_inode_path(&self, inode_id: i64) -> FsResult<String> {
        if inode_id == ROOT_INODE_ID {
            return Ok("/".to_string());
        }

        let mut current_id = inode_id;
        let mut components = Vec::new();
        let mut visited = Vec::new();

        while current_id != ROOT_INODE_ID {
            if visited.contains(&current_id) {
                return err_box!("Cycle detected while resolving inode path {}", inode_id);
            }
            visited.push(current_id);

            let inode_view = match self.store.get_inode(current_id, None)? {
                Some(inode_view) => inode_view,
                None => {
                    return err_ext!(FsError::file_not_found(format!(
                        "inode_id={} (missing ancestor {})",
                        inode_id, current_id
                    )));
                }
            };

            match &inode_view {
                File(f) => {
                    components.push(f.name.clone());
                    current_id = f.parent_id();
                }
                Dir(d) => {
                    components.push(d.name.clone());
                    current_id = d.parent_id();
                }
                FileEntry(e) => {
                    // Top-level inode CF should not store FileEntry rows; a truncated
                    // name-only path would be unsafe for UFS mount selection.
                    return err_box!(
                        "Cannot resolve path for inode {}: unexpected FileEntry '{}'",
                        inode_id,
                        e.name
                    );
                }
            }
        }

        components.reverse();
        Ok(format!("/{}", components.join("/")))
    }

    /// Rebuild the current absolute path of an inode by walking parent links and
    /// proving every edge is still the edge its parent directory stores.
    ///
    /// [`Self::get_inode_path`] trusts the parent links recorded on the inodes.
    /// An unlink removes the parent's edge but leaves the child's own
    /// `parent_id`/`name` pointing at the deleted entry, so a later rename or
    /// create at that name can make the recorded path describe a *different*
    /// inode. A file handle must never follow that: this variant reads the
    /// parent's live edge for each step and fails instead of guessing.
    ///
    /// Errors distinguish the two export verdicts:
    /// * `FsError::file_not_found` when an inode or ancestor no longer exists.
    /// * `FsError::file_expired` when the chain cannot be proven — a dangling
    ///   edge (unlinked, trashed out of scope or re-parented by a bind view),
    ///   a cycle, or a chain longer than `max_depth`.
    pub fn resolve_live_inode_path(&self, inode_id: i64, max_depth: usize) -> FsResult<String> {
        if inode_id == ROOT_INODE_ID {
            return Ok("/".to_string());
        }

        let mut current_id = inode_id;
        let mut components = Vec::new();
        let mut visited = HashSet::new();

        for _ in 0..=max_depth {
            if current_id == ROOT_INODE_ID {
                components.reverse();
                return Ok(format!("/{}", components.join("/")));
            }

            if !visited.insert(current_id) {
                return err_ext!(FsError::file_expired(format!(
                    "inode_id={} (cycle in parent chain)",
                    inode_id
                )));
            }

            let inode_view = match self.store.get_inode(current_id, None)? {
                Some(inode_view) => inode_view,
                None => {
                    return err_ext!(FsError::file_not_found(format!(
                        "inode_id={} (missing ancestor {})",
                        inode_id, current_id
                    )));
                }
            };

            // `InodeView` carries the parent link in its payload, and a FileEntry
            // placeholder is a link edge rather than a node with ancestry.
            let parent_id = match &inode_view {
                Dir(dir) => dir.parent_id(),
                File(file) => file.parent_id(),
                FileEntry(_) => {
                    return err_ext!(FsError::file_expired(format!(
                        "inode_id={} (unexpected FileEntry '{}')",
                        inode_id,
                        inode_view.name()
                    )))
                }
            };
            if parent_id <= 0 {
                return err_ext!(FsError::file_expired(format!(
                    "inode_id={} (no live parent edge)",
                    inode_id
                )));
            }

            // Proof that the parent still names this inode: a hard link that was
            // never removed satisfies it under its own name, and an unlinked
            // canonical name does not.
            if self.store.get_child_id(parent_id, inode_view.name())? != Some(current_id) {
                return err_ext!(FsError::file_expired(format!(
                    "inode_id={} (edge {}/{} no longer names it)",
                    inode_id,
                    parent_id,
                    inode_view.name()
                )));
            }

            components.push(inode_view.name().to_string());
            current_id = parent_id;
        }

        err_ext!(FsError::file_expired(format!(
            "inode_id={} (ancestor chain exceeds {} levels)",
            inode_id, max_depth
        )))
    }

    /// [`Self::resolve_live_inode_path`], except a target whose canonical name
    /// was unlinked may answer through a surviving hard link.
    ///
    /// The export resolver is the only caller that wants this: a file handle
    /// still names a live inode when an alias kept it alive, and the alias is
    /// proved against its parent's live edge before it is used. A caller that
    /// supplied a path must not reach this — the path it named is exactly what
    /// must not resolve ([`Self::live_link_alias`] documents the proof).
    pub fn resolve_live_inode_path_or_alias(
        &self,
        inode_id: i64,
        max_depth: usize,
    ) -> FsResult<String> {
        match self.resolve_live_inode_path(inode_id, max_depth) {
            Err(err @ FsError::Expired(_)) => match self.live_link_alias(inode_id)? {
                Some((parent_id, name)) => {
                    let parent = self.resolve_live_inode_path(parent_id, max_depth)?;
                    Ok(if parent == "/" {
                        format!("/{}", name)
                    } else {
                        format!("{}/{}", parent, name)
                    })
                }
                None => Err(err),
            },
            other => other,
        }
    }

    pub fn update_op_id(&self, op_id: u64) {
        if op_id > self.op_id.get() {
            self.op_id.set(op_id);
        }
    }

    /// Metadata-restore epoch. It only advances when a snapshot restore
    /// replaces the in-memory tree, because that discards mutations applied
    /// by the leader's handlers before their journal batch committed.
    pub fn preapply_epoch(&self) -> u64 {
        self.preapply_epoch.get()
    }

    pub fn get_ttl_bucket_list(&self) -> Arc<TtlBucketList> {
        self.store.get_ttl_bucket_list()
    }

    pub fn mkdir(&mut self, mut inp: InodePath, opts: MkdirOpts) -> FsResult<InodePath> {
        // Create parent directory
        inp = self.create_parent_dir(inp, opts.parent_opts())?;

        // Create the final directory.
        inp = self.create_single_dir(inp, opts)?;
        Ok(inp)
    }

    // Create the first subdirectory that does not exist.
    // 1. If all directories on the path already exist, skip and return successful.
    // 2. If the parent directory does not exist, an error is returned.
    fn create_single_dir(
        &mut self,
        mut inp: InodePath,
        mut opts: MkdirOpts,
    ) -> FsResult<InodePath> {
        if inp.is_full() || inp.is_root() {
            return Ok(inp);
        }

        let pos = inp.existing_len() - 1;
        let name = inp.get_component(pos + 1)?.to_string();

        if let Some(group) = Self::setgid_parent_group(&inp)? {
            opts.group = group;
            opts.mode |= MODE_SETGID;
        }

        let dir = InodeDir::with_opts(self.next_inode_id()?, LocalTime::mills() as i64, opts);

        inp = self.add_last_inode(inp, InodeView::new_dir(name, dir))?;

        self.journal_writer.log_mkdir(self, &inp)?;

        Ok(inp)
    }

    fn setgid_parent_group(inp: &InodePath) -> FsResult<Option<String>> {
        if inp.existing_len() == 0 {
            return Ok(None);
        }
        let parent_pos = inp.existing_len() as i32 - 1;
        let parent = match inp.get_inode(parent_pos) {
            Some(parent) => parent,
            None => return Ok(None),
        };
        let acl = parent.as_ref().acl()?;
        if acl.mode & MODE_SETGID != 0 {
            Ok(Some(acl.group.clone()))
        } else {
            Ok(None)
        }
    }

    // Create all previous directories that may be missing on the path.
    fn create_parent_dir(&mut self, mut inp: InodePath, opts: MkdirOpts) -> FsResult<InodePath> {
        let mut index = inp.existing_len();

        // The parent directory already exists and does not need to be created.
        if inp.is_full() || index + 1 >= inp.len() {
            return Ok(inp);
        }

        while index <= inp.len() - 2 {
            inp = self.create_single_dir(inp, opts.clone())?;
            index += 1;
        }

        Ok(inp)
    }

    // Delete files or directories
    pub fn delete(&mut self, inp: &InodePath, recursive: bool) -> FsResult<DeleteResult> {
        let op_ms = LocalTime::mills();

        if inp.is_root() {
            return err_box!("The root is not allowed to be deleted");
        }

        if inp.is_empty() || inp.get_last_inode().is_none() {
            return err_ext!(FsError::file_not_found(inp.path()));
        }

        if !inp.is_empty_dir() && !recursive {
            return err_ext!(FsError::dir_not_empty(inp.path()));
        }

        let del_res = self.unprotected_delete(inp, op_ms as i64)?;
        self.journal_writer
            .log_delete(self, inp.canonical_path(), op_ms as i64)?;

        Ok(del_res)
    }

    pub(crate) fn unprotected_delete(
        &mut self,
        inp: &InodePath,
        mtime: i64,
    ) -> FsResult<DeleteResult> {
        let target = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_box!("Path not exists: {}", inp.path()),
        };

        let mut parent = match inp.get_inode(-2) {
            Some(v) => v,
            None => return err_box!("Abnormal data status"),
        };
        let child = target.as_ref();
        let child_name = inp.name();

        // Read before the deletion: the pointer into `inp`'s inodes is dead
        // afterwards. A removed extra link stops naming its inode. Ask the alias
        // map rather than the node: a resolved path never ends at a `FileEntry`,
        // so the node is the linked inode itself. The canonical edge of a
        // still-linked inode is deliberately kept, because losing it is what
        // leaves the surviving alias worth resolving.
        let parent_id = parent.as_ref().id();
        let removed_alias = self
            .is_link_alias(child.id(), parent_id, child_name)
            .then(|| (child.id(), parent_id, child_name.to_string()));

        // Handle different types of nodes.
        // An already-expired parent TTL must keep its mtime: the checker can
        // delete child files first, and bumping mtime would un-expire the
        // directory for the rest of the same cleanup pass.
        // Evaluate expiry at this delete's `mtime` so journal replay matches the
        // leader. `expiration_ms` can fail (e.g. FileEntry); never fail the delete.
        match parent.as_ref().expiration_ms() {
            Ok(Some(exp)) if mtime > exp => {}
            _ => parent.update_mtime(mtime),
        }

        let del_res = match child {
            File(f) => {
                if f.nlink() > 1 {
                    let target_inode = target.clone();
                    if let File(ref mut nf) = target_inode.as_mut() {
                        nf.decrement_nlink(mtime);
                    }
                    self.store
                        .apply_unlink(parent.as_ref(), child, child_name, mtime)?
                } else {
                    // This is the last link, delete the inode
                    self.store
                        .apply_delete(parent.as_ref(), child, child_name, mtime)?
                }
            }
            FileEntry(e) => {
                // This is a link entry, just remove the directory entry
                // The actual inode's nlink count should be decremented
                self.store.apply_unlink_file_entry(
                    parent.as_ref(),
                    child,
                    child_name,
                    e.id,
                    mtime,
                )?
            }
            Dir(_) => {
                parent.dec_nlink(mtime);
                // Directories are always deleted
                self.store
                    .apply_delete(parent.as_ref(), child, child_name, mtime)?
            }
        };

        // After deletion occurs, the target address cannot be used.
        let _ = parent.delete_child(child.id(), child_name)?;
        if let Some((inode_id, parent_id, name)) = removed_alias {
            self.forget_link_alias(inode_id, parent_id, &name);
        }
        Ok(del_res)
    }

    /// Removes the given paths without journaling one record per path.
    ///
    /// The trash purger supplies bounded, leaf-first batches, so every listed
    /// path is a file or a directory the earlier paths of the same batch empty.
    /// The whole batch is staged in one store write batch: either all listed
    /// paths are removed or none is, so a failure never leaves paths durable
    /// without the block locations they returned.
    ///
    /// Paths that no longer resolve are skipped, which keeps a replayed batch
    /// idempotent. A directory that still holds children after the paths
    /// already claimed in this batch is skipped as well, so a purge never
    /// removes inodes the batch did not list.
    pub fn purge_paths(&mut self, paths: &[String], mtime: i64) -> FsResult<DeleteResult> {
        let mut claims: Vec<PurgeClaim> = Vec::new();
        // (parent id, name) pairs already claimed, so a duplicated path is not
        // counted twice.
        let mut claimed: HashSet<(i64, String)> = HashSet::new();
        // Children claimed per directory: a later directory entry in the same
        // batch is empty once these paths are gone.
        let mut pending: HashMap<i64, HashSet<String>> = HashMap::new();
        // Parent metadata staged once per directory, with this batch's mtime
        // and nlink updates applied.
        let mut parents: HashMap<i64, InodeView> = HashMap::new();

        for path in paths {
            // A missing path resolves to a truncated InodePath and is skipped
            // below; an error here is a store failure, not a missing path, and
            // must fail replay instead of advancing past an undeleted inode.
            let inp = InodePath::resolve(self.root_ptr(), path, &self.store)?;

            let Some(child) = inp.get_last_inode() else {
                debug!("purge: skip vanished path {}", path);
                continue;
            };
            let Some(parent) = inp.get_inode(-2) else {
                return err_box!("purge: path {} has no parent directory", path);
            };
            let name = inp.name().to_string();
            if claimed.contains(&(parent.id(), name.clone())) {
                continue;
            }

            let is_dir = child.as_ref().is_dir();
            if let Dir(dir) = child.as_ref() {
                let removed = pending.get(&child.id()).map_or(0, HashSet::len);
                if dir.children_len() > removed {
                    warn!(
                        "purge: skip non-empty directory {} ({} unlisted children)",
                        path,
                        dir.children_len() - removed
                    );
                    continue;
                }
            }

            let parent_meta = parents
                .entry(parent.id())
                .or_insert_with(|| parent.as_ref().clone_metadata());
            let expired = matches!(parent_meta.expiration_ms(), Ok(Some(exp)) if mtime > exp);
            if !expired {
                parent_meta.update_mtime(mtime);
            }
            if is_dir {
                parent_meta.dec_nlink(mtime);
            }

            let dir_meta = if is_dir {
                Some(child.as_ref().clone_metadata())
            } else {
                None
            };

            claimed.insert((parent.id(), name.clone()));
            pending.entry(parent.id()).or_default().insert(name.clone());
            claims.push(PurgeClaim {
                parent,
                child_id: child.id(),
                name,
                expired,
                is_dir,
                dir_meta,
            });
        }

        if claims.is_empty() {
            return Ok(DeleteResult::new());
        }

        let items = claims
            .iter()
            .map(|claim| PurgeItem {
                parent: parents[&claim.parent.id()].clone_metadata(),
                target: match claim.dir_meta {
                    Some(ref dir) => PurgeTarget::Dir(dir.clone()),
                    None => PurgeTarget::File(claim.child_id),
                },
                name: claim.name.clone(),
            })
            .collect();

        // The store batch is the only durable change; the in-memory tree and
        // file counts are published only after it commits.
        let total = self.store.apply_purge(items, mtime)?;

        for claim in claims {
            let parent = claim.parent.as_mut();
            // Re-read the live child: a hydrated `FileEntry` copy was already
            // freed with its InodePath, and only a tree-resident file inode
            // holds the shared nlink.
            if let Some(child) = parent.get_child_ptr(&claim.name) {
                // Files keep their shared inode when other names still link to it.
                if matches!(child.as_ref(), File(f) if f.nlink() > 1) {
                    child.as_mut().dec_nlink(mtime);
                }
            }

            if !claim.expired {
                parent.update_mtime(mtime);
            }
            if claim.is_dir {
                parent.dec_nlink(mtime);
            }
            // The store batch already committed, so the child is gone from the
            // durable tree. Aborting here would drop `total`, and the block
            // locations it carries could then never be released; report the
            // in-memory divergence instead of losing the reclamation.
            if let Err(e) = parent.delete_child(claim.child_id, &claim.name) {
                warn!(
                    "purge: {} is deleted from the store but could not be dropped from the in-memory tree: {}",
                    claim.name, e
                );
            }
        }

        Ok(total)
    }

    pub fn free(&mut self, inp: &InodePath, recursive: bool) -> FsResult<FreeResult> {
        let op_ms = LocalTime::mills() as i64;

        if inp.is_root() {
            return err_box!("The root is not allowed to be free");
        }

        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        let free_res = self.unprotected_free(inode, op_ms, recursive)?;
        self.journal_writer
            .log_free(self, inp.canonical_path(), op_ms, recursive)?;

        Ok(free_res)
    }

    pub(crate) fn unprotected_free(
        &mut self,
        inode: InodePtr,
        mtime: i64,
        recursive: bool,
    ) -> FsResult<FreeResult> {
        let mut free_res = FreeResult::default();
        let mut change_inodes = vec![];

        let mut stack = LinkedList::new();
        stack.push_back(inode);
        while let Some(inode) = stack.pop_front() {
            match inode.as_mut() {
                FileEntry(e) => {
                    if let Some(store_inode) = self.store.get_inode(e.id, Some(&e.name))? {
                        stack.push_back(InodePtr::from_owned(store_inode));
                    }
                }

                Dir(d) => {
                    if recursive {
                        for child in d.children_iter() {
                            stack.push_back(InodePtr::from_ref(child));
                        }
                    }
                }

                File(f) => {
                    let locs = f.get_release_locs(&self.store)?;
                    let bytes = f.get_locs_bytes(&locs);
                    if f.free(mtime) {
                        free_res.add(bytes, locs);
                        change_inodes.push(inode.as_ref().clone());
                    }
                }
            }
        }

        self.store.apply_free(change_inodes)?;
        Ok(free_res)
    }

    pub fn rename(
        &mut self,
        src_inp: &InodePath,
        dst_inp: &InodePath,
        flags: RenameFlags,
    ) -> FsResult<Option<DeleteResult>> {
        let op_ms = LocalTime::mills() as i64;
        self.rename_with_mtime(src_inp, dst_inp, flags, op_ms)
    }

    /// Rename with an explicit operation timestamp. Internal moves that store
    /// the timestamp on the inode (trash) or derive a name from it reuse the
    /// same value that the journal records, so replay is bit-identical.
    pub(crate) fn rename_with_mtime(
        &mut self,
        src_inp: &InodePath,
        dst_inp: &InodePath,
        flags: RenameFlags,
        op_ms: i64,
    ) -> FsResult<Option<DeleteResult>> {
        let exchange_pre_swap_ids = if flags.exchange_mode() {
            let src_id = src_inp
                .get_last_inode()
                .map(|inode| inode.id())
                .unwrap_or(0);
            let dst_id = dst_inp
                .get_last_inode()
                .map(|inode| inode.id())
                .unwrap_or(0);
            Some((src_id, dst_id))
        } else {
            None
        };
        let res = self.unprotected_rename(src_inp, dst_inp, op_ms, flags, exchange_pre_swap_ids)?;
        self.journal_writer.log_rename(
            self,
            src_inp.canonical_path(),
            dst_inp.canonical_path(),
            op_ms,
            flags,
            exchange_pre_swap_ids,
        )?;
        Ok(res)
    }

    pub(crate) fn unprotected_rename(
        &mut self,
        src_inp: &InodePath,
        dst_inp: &InodePath,
        mtime: i64,
        flags: RenameFlags,
        exchange_pre_swap_ids: Option<(i64, i64)>,
    ) -> FsResult<Option<DeleteResult>> {
        let src_inode = match src_inp.get_last_inode() {
            None => return err_ext!(FsError::file_not_found(src_inp.path())),
            Some(v) => v,
        };
        // `src_inode` and `src_parent` are raw pointers into the tree, and the
        // delete and the add below move those nodes. The alias update runs after
        // them, so read what it needs while the pointers are still live.
        let src_id = src_inode.id();
        if flags.exchange_mode() {
            self.unprotected_exchange(src_inp, dst_inp, mtime, exchange_pre_swap_ids)?;
            return Ok(None);
        }

        let mut src_parent = match src_inp.get_inode(-2) {
            None => return err_box!("Parent not exists: {}", src_inp.path()),
            Some(v) => v,
        };
        let src_parent_id = src_parent.as_ref().id();
        // Read before the rename rewrites the inode record under the new name.
        let src_former_canonical =
            self.canonical_name_before_link_move(src_id, src_parent_id, src_inp.name())?;

        let del_res = if let Some(dst_inode) = dst_inp.get_last_inode() {
            let src_is_file = src_inode.is_file();
            let dst_is_file = dst_inode.is_file();
            if flags.no_replace() {
                return err_ext!(FsError::file_exists(dst_inp.path()));
            }
            // Two names of one inode (hard links): POSIX makes this a no-op
            // and both names stay. Replacing would unlink the destination and
            // then write back this stale copy of the source, whose nlink still
            // counts the name just removed.
            if src_inode.id() == dst_inode.id() {
                return Ok(None);
            }
            if src_is_file && !dst_is_file {
                return err_ext!(FsError::is_a_directory(dst_inp.path()));
            }
            if !src_is_file && dst_is_file {
                return err_ext!(FsError::not_a_directory(dst_inp.path()));
            }
            if !src_is_file && !dst_is_file && !dst_inp.is_empty_dir() {
                return err_ext!(FsError::dir_not_empty(dst_inp.path()));
            }
            Some(self.unprotected_delete(dst_inp, mtime)?)
        } else {
            None
        };

        let new_name = dst_inp.name().to_string();
        // /1.log -> /a/b : b is the new inode name and /a is the destination parent.
        // For replace semantics (dst exists), dst has been deleted above and we still
        // rename to dst's original parent with dst's original name.
        let mut dst_parent = match dst_inp.get_inode(-2) {
            Some(v) => v,
            None => return err_box!("Parent {} does not exist", dst_inp.get_parent_path()),
        };
        let dst_parent_id = dst_parent.as_ref().id();

        // Modify the time and name of the rename node.
        let mut new_inode = src_inode.as_ref().clone_metadata();
        new_inode.change_name(new_name);
        new_inode.set_parent_id(dst_parent.id());
        new_inode.update_ctime(mtime);

        // Trash and restore renames rewrite the markers on the moved inode in
        // the same persisted mutation as the rename. Journal replay runs this
        // path with the same flags and timestamp, so a crash can neither leave
        // an entry inside the bin without its origin nor restore an entry that
        // keeps stale markers, and a soft delete still costs one journal
        // record.
        if !new_inode.is_file_entry() {
            if flags.trash() {
                let x_attr = new_inode.x_attr_mut()?;
                x_attr.insert(
                    trash::TRASH_XATTR_ORIGIN.to_string(),
                    src_inp.canonical_path().as_bytes().to_vec(),
                );
                x_attr.insert(
                    trash::TRASH_XATTR_DELETE_MS.to_string(),
                    mtime.to_le_bytes().to_vec(),
                );
            } else if flags.restore() {
                let x_attr = new_inode.x_attr_mut()?;
                x_attr.remove(trash::TRASH_XATTR_ORIGIN);
                x_attr.remove(trash::TRASH_XATTR_DELETE_MS);
                // Leaving the trash re-enters the TTL index, and the deadline
                // derives from `mtime + ttl_ms`: keeping the pre-trash mtime
                // can leave it already past due, so the next cleanup would
                // delete the just-restored file with SkipTrash.
                new_inode.update_mtime(mtime);
            }
        }

        // Update the parent directory for the last modification time. A purge
        // staging rename is a permanent delete of the source, so it follows
        // `unprotected_delete`: an already-expired source parent keeps its
        // mtime. Expiry is evaluated at the journaled `mtime`, so replay agrees.
        let src_parent_expired = flags.purge()
            && matches!(src_parent.as_ref().expiration_ms(), Ok(Some(exp)) if mtime > exp);
        if !src_parent_expired {
            src_parent.update_mtime(mtime);
        }
        dst_parent.update_mtime(mtime);

        // A directory is a link from each parent; cross-parent moves must
        // transfer it so live execution and journal replay agree.
        if src_parent.id() != dst_parent.id() && src_inode.is_dir() {
            src_parent.dec_nlink(mtime);
            dst_parent.incr_nlink(mtime);
        }

        // Update state.
        self.store.apply_rename(
            src_parent.as_ref(),
            src_inode.as_ref(),
            src_inp.name(),
            dst_parent.as_ref(),
            &new_inode,
        )?;

        // Update memory status.
        // step 1: Delete the original node.
        // step 2: Add a new node.
        let detached = src_parent.delete_child(src_inode.id(), src_inode.name())?;
        // Persist first, then transfer the subtree under the same namespace lock.
        new_inode.adopt_directory_children(detached);
        let _ = dst_parent.add_child(new_inode)?;

        // A renamed extra link is canonical now; see
        // `canonical_name_before_link_move`. Without this the map keeps the moved
        // name and misses the former canonical one, so once the new name is gone
        // the resolver answers `Expired` for a file that is still linked.
        if let Some(former) = src_former_canonical {
            self.retire_moved_link_alias(
                src_id,
                (src_parent_id, src_inp.name()),
                (dst_parent_id, dst_inp.name()),
                former,
            )?;
        }

        Ok(del_res)
    }

    fn unprotected_exchange(
        &mut self,
        src_inp: &InodePath,
        dst_inp: &InodePath,
        mtime: i64,
        pre_swap_ids: Option<(i64, i64)>,
    ) -> FsResult<()> {
        let src_inode = match src_inp.get_last_inode() {
            None => return err_ext!(FsError::file_not_found(src_inp.path())),
            Some(v) => v,
        };
        let dst_inode = match dst_inp.get_last_inode() {
            None => return err_ext!(FsError::file_not_found(dst_inp.path())),
            Some(v) => v,
        };

        let src_id = src_inode.id();
        let dst_id = dst_inode.id();

        if src_id == dst_id {
            return Ok(());
        }

        if let Some((expected_src, expected_dst)) = pre_swap_ids {
            if expected_src != 0 && expected_dst != 0 {
                if src_id == expected_dst && dst_id == expected_src {
                    return Ok(());
                }
                if src_id != expected_src || dst_id != expected_dst {
                    warn!(
                        "Exchange replay inode id mismatch at {} and {}: current ({}, {}), expected ({}, {})",
                        src_inp.path(),
                        dst_inp.path(),
                        src_id,
                        dst_id,
                        expected_src,
                        expected_dst
                    );
                    return Ok(());
                }
            }
        }

        let mut src_parent = match src_inp.get_inode(-2) {
            None => return err_box!("Parent not exists: {}", src_inp.path()),
            Some(v) => v,
        };
        let mut dst_parent = match dst_inp.get_inode(-2) {
            None => return err_box!("Parent not exists: {}", dst_inp.path()),
            Some(v) => v,
        };

        let src_name = src_inp.name().to_string();
        let dst_name = dst_inp.name().to_string();
        let src_parent_id = src_parent.id();
        let dst_parent_id = dst_parent.id();
        // An exchange rewrites both inode records under the names they trade, so
        // read each side's former canonical name first.
        let src_former_canonical =
            self.canonical_name_before_link_move(src_id, src_parent_id, &src_name)?;
        let dst_former_canonical =
            self.canonical_name_before_link_move(dst_id, dst_parent_id, &dst_name)?;

        let mut at_src = dst_inode.as_ref().clone_metadata();
        at_src.change_name(src_name.clone());
        at_src.set_parent_id(src_parent.id());

        let mut at_dst = src_inode.as_ref().clone_metadata();
        at_dst.change_name(dst_name.clone());
        at_dst.set_parent_id(dst_parent.id());

        src_parent.update_mtime(mtime);
        dst_parent.update_mtime(mtime);

        if src_parent.id() != dst_parent.id() {
            let src_was_dir = src_inode.is_dir();
            let dst_was_dir = dst_inode.is_dir();
            if src_was_dir && !dst_was_dir {
                src_parent.dec_nlink(mtime);
            } else if !src_was_dir && dst_was_dir {
                src_parent.incr_nlink(mtime);
            }
            if dst_was_dir && !src_was_dir {
                dst_parent.dec_nlink(mtime);
            } else if !dst_was_dir && src_was_dir {
                dst_parent.incr_nlink(mtime);
            }
        }

        self.store.apply_exchange(
            src_parent.as_ref(),
            &src_name,
            dst_parent.as_ref(),
            &dst_name,
            &at_src,
            &at_dst,
        )?;

        let detached_src = src_parent.delete_child(src_id, &src_name)?;
        let detached_dst = dst_parent.delete_child(dst_id, &dst_name)?;
        at_src.adopt_directory_children(detached_dst);
        at_dst.adopt_directory_children(detached_src);
        let _ = src_parent.add_child(at_src)?;
        let _ = dst_parent.add_child(at_dst)?;

        // Each side that was an extra link is canonical at the name it took, as
        // for a rename.
        if let Some(former) = src_former_canonical {
            self.retire_moved_link_alias(
                src_id,
                (src_parent_id, &src_name),
                (dst_parent_id, &dst_name),
                former,
            )?;
        }
        if let Some(former) = dst_former_canonical {
            self.retire_moved_link_alias(
                dst_id,
                (dst_parent_id, &dst_name),
                (src_parent_id, &src_name),
                former,
            )?;
        }

        Ok(())
    }

    pub fn create_file(
        &mut self,
        mut inp: InodePath,
        mut opts: CreateFileOpts,
    ) -> FsResult<InodePath> {
        if inp.get_last_inode().is_some() {
            return err_ext!(FsError::file_exists(inp.path()));
        }

        // Create a directory that does not exist.
        inp = self.create_parent_dir(inp, opts.dir_opts())?;

        if let Some(group) = Self::setgid_parent_group(&inp)? {
            opts.group = group;
        }

        let name = inp.name().to_string();

        // Create an inode file node.
        let file = InodeFile::with_opts(self.next_inode_id()?, LocalTime::mills() as i64, opts);
        inp = self.add_last_inode(inp, InodeView::new_file(name, file))?;
        self.journal_writer.log_create_file(self, &inp)?;

        Ok(inp)
    }

    pub(crate) fn add_last_inode(
        &mut self,
        mut inp: InodePath,
        child: InodeView,
    ) -> FsResult<InodePath> {
        if inp.is_full() || inp.is_root() {
            return Ok(inp);
        }

        let pos = inp.existing_len() as i32;

        // parent must be an existing directory.
        let mut parent = match inp.get_inode(pos - 1) {
            Some(v) => {
                if !v.is_dir() {
                    return err_box!("Parent path is not a directory: {}", inp.get_parent_path());
                } else {
                    v
                }
            }

            None => return err_box!("Parent path not exists: {}", inp.get_parent_path()),
        };

        // Update the parent directory for the last modification time.
        parent.update_mtime(child.mtime());
        if child.is_dir() {
            parent.incr_nlink(child.mtime());
        }

        let added = parent.add_child(child)?;
        self.store.apply_add(parent.as_ref(), added.as_ref())?;
        inp.append(added)?;

        Ok(inp)
    }

    pub fn file_status(&self, inp: &InodePath) -> FsResult<FileStatus> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        let status = match inode.as_ref() {
            File(..) | Dir(..) => inode.to_file_status(inp.path())?,
            FileEntry(..) => {
                return err_box!("FileEntry is not supported");
            }
        };

        Ok(status)
    }

    pub fn list_status(&self, inp: &InodePath) -> FsResult<Vec<FileStatus>> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        match inode.as_ref() {
            File(_) => Ok(vec![inode.to_file_status(inp.path())?]),

            Dir(d) => {
                let iter = d.children_iter().collect();
                let res = self.store.batched_get_inodes(inp, iter)?;
                Ok(res)
            }

            FileEntry(e) => {
                let inode_opt = self.store.get_inode(e.id, Some(&e.name))?;
                match inode_opt {
                    Some(inode_view) => Ok(vec![inode_view.to_file_status(inp.path())?]),
                    None => err_ext!(FsError::file_not_found(inp.path())),
                }
            }
        }
    }

    fn list_single_file(status: FileStatus, opts: &ListOptions) -> Vec<FileStatus> {
        if matches!(opts.limit, Some(0)) {
            return vec![];
        }
        if let Some(sa) = opts.start_after.as_deref() {
            if status.name.as_str() <= sa {
                return vec![];
            }
        }
        vec![status]
    }

    pub fn list_options(&self, inp: &InodePath, opts: &ListOptions) -> FsResult<ListResult> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        match inode.as_ref() {
            File(_) => {
                let status = inode.to_file_status(inp.path())?;
                Ok(ListResult {
                    statuses: Self::list_single_file(status, opts),
                    has_more: false,
                })
            }

            Dir(d) => {
                let (children, has_more) = d.list_options(opts);
                let statuses = self.store.batched_get_inodes(inp, children)?;
                Ok(ListResult { statuses, has_more })
            }

            FileEntry(e) => {
                let inode_opt = self.store.get_inode(e.id, Some(&e.name))?;
                match inode_opt {
                    Some(inode_view) => {
                        let status = inode_view.to_file_status(inp.path())?;
                        Ok(ListResult {
                            statuses: Self::list_single_file(status, opts),
                            has_more: false,
                        })
                    }
                    None => err_ext!(FsError::file_not_found(inp.path())),
                }
            }
        }
    }

    pub fn acquire_new_block(
        &mut self,
        path: impl AsRef<str>,
        mut inode: InodePtr,
        commit_blocks: Vec<CommitBlock>,
        choose_workers: &[WorkerAddress],
        file_len: i64,
    ) -> FsResult<ExtendedBlock> {
        let file = inode.as_file_mut()?;

        // Writes append one block at a time, so the resize guard alone would let
        // a file truncated to the block cap grow past it. Reject before the
        // completion/add mutations so the inode stays a legal journal entry.
        if file.blocks.len() as i64 >= MAX_FILE_BLOCKS || file_len >= MAX_FILE_SIZE {
            return err_ext!(FsError::file_too_large(file_len));
        }

        let new_block_id = file.next_block_id()?;

        // flush file and commit block
        file.complete(file_len, &commit_blocks, "", true)?;

        // create block.
        file.add_block(BlockMeta::with_pre(new_block_id, choose_workers));

        let block = ExtendedBlock {
            id: new_block_id,
            len: 0,
            storage_type: file.storage_policy.storage_type,
            file_type: file.file_type,
            alloc_opts: None,
        };

        // state add block.
        self.store.apply_new_block(inode.as_ref(), &commit_blocks)?;
        self.journal_writer
            .log_add_block(self, path, inode.as_file_ref()?, commit_blocks)?;
        Ok(block)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn complete_file(
        &mut self,
        path: impl AsRef<str>,
        inode: &mut InodePtr,
        len: i64,
        commit_block: Vec<CommitBlock>,
        client_name: impl AsRef<str>,
        only_flush: bool,
        set_attr_opts: Option<SetAttrOpts>,
        release_block_id: Option<i64>,
    ) -> FsResult<Option<BlockMeta>> {
        let file = inode.as_file_mut()?;
        let id = file.id();
        let writers_before = file.writer_clients();
        file.complete(len, &commit_block, client_name, only_flush)?;
        // After `complete` validated the length, so a rejected request keeps
        // the block. The journaled CompleteFile entry carries the shrunk list.
        let released = release_block_id.and_then(|v| file.release_unwritten_block(v));

        // Only apply set_attr_opts on real complete/close, not on flush.
        // Flush semantics should remain narrow (durability only).
        if !only_flush {
            if let Some(mut opts) = set_attr_opts {
                // `complete_file` is a client-facing mutation: apply the same
                // internal-xattr guard and ctime normalization as `set_attr`.
                Self::check_not_internal_x_attr(&opts)?;
                Self::normalize_internal_x_attrs(&mut opts);
                inode.set_attr(opts)?;
            }
        }

        self.evictor.on_access(id);

        self.store
            .apply_complete_file(inode.as_ref(), &writers_before, &commit_block)?;
        self.journal_writer
            .log_complete_file(self, path, inode.as_file_ref()?, commit_block)?;

        Ok(released)
    }

    pub fn get_file_locations(
        &self,
        file: &InodeFile,
    ) -> FsResult<HashMap<i64, Vec<BlockLocation>>> {
        let locs = self.store.get_file_locations(file)?;
        self.evictor.on_access(file.id());
        Ok(locs)
    }

    pub fn add_block_location(&self, block_id: i64, location: BlockLocation) -> FsResult<()> {
        self.store.add_block_location(block_id, location)?;
        Ok(())
    }

    pub fn get_block_locations(&self, block_id: i64) -> FsResult<Vec<BlockLocation>> {
        Ok(self.store.get_block_locations(block_id)?)
    }

    /// Returns replication state only when the block still belongs to the current file version.
    pub(crate) fn replication_block_state(
        &self,
        block_id: i64,
    ) -> FsResult<Option<ReplicationBlockState>> {
        let inode_id = InodeId::get_id(block_id);
        let Some(File(file)) = self.store.get_inode(inode_id, None)? else {
            return Ok(None);
        };
        if !file.blocks.iter().any(|block| block.id == block_id) {
            return Ok(None);
        }
        Ok(Some(ReplicationBlockState {
            replicas: file.replicas,
            locations: self.store.get_block_locations(block_id)?,
        }))
    }

    /// Adds a result only if the block is still current, the target is eligible,
    /// and a Live replica is still needed. Hold the Worker read guard acquired
    /// under the filesystem write lock through validation and insertion.
    pub(crate) fn add_replication_location_if_needed(
        &mut self,
        block_id: i64,
        location: BlockLocation,
        workers: &WorkerManager,
    ) -> FsResult<bool> {
        let Some(state) = self.replication_block_state(block_id)? else {
            return Ok(false);
        };
        if workers.replica_role(location.worker_id) != ReplicaRole::Counted
            || state
                .locations
                .iter()
                .any(|loc| loc.worker_id == location.worker_id)
            || !state.needs_replica(workers)
        {
            return Ok(false);
        }

        self.store.add_block_location(block_id, location)?;
        Ok(true)
    }

    pub fn reopen_file(
        &mut self,
        inp: &InodePath,
        client_name: impl AsRef<str>,
    ) -> FsResult<FileStatus> {
        let inode_ptr = match inp.get_last_inode() {
            None => return err_ext!(FsError::file_not_found(inp.path())),
            Some(v) => v,
        };

        let mut inode = match inode_ptr.as_ref() {
            File(..) => inode_ptr.as_ref().clone(),
            Dir(..) => {
                let err_msg = format!("Cannot append to already exists {} directory", inp.path());
                return err_ext!(FsError::file_exists(err_msg));
            }
            FileEntry(..) => {
                return err_box!("FileEntry is not supported");
            }
        };

        let file = inode.as_file_mut()?;
        let writers_before = file.writer_clients();
        let _ = file.reopen(client_name);
        let status = inode.to_file_status(inp.path())?;

        self.store.apply_reopen_file(&inode, &writers_before)?;
        self.journal_writer
            .log_reopen_file(self, inp.canonical_path(), inode.as_file_ref()?)?;

        Ok(status)
    }

    pub(crate) fn block_inode_state(&self, block_id: i64) -> FsResult<BlockInodeState> {
        let file_id = InodeId::get_id(block_id);
        let inode = self.store.get_inode(file_id, None)?;
        match inode {
            None => Ok(BlockInodeState::Missing),
            Some(v) => {
                if v.is_file() {
                    Ok(BlockInodeState::File)
                } else {
                    Ok(BlockInodeState::NotFile)
                }
            }
        }
    }

    /// Overwrite a file by cleaning all blocks and updating metadata.
    /// If file doesn't exist, create a new one.
    /// Returns DeleteResult containing blocks that need to be removed from workers.
    pub fn overwrite_file(
        &mut self,
        inp: &InodePath,
        opts: CreateFileOpts,
    ) -> FsResult<DeleteResult> {
        let op_ms = LocalTime::mills();
        let mut delete_result = DeleteResult::new();

        match inp.get_last_inode() {
            Some(inode) => {
                if !inode.is_file() {
                    return err_box!("Path is not a file: {}", inp.path());
                }

                let file = inode.as_mut().as_file_mut()?;
                for block_meta in &file.blocks {
                    if let Ok(locations) = self.get_block_locations(block_meta.id) {
                        delete_result.blocks.insert(block_meta.id, locations);
                    }
                }
                let writers_before = file.writer_clients();
                file.overwrite(opts, op_ms as i64);

                self.store
                    .apply_overwrite_file(inode.as_ref(), &writers_before)?;
            }
            None => {
                return err_ext!(FsError::file_not_found(inp.path()));
            }
        }

        // Log the operation
        self.journal_writer.log_overwrite_file(self, inp)?;

        Ok(delete_result)
    }

    pub fn print_tree(&self) {
        self.root_dir.print_tree()
    }

    pub fn sum_hash(&self) -> CommonResult<u128> {
        let mut tree_hash = self.root_dir.sum_hash()?;
        tree_hash += self.store.cf_hash(RocksInodeStore::CF_INODES)?;
        tree_hash += self.store.cf_hash(RocksInodeStore::CF_EDGES)?;
        tree_hash += self.store.cf_hash(RocksInodeStore::CF_LOCATION)?;
        tree_hash += self.store.cf_hash(RocksInodeStore::CF_BLOCK)?;
        Ok(tree_hash)
    }

    pub fn last_inode_id(&self) -> i64 {
        self.inode_id.current()
    }

    pub fn update_last_inode_id(&self, new_value: i64) -> CommonResult<()> {
        let old_value = self.last_inode_id();
        if new_value > old_value {
            self.inode_id.reset(new_value)
        } else {
            Ok(())
        }
    }

    // Read data from rocksdb to build a directory tree
    pub fn create_tree(&self) -> CommonResult<InodeView> {
        self.store.create_tree().map(|x| x.1)
    }

    // Restore in-memory tree from RocksDB without checkpoint (for testing only).
    // In production, use restore() with checkpoint path via Raft snapshot.
    pub fn restore_from_rocksdb(&mut self) -> CommonResult<()> {
        let (last_inode_id, root_dir, link_aliases) = self.store.create_tree_with_aliases()?;
        self.root_dir = root_dir;
        self.link_aliases = link_aliases;
        self.update_last_inode_id(last_inode_id)?;
        Ok(())
    }

    /// Discard the derived metadata store so the journal can rebuild it.
    ///
    /// A node without a snapshot must not trust its local RocksDB: it can
    /// contain leader-first writes that never reached the committed log.
    /// Callers reset the store and then replay the journal from its first
    /// index; every in-memory derivative (tree, allocator, TTL buckets) is
    /// reset with the store.
    pub fn reset_storage(&mut self) -> CommonResult<()> {
        self.root_dir = Self::create_root();
        self.link_aliases.clear();
        self.store.reset()?;
        self.inode_id = InodeId::new();
        self.op_id.set(0);
        Ok(())
    }

    pub fn create_checkpoint(&self, id: u64) -> CommonResult<String> {
        self.store.create_checkpoint(id, self.last_inode_id())
    }

    pub(crate) fn create_snapshot(&self, force: bool) -> FsResult<LeaderSnapshotInfo> {
        self.journal_writer.create_snapshot(self, force)
    }

    pub fn restore<T: AsRef<str>>(&mut self, path: T, checkpoint_size: u64) -> CommonResult<()> {
        let mut spend = TimeSpent::new();
        let path = path.as_ref();
        self.store.validate_restore_checkpoint(path)?;

        // Set to other value first to facilitate memory recycling.
        self.root_dir = Self::create_root();

        // Reset rocksdb
        self.store.restore(path)?;
        self.preapply_epoch.incr();
        let time1 = spend.used_ms();
        spend.reset();

        // Update the directory tree
        let (last_inode_id, root_dir, link_aliases) = self.store.create_tree_with_aliases()?;
        self.root_dir = root_dir;
        self.link_aliases = link_aliases;
        self.update_last_inode_id(last_inode_id)?;
        let time2 = spend.used_ms();

        info!(
            "restore from {}, checkpoint_size={} bytes, restore_rocksdb={} ms, \
        build_tree={} ms (see create_tree log for sub-phase breakdown), \
        last_inode_id={}",
            path, checkpoint_size, time1, time2, last_inode_id
        );
        Ok(())
    }

    pub fn get_checkpoint_path(&self, id: u64) -> String {
        self.store.get_checkpoint_path(id)
    }

    pub fn get_file_counts(&self) -> (i64, i64) {
        self.store.get_file_counts()
    }

    pub fn block_report(&mut self, blocks: Vec<(bool, i64, BlockLocation)>) -> FsResult<()> {
        let mut batch = self.store.new_batch();
        for (add, id, loc) in blocks {
            if add {
                batch.add_location(id, &loc)?;
            } else {
                batch.delete_location(id, loc.worker_id)?;
            }
        }

        batch.commit()?;
        Ok(())
    }

    pub fn get_rocks_store(&self) -> &RocksInodeStore {
        &self.store.store
    }

    pub fn delete_locations(&self, worker_id: u32) -> FsResult<Vec<i64>> {
        let block_ids = self.store.store.delete_locations(worker_id)?;
        Ok(block_ids)
    }

    /// Invalidate UFS-backed files whose cache is no longer readable after a
    /// worker's locations are removed. A single missing block makes the whole
    /// cache copy unusable, even when other blocks or replicas still exist.
    ///
    /// The returned locations belong to the discarded cache copies and should
    /// be scheduled for deletion from any surviving workers.
    pub(crate) fn invalidate_lost_cache_files(
        &mut self,
        block_ids: &[i64],
    ) -> FsResult<CacheInvalidationResult> {
        let inode_ids: HashSet<_> = block_ids.iter().map(|id| InodeId::get_id(*id)).collect();
        let mut result = CacheInvalidationResult::default();
        let mut changed_inodes = Vec::new();

        for inode_id in inode_ids {
            let Some(mut inode) = self.store.get_inode(inode_id, None)? else {
                continue;
            };
            let File(file) = &mut inode else {
                continue;
            };

            // Cache-mode load jobs use the Delete TTL action. Files in fs-mode
            // use Free instead and retain their normal replica-recovery path.
            if !file.storage_policy.both_exists()
                || file.storage_policy.ttl_action != TtlAction::Delete
            {
                continue;
            }

            // One cache block with no replicas makes the cache copy unreadable.
            let mut cache_unreadable = false;
            for block in &file.blocks {
                if self.store.get_block_locations(block.id)?.is_empty() {
                    cache_unreadable = true;
                    break;
                }
            }
            if !cache_unreadable {
                continue;
            }

            let locations = file.get_release_locs(&self.store)?;
            result
                .invalidated_block_ids
                .extend(file.blocks.iter().map(|block| block.id));
            if file.invalidate_cache() {
                result.invalidated_files += 1;
                result.delete_result.blocks.extend(locations);
                changed_inodes.push(inode);
            }
        }

        let journal_inodes = changed_inodes.clone();
        self.store.apply_cache_invalidations(changed_inodes)?;
        self.journal_writer
            .log_cache_invalidations(self, journal_inodes)?;
        Ok(result)
    }

    pub fn get_worker_block_ids(&self, worker_id: u32) -> FsResult<Vec<i64>> {
        Ok(self.store.store.get_block_ids(worker_id)?)
    }

    // for testing
    pub fn take_entries(&self) -> Vec<JournalEntry> {
        self.journal_writer.take_entries()
    }

    pub fn store_mount(&mut self, info: MountInfo, send_log: bool) -> FsResult<()> {
        self.store.store.add_mountpoint(info.mount_id, &info)?;

        if send_log {
            if let Err(err) = self.journal_writer.log_mount(self, info.clone()) {
                // The journal is the source of truth; a rejected entry must
                // not stay in RocksDB and reappear on restore.
                if let Err(undo) = self.store.store.remove_mountpoint(info.mount_id) {
                    warn!(
                        "failed to roll back mount {} after journal error: {}",
                        info.mount_id, undo
                    );
                }
                return Err(err);
            }
        }

        Ok(())
    }

    pub fn store_bind_mount(&mut self, info: MountInfo, send_log: bool) -> FsResult<()> {
        self.store.store.add_mountpoint(info.mount_id, &info)?;

        if send_log {
            if let Err(err) = self.journal_writer.log_bind_mount(self, info.clone()) {
                if let Err(undo) = self.store.store.remove_mountpoint(info.mount_id) {
                    warn!(
                        "failed to roll back bind mount {} after journal error: {}",
                        info.mount_id, undo
                    );
                }
                return Err(err);
            }
        }

        Ok(())
    }

    pub fn unprotected_store_mount(&mut self, info: MountInfo) -> FsResult<()> {
        self.store.store.add_mountpoint(info.mount_id, &info)?;
        Ok(())
    }

    pub fn unprotected_store_bind_mount(&mut self, info: MountInfo) -> FsResult<()> {
        self.store.store.add_mountpoint(info.mount_id, &info)?;
        Ok(())
    }

    pub fn unmount(&mut self, id: u32) -> FsResult<()> {
        let info = self.store.get_mount_point(id)?;
        self.store.store.remove_mountpoint(id)?;
        if let Err(err) = self.journal_writer.log_unmount(self, id) {
            // Journal failed: put the row back so memory and RocksDB agree.
            if let Some(info) = info {
                if let Err(undo) = self.store.store.add_mountpoint(id, &info) {
                    warn!(
                        "failed to restore mount {} after journal error: {}",
                        id, undo
                    );
                }
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn unprotected_unmount(&mut self, id: u32) -> FsResult<()> {
        self.store.store.remove_mountpoint(id)?;
        Ok(())
    }

    pub fn get_mount_table(&self) -> CommonResult<Vec<MountInfo>> {
        self.store.get_mount_table()
    }

    /// True when `path` is the root of a mount. Mount roots are removed by
    /// unmounting, never by a filesystem delete: dropping the inode would leave
    /// a mount table entry that can no longer be resolved.
    pub fn is_mount_root(&self, path: &str) -> FsResult<bool> {
        Ok(self.store.is_mount_root(path)?)
    }

    pub fn get_mount_point(&self, id: u32) -> CommonResult<Option<MountInfo>> {
        self.store.get_mount_point(id)
    }

    pub fn set_attr(&mut self, inp: InodePath, mut opts: SetAttrOpts) -> FsResult<FileStatus> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        // Internal metadata is master-owned. Persist the operation timestamp in the
        // journal so replay restores it without changing the bincode inode layout.
        Self::normalize_internal_x_attrs(&mut opts);
        self.unprotected_set_attr(inode.clone(), opts.clone())?;
        self.journal_writer.log_set_attr(self, &inp, opts)?;
        Ok(inode.to_file_status(inp.path())?)
    }

    /// Master-owned xattrs (ctime, trash markers) are never client-writable.
    /// Every client-facing mutation that forwards a `SetAttrOpts` must call
    /// this, so a new caller cannot silently gain write access to them.
    pub(crate) fn check_not_internal_x_attr(opts: &SetAttrOpts) -> FsResult<()> {
        let reserved = opts
            .add_x_attr
            .keys()
            .map(String::as_str)
            .chain(opts.remove_x_attr.iter().map(String::as_str))
            .find(|key| key.starts_with('\0'));

        match reserved {
            Some(key) => err_ext!(FsError::invalid_argument(format!(
                "xattr {} is reserved for internal master metadata",
                key.escape_default()
            ))),
            None => Ok(()),
        }
    }

    /// Clients may not set ctime, and every mutation refreshes it. Shared by
    /// `set_attr` and `complete_file` so both paths behave identically.
    fn normalize_internal_x_attrs(opts: &mut SetAttrOpts) {
        opts.add_x_attr.remove(INTERNAL_CTIME_XATTR);
        opts.remove_x_attr.retain(|key| key != INTERNAL_CTIME_XATTR);
        let ctime = LocalTime::mills() as i64;
        opts.add_x_attr.insert(
            INTERNAL_CTIME_XATTR.to_string(),
            ctime.to_le_bytes().to_vec(),
        );
    }

    pub fn unprotected_set_attr(&mut self, inode: InodePtr, opts: SetAttrOpts) -> FsResult<()> {
        if inode.is_file_entry() {
            return err_box!("set_attr is not supported on unresolved FileEntry inodes; resolve/load the full inode before calling set_attr");
        }

        let mut change_inodes = vec![];
        let mut stack = LinkedList::new();
        stack.push_back(inode.clone());
        let child_opts = opts.child_opts();
        while let Some(cur_inode) = stack.pop_front() {
            if !cur_inode.is_file_entry() {
                let set_opts = if cur_inode.id() != inode.id() {
                    child_opts.clone()
                } else {
                    opts.clone()
                };
                cur_inode.as_mut().set_attr(set_opts)?;
                change_inodes.push(cur_inode.as_ref().clone_metadata());
            }

            match cur_inode.as_mut() {
                Dir(dir) if opts.recursive => {
                    for child in dir.children_iter() {
                        stack.push_back(InodePtr::from_ref(child));
                    }
                }

                FileEntry(e) => {
                    if let Some(store_inode) = self.store.get_inode(e.id, Some(&e.name))? {
                        stack.push_back(InodePtr::from_owned(store_inode));
                    } else {
                        warn!(
                            "unprotected_set_attr: missing inode {} for FileEntry '{}'",
                            e.id, e.name
                        );
                    }
                }

                _ => (),
            }
        }

        self.store.apply_set_attr(change_inodes)?;
        Ok(())
    }

    pub fn symlink(
        &mut self,
        target: String,
        link: InodePath,
        force: bool,
        mode: u32,
        owner: Option<String>,
        group: Option<String>,
    ) -> FsResult<()> {
        let op_ms = LocalTime::mills();

        let new_inode = InodeFile::with_link(
            self.inode_id.next()?,
            op_ms as i64,
            target,
            mode,
            owner,
            group,
        );

        let link = self.unprotected_symlink(link, new_inode.clone(), force)?;
        self.journal_writer
            .log_symlink(self, link.canonical_path(), new_inode, force)?;
        Ok(())
    }

    pub fn unprotected_symlink(
        &mut self,
        mut link: InodePath,
        new_inode: InodeFile,
        force: bool,
    ) -> FsResult<InodePath> {
        // check parent
        let mut parent = match link.get_inode(-2) {
            Some(v) => v,
            None => return err_box!("Directory does not exist"),
        };

        let old_inode = if let Some(v) = link.get_last_inode() {
            if !v.is_link() || (v.is_link() && !force) {
                return err_ext!(FsError::file_exists(link.path()));
            } else {
                Some(v)
            }
        } else {
            None
        };

        let name = link.name().to_string();
        parent.update_mtime(new_inode.mtime);
        let is_add = old_inode.is_none();
        let new_inode_ptr = match old_inode {
            Some(v) => {
                let _ = mem::replace(v.as_mut(), InodeView::new_file(name, new_inode));
                v
            }
            None => {
                let added = parent.add_child(InodeView::new_file(name, new_inode))?;
                link.append(added.clone())?;
                added
            }
        };

        self.store
            .apply_symlink(parent.as_ref(), new_inode_ptr.as_ref(), is_add)?;
        Ok(link)
    }

    // Create a link to an existing file
    pub fn link(&mut self, src_path: InodePath, dst_path: InodePath) -> FsResult<()> {
        let op_ms = LocalTime::mills();

        // Get the original inode ID and update nlink in memory if it's a direct File
        let (original_inode_id, mut original_inode_ptr) = match src_path.get_last_inode() {
            Some(inode) => match inode.as_ref() {
                File(file) => {
                    // POSIX allows hard links to every non-directory inode,
                    // including fifo/socket/char/block nodes. Rejecting them
                    // here surfaced as EIO at the FUSE layer (pjdfstest
                    // link/00, rename/00, unlink/00).
                    let file_type = file.file_type;
                    if file_type == curvine_model::FileType::Dir {
                        return err_ext!(FsError::common("Cannot create link to directory"));
                    }
                    (file.id, Some(inode.clone()))
                }
                // Unresolved FileEntry: `InodePath::resolve` hydrates entries into a
                // `File` through the store before this point, so in-memory nlink is
                // not touched here; `store.apply_link` below is the nlink authority.
                FileEntry(e) => (e.id, None),
                Dir(_) => return err_ext!(FsError::common("Cannot create link to directory")),
            },
            None => return err_ext!(FsError::file_not_found(src_path.path())),
        };

        // If we have the original inode in memory, increment its nlink count
        if let Some(ref mut inode_ptr) = original_inode_ptr {
            if let File(_) = inode_ptr.as_mut() {
                inode_ptr.incr_nlink(op_ms as i64);
            }
        }

        // Create the link
        let dst_path_str = dst_path.canonical_path().to_string();
        self.unprotected_link(dst_path, original_inode_id, op_ms)?;

        // Log the operation
        self.journal_writer.log_link(
            self,
            src_path.canonical_path(),
            &dst_path_str,
            op_ms as i64,
        )?;

        Ok(())
    }

    pub fn unprotected_link(
        &mut self,
        mut new_path: InodePath,
        original_inode_id: i64,
        op_ms: u64,
    ) -> FsResult<InodePath> {
        // Check if the new path already exists
        if new_path.get_last_inode().is_some() {
            return err_ext!(FsError::file_exists(new_path.path()));
        }

        // Create parent directory if needed
        new_path = self.create_parent_dir(new_path, MkdirOpts::with_create(true))?;

        // Get the parent directory
        let mut parent = match new_path.get_inode(-2) {
            Some(v) => v,
            None => return err_box!("Parent directory does not exist"),
        };

        // Create a FileEntry that points to the original inode
        let name = new_path.name().to_string();
        let file_entry = InodeView::new_entry(name.clone(), original_inode_id);

        // Update parent directory
        parent.update_mtime(op_ms as i64);
        let added = parent.add_child(file_entry)?;
        new_path.append(added.clone())?;

        // Apply changes to storage - this creates an edge pointing to the original inode
        self.store.apply_link(
            parent.as_ref(),
            added.as_ref(),
            original_inode_id,
            op_ms as i64,
        )?;
        self.record_link_alias(original_inode_id, parent.as_ref().id(), &name);

        Ok(new_path)
    }

    /// Resize a file to the specified length.
    ///
    /// This method changes the file size by either extending or truncating it.
    /// - If the new size is larger than the current size, new blocks are allocated.
    /// - If the new size is smaller, blocks beyond the new size are marked for deletion.
    ///
    /// # Arguments
    /// * `inp` - The inode path of the file to resize
    /// * `opts` - File allocation options containing the target length and allocation mode
    ///
    /// # Returns
    /// * `DeleteResult` - Contains blocks that need to be deleted from workers
    ///
    /// # Process
    /// 1. Resize the file metadata (extend or truncate blocks)
    /// 2. Complete the file operation to update metadata state
    /// 3. Collect locations of blocks to be deleted
    /// 4. Persist changes to store and write journal entry
    pub fn resize(&mut self, inp: &InodePath, opts: FileAllocOpts) -> FsResult<DeleteResult> {
        let mut inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };
        self.resize_inode(inp.path(), &mut inode, opts)
    }

    pub fn resize_inode(
        &mut self,
        audit_path: &str,
        inode: &mut InodePtr,
        opts: FileAllocOpts,
    ) -> FsResult<DeleteResult> {
        let file = inode.as_file_mut()?;

        if file.len == opts.len {
            return Ok(DeleteResult::new());
        }
        let del_blocks = file.resize(opts.clone())?;
        debug!("resize file {} success, opts: {:?}", audit_path, opts);

        let writers_before = file.writer_clients();
        file.complete(file.len, &[], "", true)?;
        let mut del_res = DeleteResult::new();
        for meta in del_blocks {
            // Listed even with no location.
            del_res.blocks.insert(meta.id, self.get_locations(&meta)?);
        }

        self.store
            .apply_complete_file(inode.as_ref(), &writers_before, &[])?;
        self.journal_writer
            .log_complete_file(self, audit_path, inode.as_file_ref()?, vec![])?;

        Ok(del_res)
    }

    pub fn assign_worker(
        &mut self,
        inp: InodePath,
        block_id: i64,
        workers: &[WorkerAddress],
    ) -> FsResult<ExtendedBlock> {
        let mut inode = try_option!(inp.get_last_inode(), "File {} not exists", inp.path());
        self.assign_worker_inode(inp.path(), &mut inode, block_id, workers)
            .map(|(block, _assigned)| block)
    }

    pub fn assign_worker_inode(
        &mut self,
        audit_path: &str,
        inode: &mut InodePtr,
        block_id: i64,
        workers: &[WorkerAddress],
    ) -> FsResult<(ExtendedBlock, bool)> {
        let file = inode.as_file_mut()?;

        let block = file.search_block_mut_check(block_id)?;
        let assigned = block.assign_worker(workers);
        let block = ExtendedBlock {
            id: block.id,
            len: block.len as i64,
            alloc_opts: block.alloc_opts.clone(),
            storage_type: file.storage_policy.storage_type,
            file_type: file.file_type,
        };

        if assigned {
            self.store.apply_new_block(inode.as_ref(), &[])?;
            self.journal_writer
                .log_add_block(self, audit_path, inode.as_file_ref()?, vec![])?;
        }

        Ok((block, assigned))
    }

    /// Replaces failed replicas of an unwritten last block and journals the
    /// new `locs` through the AddBlock entry, which replays a file's block
    /// list as a whole (#2966). Returns the block and its new locations.
    pub fn replace_block_workers_inode(
        &mut self,
        audit_path: &str,
        inode: &mut InodePtr,
        block_id: i64,
        failed: &[u32],
        added: &[WorkerAddress],
    ) -> FsResult<(ExtendedBlock, Vec<BlockLocation>)> {
        let file = inode.as_file_mut()?;
        let added: Vec<u32> = added.iter().map(|w| w.worker_id).collect();
        let locs = file.replace_unwritten_block_workers(block_id, failed, &added)?;
        let block = ExtendedBlock {
            id: block_id,
            len: 0,
            alloc_opts: None,
            storage_type: file.storage_policy.storage_type,
            file_type: file.file_type,
        };

        self.store.apply_new_block(inode.as_ref(), &[])?;
        self.journal_writer
            .log_add_block(self, audit_path, inode.as_file_ref()?, vec![])?;
        Ok((block, locs))
    }

    pub fn get_locations(&self, meta: &BlockMeta) -> CommonResult<Vec<BlockLocation>> {
        if let Some(locs) = &meta.locs {
            Ok(locs.clone())
        } else {
            self.store.get_locations(meta.id)
        }
    }

    /// Answer `F_GETLK` without mutating lock state (#1879).
    ///
    /// Reclaiming locks from a query would turn a read-only hot path into a
    /// journaled write. Expired locks are skipped when the answer is computed and
    /// left for `set_lock` or the session reaper to reclaim.
    pub fn get_lock(
        &self,
        inp: InodePath,
        lock: &FileLock,
        validity: &LockValidity,
    ) -> FsResult<Option<FileLock>> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        let meta = self.store.get_locks(inode.id())?;
        Ok(meta.find_conflict(lock, validity, LocalTime::mills()))
    }

    /// Drop every session-owned lock of one client on this inode (#1884).
    ///
    /// Only session-owned records are touched: a legacy lock of the same client has
    /// no lease behind it and keeps the `lock_expire_time` path. Returns whether the
    /// stored lock table changed; the change is persisted and journalled through the
    /// same `SetLocks` entry a normal unlock uses, so replay reproduces it.
    pub fn release_client_locks(&self, ino: i64, client_id: &str) -> FsResult<bool> {
        let meta = self.store.get_locks(ino)?;
        let owners_before = meta.session_owned_clients();
        let before = meta.to_vec();
        let kept: Vec<FileLock> = before
            .iter()
            .filter(|lock| !(lock.session_owned && lock.client_id == client_id))
            .cloned()
            .collect();
        if kept.len() == before.len() {
            return Ok(false);
        }

        self.store.apply_set_locks(ino, &owners_before, &kept)?;
        self.journal_writer.log_set_locks(self, ino, kept)?;
        Ok(true)
    }

    /// Drop one client's writer marker (#1880).
    ///
    /// Idempotent: a replayed or duplicated entry must not fail, and it must never
    /// touch another client's marker. Uses the reopen apply path so the client
    /// ownership index is reconciled in exactly one place.
    pub fn release_writer(&mut self, ino: i64, client: &str) -> FsResult<bool> {
        let Some(mut inode) = self.store.get_inode(ino, None)? else {
            // The inode is gone; nothing to release. The reaper drops the stale
            // index hint itself.
            return Ok(false);
        };

        let mut writers_before = Vec::new();
        let changed = match inode.as_file_mut() {
            Ok(file) => {
                writers_before = file.writer_clients();
                file.remove_writer(client)
            }
            Err(_) => false,
        };
        if !changed {
            return Ok(false);
        }

        self.store.apply_reopen_file(&inode, &writers_before)?;
        Ok(true)
    }

    pub fn set_lock(
        &self,
        inp: InodePath,
        lock: FileLock,
        validity: &LockValidity,
    ) -> FsResult<Option<FileLock>> {
        let inode = match inp.get_last_inode() {
            Some(v) => v,
            None => return err_ext!(FsError::file_not_found(inp.path())),
        };

        let mut meta = self.store.get_locks(inode.id())?;
        let before = meta.session_owned_clients();
        let (conflict, changed) = meta.set_lock_with_change(lock, validity, LocalTime::mills());

        if !changed {
            return Ok(conflict);
        }

        let locks = meta.to_vec();
        self.store.apply_set_locks(inode.id(), &before, &locks)?;
        self.journal_writer.log_set_locks(self, inode.id(), locks)?;

        Ok(conflict)
    }
}
