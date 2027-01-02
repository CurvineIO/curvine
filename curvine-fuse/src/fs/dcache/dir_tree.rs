//  Copyright 2025 OPPO.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use crate::fs::dcache::inode::Inode;
use crate::fs::dcache::{DirEntry, Lifecycle};
use crate::{
    err_fuse, FuseResult, FuseUtils, FUSE_CURRENT_DIR, FUSE_PARENT_DIR, FUSE_PATH_MAX_DEPTH,
    FUSE_PATH_SEPARATOR, FUSE_ROOT_ID, FUSE_UNKNOWN_INO,
};
use curvine_config::FuseConf;
use curvine_core_error::try_option_ref;
use curvine_fs_api::Path;
use curvine_fs_api::{StateReader, StateWriter};
use curvine_model::{FileStatus, SetAttrOpts};
use curvine_runtime::common::{FastHashMap, LocalTime};
use curvine_runtime::sync::AtomicCounter;
use std::collections::hash_map::Iter;

/// Snapshot of dentry state before `unlink`, used to roll back local mutations when
/// the master delete fails.
#[derive(Debug, Clone)]
pub struct UnlinkRollback {
    pub ino: u64,
    pub parent: u64,
    pub name: String,
    pub set_inode_mark_delete: bool,
    pub canonical_parent: u64,
    pub canonical_name: String,
    pub repointed: bool,
}

pub struct DirTree {
    inodes: FastHashMap<u64, Inode>,
    id_creator: AtomicCounter,
    conf: FuseConf,
    cache_ttl: u64,
}

impl DirTree {
    pub fn new(conf: FuseConf) -> Self {
        let cache_ttl = conf.node_cache_ttl.as_millis() as u64;
        let mut tree = Self {
            inodes: FastHashMap::default(),
            id_creator: AtomicCounter::new((i64::MAX / 2) as u64),
            conf,
            cache_ttl,
        };
        tree.inodes.insert(FUSE_ROOT_ID, Inode::new_root());
        tree
    }

    pub fn inode_lens(&self) -> usize {
        self.inodes.len()
    }

    pub fn current_id(&self) -> u64 {
        self.id_creator.get()
    }

    pub fn get_ino(&self, ino: u64, name: Option<&str>) -> Option<u64> {
        if let Some(name) = name {
            let inode = self.inodes.get(&ino)?;
            inode.dir.as_ref()?.children.get(name).cloned()
        } else {
            Some(ino)
        }
    }

    pub fn get_ino_check(&self, ino: u64, name: Option<&str>) -> FuseResult<u64> {
        match self.get_ino(ino, name) {
            None => err_fuse!(libc::ENOENT, "inode {} {:?} not exists", ino, name),
            Some(v) => Ok(v),
        }
    }

    pub fn get_inode(&self, ino: u64, name: Option<&str>) -> Option<&Inode> {
        let ino = self.get_ino(ino, name)?;
        self.inodes.get(&ino)
    }

    pub fn get_inode_check(&self, ino: u64, name: Option<&str>) -> FuseResult<&Inode> {
        match self.get_inode(ino, name) {
            None => err_fuse!(libc::ENOENT, "inode {} {:?} not exists", ino, name),
            Some(v) => Ok(v),
        }
    }

    pub fn get_inode_mut(&mut self, ino: u64, name: Option<&str>) -> Option<&mut Inode> {
        let ino = self.get_ino(ino, name)?;
        self.inodes.get_mut(&ino)
    }

    pub fn get_inode_mut_check(&mut self, ino: u64, name: Option<&str>) -> FuseResult<&mut Inode> {
        match self.get_inode_mut(ino, name) {
            None => err_fuse!(libc::ENOENT, "inode {} {:?} not exists", ino, name),
            Some(v) => Ok(v),
        }
    }

    pub fn lookup_valid_inode(&self, ino: u64, name: Option<&str>, ttl: u64) -> Option<&Inode> {
        let inode = self.get_inode(ino, name)?;
        if !inode.cache_valid(ttl) {
            return None;
        }
        inode.add_lookup(1);
        Some(inode)
    }

    pub fn dir_scan_valid(&self, ino: u64, ttl: u64) -> bool {
        let Some(inode) = self.get_inode(ino, None) else {
            return false;
        };
        inode.dir_scan_valid(ttl)
    }

    pub fn get_valid_inode(&self, ino: u64, name: Option<&str>, ttl: u64) -> Option<&Inode> {
        self.get_inode(ino, name)
            .filter(|inode| inode.cache_valid(ttl))
    }

    pub fn get_dir_mut_check(&mut self, ino: u64) -> FuseResult<&mut DirEntry> {
        match self.inodes.get_mut(&ino) {
            None => err_fuse!(libc::ENOENT, "inode {} not found", ino),
            Some(inode) => match inode.dir.as_mut() {
                None => err_fuse!(libc::ENOTDIR, "inode {} is not a directory", ino),
                Some(dir) => Ok(dir),
            },
        }
    }

    pub fn get_dir_check(&self, ino: u64) -> FuseResult<&DirEntry> {
        match self.inodes.get(&ino) {
            None => err_fuse!(libc::ENOENT, "inode {} not found", ino),
            Some(inode) => match inode.dir.as_ref() {
                None => err_fuse!(libc::ENOTDIR, "inode {} is not a directory", ino),
                Some(dir) => Ok(dir),
            },
        }
    }

    pub fn check_deleted_child(&self, parent: u64, name: Option<&str>) -> FuseResult<()> {
        let Some(name) = name else { return Ok(()) };

        let flag = self
            .get_dir_check(parent)
            .map(|dir| dir.is_deleted_child(name))
            .unwrap_or(false);
        if flag {
            err_fuse!(libc::ENOENT, "inode {} {} is deleted", parent, name)
        } else {
            Ok(())
        }
    }

    fn remove_inode(&mut self, ino: u64) {
        self.inodes.remove(&ino);
    }

    fn validate_backend_id(cv_id: i64) -> FuseResult<()> {
        if cv_id < 0 {
            return err_fuse!(libc::EIO, "backend returned a negative inode id: {}", cv_id);
        }
        Ok(())
    }

    /// Whether an incoming backend id is usable as a node id in export mode.
    ///
    /// `next_id` refuses an id the tree already caches because it exists to
    /// *assign* a fresh one. A preflight asks a different question: an id the
    /// tree caches is already a usable node, so there is nothing to invent. Only
    /// an unknown id has to pass the non-reuse gate.
    fn check_export_id_usable(&self, cv_id: i64) -> FuseResult<()> {
        Self::validate_backend_id(cv_id)?;
        if self.inodes.contains_key(&(cv_id as u64)) {
            return Ok(());
        }
        self.next_id(cv_id).map(|_| ())
    }

    pub fn next_id(&self, cv_id: i64) -> FuseResult<u64> {
        Self::validate_backend_id(cv_id)?;
        let cv_id = cv_id as u64;
        if cv_id > FUSE_ROOT_ID && cv_id != FUSE_UNKNOWN_INO && !self.inodes.contains_key(&cv_id) {
            return Ok(cv_id);
        }

        if self.conf.export_mode {
            // A file handle carries the node id, and the kernel compares it with
            // the inode it finds: generations are always zero here, so an id the
            // daemon mints itself would name whatever file happens to hold it
            // after the next eviction or restart. Fail instead of inventing an
            // identity the handle cannot survive.
            return err_fuse!(
                libc::EIO,
                "export mode requires the backend inode id as the node id, got {}",
                cv_id
            );
        }

        loop {
            let id = self.id_creator.next();
            if id == FUSE_ROOT_ID || id == FUSE_UNKNOWN_INO || self.inodes.contains_key(&id) {
                continue;
            } else {
                return Ok(id);
            }
        }
    }

    // LOOKUP: create inode and parent directory entry as needed.
    // Materializes the child into the dcache (local dentry ref, taken
    // regardless). `bump_kref` controls the kernel lookup ref (n_lookup += 1):
    //   - true  = real LOOKUP / READDIRPLUS: the kernel caches the child and
    //     later balances the ref with a FORGET.
    //   - false = plain READDIR: returns names only, the kernel does not cache
    //     the child, never bumps its lookup count, and never sends a FORGET.
    //     Bumping n_lookup here would inflate the daemon-side count past the
    //     kernel's real value with no FORGET to balance it, defeating unlink's
    //     immediate `should_unref` reclaim.
    pub fn lookup(
        &mut self,
        parent: u64,
        name: &str,
        status: FileStatus,
        bump_kref: bool,
    ) -> FuseResult<&mut Inode> {
        Self::validate_backend_id(status.id)?;
        if self.conf.export_mode {
            self.preview_lookup_status(parent, name, &status)?;
        }
        // Resolve the parent directory before any mutation. `lookup` bumps `n_lookup` for the
        // child, and callers that batch lookups (READDIRPLUS) bail out on the first error: a
        // failure after that bump would leave a kernel ref for a dirent the kernel never
        // receives, i.e. one it never sends a FORGET for. Checking here also leaves the rest of
        // this function infallible, so a failed lookup does not mutate the tree at all.
        self.get_dir_mut_check(parent)?;

        // Export mode: the name now belongs to another backend inode. Reusing the
        // cached node would expose one file's bytes under another file's node id,
        // so the stale dentry goes the way a rename-over removes it and the
        // replacement is installed under its own id. Refusing the lookup instead
        // would leave every client failing until the entry aged out.
        if self.conf.export_mode {
            if let Some(occupant) = self
                .get_ino(parent, Some(name))
                .filter(|ino| *ino != status.id as u64)
            {
                let (reclaim, was_canonical) = {
                    let inode = self.get_inode_mut_check(occupant, None)?;
                    let was_canonical = inode.parent == parent && inode.name == name;
                    inode.sub_ref(1);
                    inode.sub_link(1);
                    (inode.should_unref(), was_canonical)
                };
                self.get_dir_mut_check(parent)?.remove_child(name);
                if reclaim {
                    self.remove_inode(occupant);
                } else if was_canonical {
                    // A surviving hard link keeps a path for the old node.
                    self.repoint_to_surviving_link(occupant);
                }
            }
            self.drop_moved_from_dentry(parent, name, &status);
        }

        let ino = match self.get_inode_mut(parent, Some(name)) {
            Some(inode) => {
                // Path A: same (parent, name) dentry already cached.
                if inode.is_deleted() {
                    return err_fuse!(
                        libc::ENOENT,
                        "inode {} marked for deletion, suppress lookup revive",
                        inode.ino
                    );
                }

                if bump_kref {
                    inode.add_lookup(1);
                }
                inode.update_status(status);
                inode.ino
            }

            None => {
                // Resolve by server-id without holding a borrow across mutation.
                let existing_ino = if status.id > FUSE_ROOT_ID as i64 {
                    self.get_inode(status.id as u64, None).map(|i| i.ino)
                } else {
                    None
                };

                match existing_ino {
                    Some(ino) => {
                        // Cached inode: update lookup/ref/path without reinserting.
                        let inode = self.get_inode_mut_check(ino, None)?;
                        if inode.is_deleted() {
                            return err_fuse!(
                                libc::ENOENT,
                                "inode {} marked for deletion, suppress lookup revive",
                                inode.ino
                            );
                        }
                        if bump_kref {
                            inode.add_lookup(1);
                        }
                        inode.add_ref(1);
                        inode.update_status(status);
                        inode.parent = parent;
                        inode.name = name.to_owned();
                        ino
                    }

                    // Path C: brand-new inode.
                    None => {
                        let ino = self.next_id(status.id)?;
                        // Real LOOKUP / READDIRPLUS take a kernel lookup ref
                        // (n_lookup=1); plain READDIR takes none (n_lookup=0).
                        let n_lookup = if bump_kref { 1 } else { 0 };
                        let inode = Inode::with_status(ino, parent, name, status, n_lookup);
                        self.inodes.insert(ino, inode);
                        ino
                    }
                }
            }
        };

        // Link child name under parent directory.
        let dir = self.get_dir_mut_check(parent)?;
        dir.add_child(name.to_owned(), ino);

        self.get_inode_mut_check(ino, None)
    }

    /// Export mode: the master placed `status` at `(parent, name)`, and the
    /// node may still be cached under the name it had before another client
    /// moved it. A directory or a file with one link has no other name, so
    /// that dentry is stale: drop it and make `(parent, name)` the canonical
    /// name. Kept, the dentry would outlive the node and name nothing once the
    /// node is evicted. A file with several links keeps it, since that name
    /// may still be live.
    fn drop_moved_from_dentry(&mut self, parent: u64, name: &str, status: &FileStatus) {
        if status.id <= FUSE_ROOT_ID as i64 || (!status.is_dir && status.nlink > 1) {
            return;
        }
        let ino = status.id as u64;
        let Some((old_parent, old_name)) = self
            .inodes
            .get(&ino)
            .map(|inode| (inode.parent, inode.name.clone()))
        else {
            return;
        };
        if (old_parent == parent && old_name == name)
            || self.get_ino(old_parent, Some(&old_name)) != Some(ino)
        {
            return;
        }
        if let Some(dir) = self.inodes.get_mut(&old_parent) {
            dir.remove_child(&old_name);
        }
        if let Some(inode) = self.inodes.get_mut(&ino) {
            inode.sub_ref(1);
            inode.parent = parent;
            inode.name = name.to_owned();
        }
    }

    /// Point `ino`'s canonical `(parent, name)` at another surviving dentry.
    ///
    /// Used after unlink/rename removed one of several hard-link names: the
    /// canonical path must not keep naming the removed entry, or the next
    /// backend status refresh resolves a different file (or ENOENT).
    fn repoint_to_surviving_link(&mut self, ino: u64) -> bool {
        let replacement = self.inodes.iter().find_map(|(parent_ino, parent_inode)| {
            parent_inode.dir.as_ref().and_then(|entry| {
                entry.children.iter().find_map(|(child_name, child_ino)| {
                    (*child_ino == ino).then(|| (*parent_ino, child_name.clone()))
                })
            })
        });
        if let Some((new_parent, new_name)) = replacement {
            if let Some(inode) = self.get_inode_mut(ino, None) {
                inode.parent = new_parent;
                inode.name = new_name;
                return true;
            }
        }
        false
    }

    /// Read-only validation for one `lookup`, used by batched callers.
    ///
    /// Mirrors the fallible checks of `lookup` without mutating inode state,
    /// dentry mappings or lookup counters. Returns the status a subsequent
    /// `lookup` would report (a dirty inode keeps its local status).
    pub fn preview_lookup_status(
        &self,
        parent: u64,
        name: &str,
        status: &FileStatus,
    ) -> FuseResult<FileStatus> {
        Self::validate_backend_id(status.id)?;
        self.get_dir_check(parent)?;

        let existing_ino = self.get_ino(parent, Some(name)).or_else(|| {
            if status.id > FUSE_ROOT_ID as i64 {
                self.get_inode(status.id as u64, None)
                    .map(|inode| inode.ino)
            } else {
                None
            }
        });

        if let Some(ino) = existing_ino {
            let inode = self.get_inode_check(ino, None)?;
            // Export mode: a `(parent, name)` still occupied by another backend
            // inode means the name was replaced, not reused. `lookup` detaches
            // that dentry and installs the new inode under its own id, so the
            // preflight reports the incoming status instead of the stale one and
            // checks that the replacement is a usable node id before anything
            // mutates.
            let replaced = self.conf.export_mode
                && status.id != ino as i64
                && self.get_ino(parent, Some(name)) == Some(ino);
            if replaced {
                self.check_export_id_usable(status.id)?;
                return Ok(status.clone());
            }
            if inode.is_deleted() {
                return err_fuse!(
                    libc::ENOENT,
                    "inode {} marked for deletion, suppress lookup revive",
                    inode.ino
                );
            }
            if inode.is_dirty() {
                return Ok(inode.status.clone());
            }
        } else if self.conf.export_mode {
            self.check_export_id_usable(status.id)?;
        }

        Ok(status.clone())
    }

    /// Check a master-proven export chain before it touches the tree.
    ///
    /// `chain[0]` is the export root, which already lives at `FUSE_ROOT_ID`; every
    /// later element becomes a node named by its backend id. A malformed chain is
    /// refused here so [`Self::graft_export_chain`] cannot fail halfway through.
    fn validate_export_chain(&self, chain: &[FileStatus]) -> FuseResult<()> {
        if !self.conf.export_mode {
            return err_fuse!(libc::EINVAL, "export chains require the export profile");
        }
        if chain.len() < 2 {
            return err_fuse!(
                libc::EIO,
                "export chain of {} entries names no node",
                chain.len()
            );
        }
        if chain.len() > FUSE_PATH_MAX_DEPTH {
            return err_fuse!(libc::ENAMETOOLONG, "export chain is too deep");
        }
        if !chain[0].is_dir {
            return err_fuse!(libc::EIO, "export root {} is not a directory", chain[0].id);
        }

        let mut seen = std::collections::HashSet::with_capacity(chain.len());
        seen.insert(chain[0].id);
        for (idx, status) in chain.iter().enumerate().skip(1) {
            Self::validate_backend_id(status.id)?;
            if status.id <= FUSE_ROOT_ID as i64 || status.id as u64 == FUSE_UNKNOWN_INO {
                return err_fuse!(
                    libc::EIO,
                    "export chain carries the reserved backend id {}",
                    status.id
                );
            }
            if !seen.insert(status.id) {
                return err_fuse!(libc::EIO, "export chain repeats backend id {}", status.id);
            }
            let name = status.name.as_str();
            if name.is_empty()
                || name == FUSE_CURRENT_DIR
                || name == FUSE_PARENT_DIR
                || name.contains(FUSE_PATH_SEPARATOR)
            {
                return err_fuse!(libc::EIO, "export chain carries the name {:?}", name);
            }
            if idx + 1 < chain.len() && !status.is_dir {
                return err_fuse!(
                    libc::ENOTDIR,
                    "export chain walks through the non-directory {}",
                    status.id
                );
            }
            if let Some(cached) = self.inodes.get(&(status.id as u64)) {
                if cached.status.is_dir != status.is_dir {
                    return err_fuse!(libc::EIO, "backend identity changed for node {}", status.id);
                }
                if cached.is_deleted() {
                    return err_fuse!(
                        libc::ENOENT,
                        "inode {} marked for deletion, suppress lookup revive",
                        status.id
                    );
                }
            }
        }
        Ok(())
    }

    /// Drop the dentry `(parent, name) -> ino`, the way a rename-over or an
    /// unlink does: the node survives under its own id until the kernel forgets
    /// it, but it no longer answers to a name.
    fn detach_dentry(&mut self, parent: u64, name: &str, ino: u64) {
        if let Some(dir) = self.inodes.get_mut(&parent).and_then(|n| n.dir.as_mut()) {
            dir.remove_child(name);
        }
        let reclaim = match self.inodes.get_mut(&ino) {
            Some(inode) => {
                inode.sub_ref(1);
                inode.sub_link(1);
                inode.should_unref() && inode.dir.as_ref().is_none_or(|d| d.children.is_empty())
            }
            None => false,
        };
        if reclaim {
            self.remove_inode(ino);
        }
    }

    /// Rebuild the cached ancestry of a node the daemon no longer holds, from a
    /// chain the master proved live (export profile, #782).
    ///
    /// The kernel decodes a cold file handle with `LOOKUP(nodeid, ".")`; the
    /// nodeid is the backend inode id, so the node can be named again without
    /// inventing any identity. `chain` runs from the export root down to the
    /// requested node. No node takes a kernel lookup reference: the kernel has
    /// not been told about any of them yet, and the lookup that follows takes
    /// its own reference through the ordinary path. A dentry that disagrees with
    /// the chain is stale by construction (the master is the authority) and is
    /// detached rather than reused under another identity.
    ///
    /// The chain is validated in full before the first mutation, so a refused
    /// chain leaves the tree untouched.
    pub fn graft_export_chain(&mut self, chain: &[FileStatus]) -> FuseResult<()> {
        self.validate_export_chain(chain)?;

        let mut parent = FUSE_ROOT_ID;
        for status in &chain[1..] {
            let ino = status.id as u64;
            let name = status.name.as_str();

            if let Some(occupant) = self.get_ino(parent, Some(name)).filter(|o| *o != ino) {
                self.detach_dentry(parent, name, occupant);
            }

            let linked = self.get_ino(parent, Some(name)) == Some(ino);
            // The dentry this inode is currently known by, when the chain says
            // it lives somewhere else now: a rename drops that name.
            let moved_from = match self.inodes.get(&ino) {
                Some(inode) if inode.parent != parent || inode.name != name => {
                    Some((inode.parent, inode.name.clone()))
                }
                _ => None,
            };
            match self.inodes.get_mut(&ino) {
                Some(inode) => {
                    inode.update_status(status.clone());
                    inode.parent = parent;
                    inode.name = name.to_owned();
                    if !linked {
                        inode.add_ref(1);
                    }
                }
                None => {
                    self.inodes.insert(
                        ino,
                        Inode::with_status(ino, parent, name, status.clone(), 0),
                    );
                }
            }
            // A rename does not keep the moved-from name (`DirTree::rename`
            // drops it), so the graft must drop it too. Leaving it behind keeps
            // serving a name the master no longer resolves, and once that name
            // is reused the stale entry fails every lookup with EIO. Only the
            // name goes away: the link itself did not, so `nlink` is untouched.
            if let Some((old_parent, old_name)) = moved_from {
                if self.get_ino(old_parent, Some(&old_name)) == Some(ino) {
                    if let Some(dir) = self
                        .inodes
                        .get_mut(&old_parent)
                        .and_then(|node| node.dir.as_mut())
                    {
                        dir.remove_child(&old_name);
                    }
                    if let Some(inode) = self.inodes.get_mut(&ino) {
                        inode.sub_ref(1);
                    }
                }
            }
            self.get_dir_mut_check(parent)?
                .add_child(name.to_owned(), ino);
            parent = ino;
        }
        Ok(())
    }

    pub fn unlink(
        &mut self,
        parent: u64,
        name: &str,
        mark_delete: bool,
    ) -> FuseResult<(bool, UnlinkRollback)> {
        let ino = self.get_ino_check(parent, Some(name))?;
        let (canonical_parent, canonical_name, was_canonical) = {
            let inode = self.get_inode_check(ino, None)?;
            let was_canonical = inode.parent == parent && inode.name == name;
            (inode.parent, inode.name.clone(), was_canonical)
        };
        let (last_link, should_remove, set_inode_mark_delete) = {
            let inode = self.get_inode_mut_check(ino, None)?;
            // Only mark the whole inode deleted when removing its last link.
            // Otherwise remaining hardlink names would see is_deleted() and
            // LOOKUP would spuriously return ENOENT (LTP prot_hsymlinks cleanup).
            let last_link = inode.nlink <= 1;
            let set_inode_mark_delete = mark_delete && last_link;
            if set_inode_mark_delete {
                inode.mark_delete = true;
            }
            inode.sub_ref(1);
            inode.sub_link(1);
            (last_link, inode.should_unref(), set_inode_mark_delete)
        };

        // Remove directory entry; keep parent inode's `DirEntry` even when `children` is empty.
        let dir = self.get_dir_mut_check(parent)?;
        dir.remove_child(name);
        if mark_delete {
            dir.mark_deleted_child(name);
        }

        // get_path(ino) is used for subsequent opens. If the canonical dentry
        // was removed, repoint it at one of the surviving hard-link names.
        let mut repointed = false;
        if !last_link && was_canonical {
            repointed = self.repoint_to_surviving_link(ino);
        }

        if should_remove && !mark_delete {
            self.remove_inode(ino);
        }

        let rollback = UnlinkRollback {
            ino,
            parent,
            name: name.to_owned(),
            set_inode_mark_delete,
            canonical_parent,
            canonical_name,
            repointed,
        };
        Ok((last_link, rollback))
    }

    pub fn restore_unlink(&mut self, rb: UnlinkRollback) -> FuseResult<()> {
        if self.get_inode(rb.ino, None).is_none() {
            if let Ok(dir) = self.get_dir_mut_check(rb.parent) {
                dir.clear_deleted_child(&rb.name);
            }
            return Ok(());
        }

        if rb.repointed {
            let inode = self.get_inode_mut_check(rb.ino, None)?;
            inode.parent = rb.canonical_parent;
            inode.name = rb.canonical_name.clone();
        }

        {
            let inode = self.get_inode_mut_check(rb.ino, None)?;
            inode.add_ref(1);
            inode.add_link(1);
            inode.mark_delete = false;
        }

        let parent_dir = self.get_dir_mut_check(rb.parent)?;
        parent_dir.add_child(rb.name, rb.ino);
        Ok(())
    }

    pub fn canonical_matches(&self, ino: u64, parent: u64, name: &str) -> bool {
        self.get_inode(ino, None)
            .is_some_and(|inode| inode.parent == parent && inode.name == name)
    }

    pub fn repoint_canonical(&mut self, ino: u64, parent: u64, name: String) -> FuseResult<()> {
        let inode = self.get_inode_mut_check(ino, None)?;
        inode.parent = parent;
        inode.name = name;
        Ok(())
    }

    pub fn cached_dir_inos(&self) -> Vec<u64> {
        self.inodes
            .iter()
            .filter(|(_, inode)| inode.status.is_dir)
            .map(|(ino, _)| *ino)
            .collect()
    }

    pub fn forget(&mut self, ino: u64, n_lookup: u64) -> FuseResult<()> {
        let should_unref = match self.get_inode_mut(ino, None) {
            None => return Ok(()),
            Some(inode) => {
                inode.sub_lookup(n_lookup);
                inode.should_unref()
            }
        };
        if should_unref {
            self.remove_inode(ino);
        }

        Ok(())
    }

    /// POSIX rename checks against dentry state. Under write-back, uncommitted creates
    /// exist only in the dentry cache; the backend would see an empty destination directory.
    pub fn check_rename_conflict(
        &self,
        old_id: u64,
        old_name: &str,
        new_id: u64,
        new_name: &str,
    ) -> FuseResult<()> {
        let Some(dst_ino) = self.get_ino(new_id, Some(new_name)) else {
            return Ok(());
        };
        let Some(src_ino) = self.get_ino(old_id, Some(old_name)) else {
            return Ok(());
        };
        if dst_ino == src_ino {
            return Ok(());
        }

        let dst = self.get_inode_check(dst_ino, None)?;
        let src = self.get_inode_check(src_ino, None)?;

        let src_is_file = !src.status.is_dir;
        let dst_is_file = !dst.status.is_dir;

        if src_is_file && !dst_is_file {
            return err_fuse!(
                libc::EISDIR,
                "cannot rename file {} onto directory {}",
                old_name,
                new_name
            );
        }
        if !src_is_file && dst_is_file {
            return err_fuse!(
                libc::ENOTDIR,
                "cannot rename directory {} onto file {}",
                old_name,
                new_name
            );
        }
        if !src_is_file && !dst_is_file {
            dst.ensure_dir_empty()?;
        }
        Ok(())
    }

    pub fn exchange(
        &mut self,
        old_id: u64,
        old_name: &str,
        new_id: u64,
        new_name: &str,
    ) -> FuseResult<()> {
        let old_ino = self.get_ino_check(old_id, Some(old_name))?;
        let new_ino = self.get_ino_check(new_id, Some(new_name))?;
        if old_ino == new_ino {
            return Ok(());
        }

        self.get_dir_mut_check(old_id)?.remove_child(old_name);
        self.get_dir_mut_check(new_id)?.remove_child(new_name);
        self.get_dir_mut_check(old_id)?
            .add_child(old_name.to_string(), new_ino);
        self.get_dir_mut_check(new_id)?
            .add_child(new_name.to_string(), old_ino);

        {
            let inode = self.get_inode_mut_check(old_ino, None)?;
            inode.parent = new_id;
            inode.name = new_name.to_string();
        }
        {
            let inode = self.get_inode_mut_check(new_ino, None)?;
            inode.parent = old_id;
            inode.name = old_name.to_string();
        }
        Ok(())
    }

    pub fn rename(
        &mut self,
        old_id: u64,
        old_name: &str,
        new_id: u64,
        new_name: &str,
    ) -> FuseResult<()> {
        self.get_dir_check(new_id)?;

        let old_ino = self.get_ino_check(old_id, Some(old_name))?;

        // If the target exists, unlink it first to avoid inode leaks.
        let mut replaced_survivor: Option<(u64, bool)> = None;
        // Same inode (rename-in-place / hard-link corner cases): POSIX requires success with no-op.
        if let Some(existing_ino) = self.get_ino(new_id, Some(new_name)) {
            if existing_ino == old_ino {
                return Ok(());
            }
            let (should_remove, was_canonical) = {
                let inode = self.get_inode_mut_check(existing_ino, None)?;
                let was_canonical = inode.parent == new_id && inode.name == new_name;
                inode.sub_ref(1);
                inode.sub_link(1);
                (inode.should_unref(), was_canonical)
            };
            if should_remove {
                self.remove_inode(existing_ino);
            } else {
                replaced_survivor = Some((existing_ino, was_canonical));
            }
        }

        // Remove old directory entry.
        let old_dir = self.get_dir_mut_check(old_id)?;
        old_dir.remove_child(old_name);

        // Insert new directory entry.
        let new_dir = self.get_dir_mut_check(new_id)?;
        new_dir.add_child(new_name.to_string(), old_ino);

        let inode = self.get_inode_mut_check(old_ino, None)?;
        inode.parent = new_id;
        inode.name = new_name.to_string();

        if let Some((survivor, was_canonical)) = replaced_survivor {
            if was_canonical {
                // The replaced name now points at the renamed source. Repoint
                // the survivor only after the new entry is in place, otherwise
                // the search still finds the entry that is about to be replaced.
                self.repoint_to_surviving_link(survivor);
            }
            if let Some(inode) = self.get_inode_mut(survivor, None) {
                inode.bump_status_ctime(LocalTime::mills() as i64);
                inode.invalid_cache();
            }
        }

        Ok(())
    }

    pub fn link(
        &mut self,
        old_id: u64,
        new_id: u64,
        new_name: &str,
        status: FileStatus,
    ) -> FuseResult<&Inode> {
        let new_dir = self.get_dir_mut_check(new_id)?;
        new_dir.add_child(new_name.to_string(), old_id);

        let inode = self.get_inode_mut_check(old_id, None)?;
        inode.add_ref(1);
        inode.add_lookup(1);
        inode.add_link(1);

        inode.update_status(status);
        // Hardlinks share one inode across multiple (parent, name) dentries.
        // Keep the original primary parent/name so get_path / clear_mark_delete
        // and deferred-delete do not jump to the newest hardlink location.
        // Unlink/lookup resolve paths via the caller's (parent, name), not these fields.

        Ok(inode)
    }

    pub fn try_get_path(&self, parent: u64, name: Option<&str>) -> FuseResult<Path> {
        let mut segments: Vec<&str> = Vec::with_capacity(8);
        let mut seg_bytes = 0usize;

        if let Some(v) = name {
            seg_bytes += v.len();
            segments.push(v);
        }
        let mut inode = self.get_inode_check(parent, None)?;
        while !inode.is_root() {
            seg_bytes += inode.name.len();
            segments.push(inode.name.as_str());
            inode = self.get_inode_check(inode.parent, None)?;

            if segments.len() >= FUSE_PATH_MAX_DEPTH {
                return err_fuse!(libc::ENAMETOOLONG, "too many path segments");
            }
        }

        seg_bytes += self.conf.fs_path.len();
        segments.push(&self.conf.fs_path);
        seg_bytes += segments.len();

        let mut path = String::with_capacity(seg_bytes);
        for seg in segments.iter().rev() {
            if !path.is_empty() && !path.ends_with(FUSE_PATH_SEPARATOR) {
                path.push_str(FUSE_PATH_SEPARATOR);
            }
            path.push_str(seg);
        }
        Ok(Path::from_str(path)?)
    }

    pub fn get_path_common(&self, parent: u64, name: Option<&str>) -> FuseResult<Path> {
        self.try_get_path(parent, name)
    }

    pub fn get_path(&self, ino: u64) -> FuseResult<Path> {
        self.get_path_common(ino, None)
    }

    pub fn get_path_name(&self, parent: u64, name: &str) -> FuseResult<Path> {
        self.try_get_path(parent, Some(name))
    }

    /// Clear deferred-delete state after delete completion so release does not delete twice.
    pub fn clear_mark_delete(&mut self, ino: u64) -> FuseResult<()> {
        // Limit the inode borrow before calling get_dir_mut_check, which also borrows inodes.
        let (parent, name) = {
            let Some(inode) = self.inodes.get_mut(&ino) else {
                return Ok(());
            };
            inode.mark_delete = false;
            inode.deferred_delete_path = None;
            inode.deferred_delete_master_id = None;
            (inode.parent, inode.name.clone())
        };
        // A missing parent directory means there is no deleted_children entry
        // left to clear: the ancestor was evicted. Treat it as nothing to do
        // (same convention as `clear_unlink_state`) instead of failing the
        // whole successful deferred delete with ENOENT (#1395).
        if let Ok(dir) = self.get_dir_mut_check(parent) {
            dir.clear_deleted_child(&name);
        }
        Ok(())
    }

    pub fn mark_scan_complete(&mut self, ino: u64) -> FuseResult<()> {
        let dir = self.get_dir_mut_check(ino)?;
        dir.scan_complete = true;
        Ok(())
    }

    pub fn mark_dirty_commit(&mut self, ino: u64) -> Option<SetAttrOpts> {
        let inode = self.get_inode_mut(ino, None)?;

        if matches!(inode.lifecycle, Lifecycle::Dirty) {
            inode.last_access = LocalTime::mills();
            inode.lifecycle = Lifecycle::Cached;
            Some(inode.to_set_opts())
        } else {
            None
        }
    }

    pub fn pending_delete(&self, ino: u64) -> bool {
        let inode = self.get_inode(ino, None);
        match inode {
            None => false,
            Some(inode) => inode.is_deleted(),
        }
    }

    /// Record the unlink-time Curvine path and master file id for a pending
    /// deferred delete.
    ///
    /// `fs_unlink` calls this right after `unlink(.., true)` under `lock_path`,
    /// so the stored path is exactly what the unlink resolved and the correct
    /// backend deletion target for the release-time fallback (#1395). The
    /// master id lets release verify the path still points at the same file
    /// before deleting it (renames after unlink can reuse the name).
    pub fn set_deferred_delete_path(&mut self, ino: u64, path: String) {
        if let Some(inode) = self.inodes.get_mut(&ino) {
            inode.deferred_delete_path = Some(path);
            // The master file id captured when this inode was materialized
            // (before `status.id` was re-stamped with the FUSE ino).
            inode.deferred_delete_master_id = inode.master_id;
        }
    }

    /// The recorded unlink-time path of a pending deferred delete, if any.
    pub fn deferred_delete_path(&self, ino: u64) -> Option<String> {
        self.get_inode(ino, None)
            .filter(|inode| inode.is_deleted())
            .and_then(|inode| inode.deferred_delete_path.clone())
    }

    /// The recorded master file id of a pending deferred delete, if any.
    pub fn deferred_delete_master_id(&self, ino: u64) -> Option<i64> {
        self.get_inode(ino, None)
            .filter(|inode| inode.is_deleted())
            .and_then(|inode| inode.deferred_delete_master_id)
    }

    /// The master-side file id captured when `ino` was materialized, before
    /// `status.id` is re-stamped with the FUSE ino (#1395).
    pub fn master_id(&self, ino: u64) -> Option<i64> {
        self.get_inode(ino, None).and_then(|inode| inode.master_id)
    }

    /// Overwrite the master file id recorded for `ino` (#2692).
    ///
    /// `fs_create` feeds `lookup` a handle snapshot already re-stamped with
    /// the FUSE ino, so an inode first materialized by that lookup records the
    /// ino instead of the backend file id. The create caller passes the id from
    /// the backend status it just opened, which is authoritative for that
    /// path.
    pub fn set_master_id(&mut self, ino: u64, master_id: i64) {
        if master_id <= 0 {
            return;
        }
        if let Some(inode) = self.inodes.get_mut(&ino) {
            inode.master_id = Some(master_id);
        }
    }

    pub fn persist(&self, writer: &mut StateWriter) -> FuseResult<()> {
        writer.write_len(self.id_creator.get())?;
        writer.write_len(self.inodes.len() as u64)?;
        for inode in self.inodes.values() {
            writer.write_struct(inode)?;
        }
        writer.flush()?;
        Ok(())
    }

    pub fn restore(&mut self, reader: &mut StateReader) -> FuseResult<()> {
        let id_creator_value = reader.read_len()?;
        self.id_creator = AtomicCounter::new(id_creator_value);

        let inodes_count = reader.read_len()?;
        self.inodes.reserve(inodes_count as usize);
        for _ in 0..inodes_count {
            let inode: Inode = reader.read_struct()?;
            // Export handles name nodes by id, so a snapshot from a non-export
            // run is unusable: it carries ids the daemon invented, and restoring
            // them would let one backend inode appear under two node ids, one of
            // which the kernel may still hold. Refuse to start instead.
            if self.conf.export_mode
                && inode.ino != FUSE_ROOT_ID
                && inode.master_id != Some(inode.ino as i64)
            {
                return err_fuse!(
                    libc::EIO,
                    "export mode cannot restore the dcache entry for node {} \
                     (backend inode {:?}): the snapshot was written outside export mode",
                    inode.ino,
                    inode.master_id
                );
            }
            self.inodes.insert(inode.ino, inode);
        }

        Ok(())
    }

    /// Full child snapshot for a directory: children in dictionary order, with `.` / `..` prepended.
    /// For a non-directory, returns only that inode's status (no dot entries).
    pub fn list_status(&self, ino: u64) -> FuseResult<Vec<FileStatus>> {
        let inode = self.get_inode_check(ino, None)?;
        if !inode.is_dir {
            return Ok(vec![inode.status.clone()]);
        }

        let dir = try_option_ref!(inode.dir);
        let mut res = Vec::with_capacity(dir.children.len() + 2);
        res.push(FuseUtils::new_dot_status(FUSE_CURRENT_DIR));
        res.push(FuseUtils::new_dot_status(FUSE_PARENT_DIR));
        for ino in dir.children.values() {
            let child = self.get_inode_check(*ino, None)?;
            res.push(child.clone_status());
        }
        Ok(res)
    }

    /// Return dirty children so local uncommitted changes override remote readdir results.
    pub fn list_dirty(&self, ino: u64) -> FuseResult<Vec<FileStatus>> {
        let inode = self.get_inode_check(ino, None)?;
        if !inode.is_dir {
            return Ok(vec![]);
        }

        let dir = try_option_ref!(inode.dir);
        let mut res = Vec::new();
        for ino in dir.children.values() {
            let child = self.get_inode_check(*ino, None)?;
            if child.is_dirty() {
                res.push(child.clone_status());
            }
        }
        Ok(res)
    }

    pub fn nodes_iter(&self) -> Iter<'_, u64, Inode> {
        self.inodes.iter()
    }

    /// Finds expired inodes that may be evicted, returning their inode numbers. Runs under the
    /// read lock, so it must not mutate.
    ///
    /// The result is **advisory**: a snapshot taken under one lock hold, not an eviction decision.
    /// `evict` must re-run `can_evict` and the open-handle check under the write lock, because a
    /// candidate can be re-referenced by a LOOKUP, opened, marked for delete, or get a child again
    /// before its batch runs.
    ///
    /// Every read taken here is therefore only a pre-filter -- including `n_lookup` inside
    /// `can_evict`, which is why that counter may be read without stronger ordering guarantees; the
    /// load that actually decides an eviction is the one `evict` takes under the write lock.
    ///
    /// The snapshot is a full `Vec<u64>` of expired inos: 8 bytes each, so ~8 MB for a million
    /// candidates, allocated before the first batch is evicted. That is deliberate -- evicting
    /// while scanning would either hold the write lock for the whole sweep (what this split
    /// replaced) or force a rescan from the start for every batch.
    pub fn evict_candidates(&self, has_handle: impl Fn(u64) -> bool) -> Vec<u64> {
        let ttl = self.cache_ttl;
        self.inodes
            .values()
            .filter(|inode| inode.can_evict(ttl) && !has_handle(inode.ino))
            .map(|inode| inode.ino)
            .collect()
    }

    pub fn reclaim_unreferenced(&mut self, ino: u64, parent: u64, name: &str) -> bool {
        if matches!(self.get_ino(parent, Some(name)), Some(current) if current != ino) {
            return false;
        }
        let Some(inode) = self.inodes.get(&ino) else {
            return false;
        };
        let has_children = inode
            .dir
            .as_ref()
            .is_some_and(|dir| !dir.children.is_empty());
        if !inode.should_unref() || has_children {
            return false;
        }
        if let Some(dir) = self.inodes.get_mut(&parent) {
            dir.remove_child(name);
        }
        self.remove_inode(ino);
        true
    }

    /// Evicts `inos`, re-checking each one: the tree may have changed since
    /// `evict_candidates` ran under a separate lock.
    pub fn evict(&mut self, inos: &[u64], has_handle: impl Fn(u64) -> bool) -> usize {
        let ttl = self.cache_ttl;
        let mut evicted = 0;
        for ino in inos {
            let Some(inode) = self.inodes.get(ino) else {
                continue;
            };
            // Mandatory, not redundant. This write-lock hold is where the eviction decision is
            // taken; the candidate came from a scan under a *different* lock hold and may have been
            // re-looked-up, opened, marked deleted, or given a child since. Removing this check
            // would evict a live inode.
            if !inode.can_evict(ttl) || has_handle(*ino) {
                continue;
            }
            let parent = inode.parent;
            let name = inode.name.clone();
            if let Some(dir) = self.inodes.get_mut(&parent) {
                dir.remove_child(&name)
            }
            self.remove_inode(*ino);
            evicted += 1;
        }
        evicted
    }
}

impl Default for DirTree {
    fn default() -> Self {
        Self::new(FuseConf::default())
    }
}

#[cfg(test)]
mod graft_tests {
    use super::DirTree;
    use crate::FUSE_ROOT_ID;
    use curvine_config::FuseConf;
    use curvine_model::FileStatus;

    fn export_tree() -> DirTree {
        DirTree::new(FuseConf {
            export_mode: true,
            ..Default::default()
        })
    }

    fn dir(name: &str, id: i64) -> FileStatus {
        FileStatus::with_name(id, name.to_string(), true)
    }

    fn file(name: &str, id: i64) -> FileStatus {
        FileStatus::with_name(id, name.to_string(), false)
    }

    /// Export root 10 holds `a/b/leaf.bin`.
    fn deep_chain() -> Vec<FileStatus> {
        vec![
            dir("export", 10),
            dir("a", 20),
            dir("b", 30),
            file("leaf.bin", 40),
        ]
    }

    #[test]
    fn graft_names_every_node_by_its_backend_id() {
        let mut tree = export_tree();
        tree.graft_export_chain(&deep_chain()).unwrap();

        for (parent, name, ino) in [(FUSE_ROOT_ID, "a", 20), (20, "b", 30), (30, "leaf.bin", 40)] {
            assert_eq!(tree.get_ino(parent, Some(name)), Some(ino), "{name}");
        }
        assert_eq!(tree.get_path(40).unwrap().path(), "/a/b/leaf.bin");
    }

    #[test]
    fn graft_takes_no_kernel_reference() {
        let mut tree = export_tree();
        tree.graft_export_chain(&deep_chain()).unwrap();

        for ino in [20, 30, 40] {
            assert_eq!(
                tree.get_inode(ino, None).unwrap().n_lookup(),
                0,
                "ino {ino}"
            );
        }
    }

    #[test]
    fn graft_is_idempotent() {
        let mut tree = export_tree();
        tree.graft_export_chain(&deep_chain()).unwrap();
        let before = tree.inode_lens();
        tree.graft_export_chain(&deep_chain()).unwrap();

        assert_eq!(tree.inode_lens(), before);
        for ino in [20, 30, 40] {
            assert_eq!(tree.get_inode(ino, None).unwrap().ref_ctr, 1, "ino {ino}");
        }
    }

    #[test]
    fn grafted_nodes_are_released_by_ttl_eviction() {
        let mut tree = export_tree();
        tree.graft_export_chain(&deep_chain()).unwrap();
        // The ordinary lookup that follows takes the kernel reference, and the
        // kernel's FORGET drops it again.
        tree.get_inode(40, None).unwrap().add_lookup(1);
        tree.forget(40, 1).unwrap();
        for ino in [20, 30, 40] {
            tree.get_inode_mut(ino, None).unwrap().last_access = 0;
        }

        // A directory leaves only after its children, one level per sweep.
        for _ in 0..3 {
            let candidates = tree.evict_candidates(|_| false);
            tree.evict(&candidates, |_| false);
        }
        assert_eq!(tree.inode_lens(), 1);
    }

    #[test]
    fn graft_detaches_a_dentry_the_master_says_is_stale() {
        let mut tree = export_tree();
        tree.lookup(FUSE_ROOT_ID, "a", dir("a", 99), true).unwrap();
        tree.graft_export_chain(&deep_chain()).unwrap();

        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("a")), Some(20));
        // The replaced directory survives under its own id while the kernel
        // still holds it, but no name reaches it any more.
        let old = tree.get_inode(99, None).unwrap();
        assert_eq!(old.n_lookup(), 1);
        assert!(old.is_unlinked());
    }

    #[test]
    fn graft_repoints_a_node_that_moved() {
        let mut tree = export_tree();
        tree.lookup(FUSE_ROOT_ID, "old", dir("old", 30), true)
            .unwrap();
        tree.graft_export_chain(&deep_chain()).unwrap();

        let moved = tree.get_inode(30, None).unwrap();
        assert_eq!((moved.parent, moved.name.as_str()), (20, "b"));
        assert_eq!(tree.get_path(40).unwrap().path(), "/a/b/leaf.bin");
        // The moved-from name is gone: a rename drops it rather than keeping a
        // second dentry, so the daemon cannot keep answering `/old`.
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("old")), None);
        assert_eq!(moved.ref_ctr, 1, "one count: the dentry at the new name");
    }

    #[test]
    fn refused_chain_leaves_the_tree_untouched() {
        let mut tree = export_tree();
        let before = tree.inode_lens();

        let mut repeated = deep_chain();
        repeated[3] = file("leaf.bin", 20);
        let mut reserved = deep_chain();
        reserved[2] = dir("b", FUSE_ROOT_ID as i64);
        let mut dotted = deep_chain();
        dotted[1] = dir("..", 20);
        let mut through_file = deep_chain();
        through_file[2] = file("b", 30);
        let mut negative = deep_chain();
        negative[3] = file("leaf.bin", -4);

        for chain in [repeated, reserved, dotted, through_file, negative] {
            assert!(tree.graft_export_chain(&chain).is_err());
            assert_eq!(tree.inode_lens(), before);
        }
        assert!(tree.graft_export_chain(&deep_chain()[..1]).is_err());
        assert!(tree.graft_export_chain(&[]).is_err());
    }

    #[test]
    fn graft_refuses_a_cached_node_of_another_type() {
        let mut tree = export_tree();
        tree.lookup(FUSE_ROOT_ID, "other", file("other", 30), true)
            .unwrap();
        assert!(tree.graft_export_chain(&deep_chain()).is_err());
        assert!(tree.get_inode(20, None).is_none());
    }

    #[test]
    fn graft_requires_the_export_profile() {
        let mut tree = DirTree::new(FuseConf::default());
        assert!(tree.graft_export_chain(&deep_chain()).is_err());
    }
}

#[cfg(test)]
mod test {
    use crate::fs::dcache::DirTree;
    use crate::FUSE_ROOT_ID;
    use curvine_config::FuseConf;
    use curvine_model::FileStatus;

    /// Unbatched scan + evict in one call, for tests only. Production eviction goes through
    /// `NodeState::clear`, which releases the write lock between batches.
    fn evict_all(t: &mut DirTree, has_handle: impl Fn(u64) -> bool) {
        let candidates = t.evict_candidates(&has_handle);
        t.evict(&candidates, &has_handle);
    }

    fn dir_st(name: &str, id: i64) -> FileStatus {
        FileStatus {
            is_dir: true,
            name: name.to_string(),
            path: format!("/{name}"),
            id,
            ..Default::default()
        }
    }

    fn file_st(name: &str, id: i64) -> FileStatus {
        FileStatus {
            is_dir: false,
            name: name.to_string(),
            id,
            ..Default::default()
        }
    }

    /// After lookup → rename → link → unlink and forget, the tree and ref counts stay consistent.
    #[test]
    fn create_lookup_rename_link_unlink_forget_keeps_tree_consistent() {
        let mut t = DirTree::default();

        t.lookup(FUSE_ROOT_ID, "d", dir_st("d", 100), true).unwrap();
        assert!(t.get_inode_check(100, None).unwrap().is_dir);
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("d")).unwrap().ino, 100);

        let f = t
            .lookup(FUSE_ROOT_ID, "f", file_st("f", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 1);

        t.rename(FUSE_ROOT_ID, "f", 100, "g").unwrap();
        assert!(t.get_inode(FUSE_ROOT_ID, Some("f")).is_none());
        assert_eq!(t.get_inode(100, Some("g")).unwrap().ino, f);

        t.link(f, FUSE_ROOT_ID, "h", file_st("h", f as i64))
            .unwrap();
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("h")).unwrap().ino, f);
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 2);

        t.unlink(FUSE_ROOT_ID, "h", false).unwrap();
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);

        t.forget(f, 2).unwrap();
        assert!(t.get_inode(f, None::<&str>).is_some());
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 0);
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode(100, Some("g")).unwrap().ino, f);

        t.unlink(100, "g", false).unwrap();
        assert!(t.get_inode(f, None::<&str>).is_none());

        assert!(t.get_inode_check(100, None).is_ok());
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("d")).unwrap().ino, 100);
    }

    /// Single path, single lookup: after `unlink`, `n_lookup` stays 1 (kernel still holds dentry);
    /// inode must remain in dcache (deferred delete relies on this); `forget` drops `n_lookup` then removes inode.
    #[test]
    fn unlink_drops_inode_when_last_ref_forget_is_idempotent() {
        let mut t = DirTree::default();
        let f = t
            .lookup(FUSE_ROOT_ID, "x", file_st("x", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 1);
        t.unlink(FUSE_ROOT_ID, "x", false).unwrap();
        // ref_ctr=0 but n_lookup=1 → should_unref() false → inode kept
        assert!(t.get_inode(f, None).is_some());
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 0);
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 1);

        // forget clears n_lookup → should_unref() true → inode removed
        t.forget(f, 1).unwrap();
        assert!(t.get_inode(f, None).is_none());

        // Second forget is idempotent
        t.forget(f, 1).unwrap();
        assert!(t.get_inode(f, None).is_none());
    }

    #[test]
    fn reclaim_unreferenced_tolerates_missing_dentry() {
        let mut t = DirTree::default();
        let mut status = dir_st("d", 300);
        status.nlink = 2;
        let d = t.lookup(FUSE_ROOT_ID, "d", status, true).unwrap().ino;
        t.forget(d, 1).unwrap();
        assert_eq!(t.get_inode_check(d, None).unwrap().n_lookup(), 0);

        t.unlink(FUSE_ROOT_ID, "d", true).unwrap();
        assert!(t.get_ino(FUSE_ROOT_ID, Some("d")).is_none());
        assert!(t.reclaim_unreferenced(d, FUSE_ROOT_ID, "d"));
        assert!(t.get_inode(d, None).is_none());
    }

    #[test]
    fn reclaim_unreferenced_keeps_recreated_name() {
        let mut t = DirTree::default();
        let mut status = dir_st("d", 310);
        status.nlink = 2;
        let d = t.lookup(FUSE_ROOT_ID, "d", status, true).unwrap().ino;
        t.forget(d, 1).unwrap();
        t.unlink(FUSE_ROOT_ID, "d", true).unwrap();

        let replacement = t
            .lookup(FUSE_ROOT_ID, "d", dir_st("d", 311), true)
            .unwrap()
            .ino;
        assert!(!t.reclaim_unreferenced(d, FUSE_ROOT_ID, "d"));
        assert!(
            t.get_inode(d, None).is_some(),
            "the tombstone stays while the name points elsewhere"
        );
        assert_eq!(
            t.get_ino(FUSE_ROOT_ID, Some("d")),
            Some(replacement),
            "the replacement dentry must survive"
        );
    }

    /// After forget clears n_lookup on a looked-up file, unlink should remove the inode.
    #[test]
    fn create_then_forget_then_unlink() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "c", file_st("c", 200), true)
            .unwrap();
        let n0 = t.get_inode_check(200, None).unwrap().n_lookup();
        t.forget(200, n0).unwrap();
        assert_eq!(t.get_inode_check(200, None).unwrap().n_lookup(), 0);
        t.unlink(FUSE_ROOT_ID, "c", false).unwrap();
        assert!(t.get_inode(200, None).is_none());
    }

    /// plain READDIR materializes a child into the dcache but must NOT
    /// take a kernel lookup ref (the kernel never sends a FORGET for it). New inode
    /// gets ref_ctr=1, n_lookup=0; a repeat readdir does not accumulate n_lookup.
    #[test]
    fn readdir_does_not_increment_lookup_refs() {
        let mut t = DirTree::default();
        // Path C: brand-new inode via readdir.
        let f = t
            .lookup(FUSE_ROOT_ID, "r", file_st("r", 0), false)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 0);

        // Path A: repeat readdir on same name leaves n_lookup at 0.
        t.lookup(FUSE_ROOT_ID, "r", file_st("r", 0), false).unwrap();
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 0);
    }

    /// READDIRPLUS keeps the kernel-lookup-ref semantics of a real
    /// LOOKUP (n_lookup += 1 each time), balanced later by FORGET.
    #[test]
    fn readdirplus_increments_lookup_refs() {
        let mut t = DirTree::default();
        let f = t
            .lookup(FUSE_ROOT_ID, "p", file_st("p", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 1);
        t.lookup(FUSE_ROOT_ID, "p", file_st("p", 0), true).unwrap();
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 2);
    }

    /// A `lookup` that fails must not materialize the child with a kernel lookup ref: READDIRPLUS
    /// batches lookups and bails out on the first error, and the kernel never sends a FORGET for
    /// dirents it did not receive, so such a ref would pin the inode forever. The parent directory
    /// is resolved before the child is created, so an unusable parent fails before the bump.
    #[test]
    fn failed_lookup_takes_no_kernel_lookup_ref() {
        let mut t = DirTree::default();
        let before = t.inode_lens();

        // Missing parent.
        assert!(t.lookup(4242, "x", file_st("x", 900), true).is_err());
        assert!(t.get_inode(900, None::<&str>).is_none());

        // Parent that is not a directory.
        let f = t
            .lookup(FUSE_ROOT_ID, "f", file_st("f", 0), true)
            .unwrap()
            .ino;
        assert!(t.lookup(f, "y", file_st("y", 901), true).is_err());
        assert!(t.get_inode(901, None::<&str>).is_none());

        assert_eq!(
            t.inode_lens(),
            before + 1,
            "only the explicit file lookup may create an inode"
        );
    }

    /// A file the kernel no longer references, seen only by
    /// a plain READDIR, must be reclaimed immediately on unlink — not deferred to
    /// the TTL cleaner. Pre-fix READDIR bumped n_lookup to 1, so should_unref()
    /// stayed false and the inode survived unlink (regressing to TTL fallback).
    #[test]
    fn unlink_reclaims_inode_seen_only_by_readdir() {
        let mut t = DirTree::default();
        let f = t
            .lookup(FUSE_ROOT_ID, "d", file_st("d", 0), false)
            .unwrap()
            .ino;
        // No kernel lookup ref, one local dcache dentry ref.
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), 0);
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, 1);

        t.unlink(FUSE_ROOT_ID, "d", false).unwrap();
        // ref_ctr→0 and n_lookup==0 → should_unref() true → immediate removal.
        assert!(t.get_inode(f, None).is_none());
    }

    /// Deferred delete (`mark_delete=true`) must keep the inode even when counters hit
    /// zero, so `clear_mark_delete` can clear parent `deleted_children`.
    #[test]
    fn unlink_mark_delete_keeps_inode_for_clear_mark_delete() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "d", file_st("d", 300), true)
            .unwrap();
        let n0 = t.get_inode_check(300, None).unwrap().n_lookup();
        t.forget(300, n0).unwrap();
        assert_eq!(t.get_inode_check(300, None).unwrap().n_lookup(), 0);

        t.unlink(FUSE_ROOT_ID, "d", true).unwrap();
        assert!(t.get_inode(300, None).is_some());
        assert!(t.get_dir_check(FUSE_ROOT_ID).unwrap().is_deleted_child("d"));

        t.clear_mark_delete(300).unwrap();
        assert!(!t.get_dir_check(FUSE_ROOT_ID).unwrap().is_deleted_child("d"));
        assert!(!t.get_inode_check(300, None).unwrap().mark_delete);
    }

    /// Repeated lookup on the same name: n_lookup increases each time; ref_ctr increments only on first dirent.
    #[test]
    fn repeated_lookup_accumulates_ref_and_nlookup() {
        let mut t = DirTree::default();
        let st = file_st("p", 0);
        let i = t.lookup(FUSE_ROOT_ID, "p", st.clone(), true).unwrap().ino;
        t.lookup(FUSE_ROOT_ID, "p", st, true).unwrap();
        assert_eq!(t.get_inode_check(i, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode_check(i, None).unwrap().n_lookup(), 2);
    }

    #[test]
    fn lookup_existing_server_id_updates_inode_path_without_reinsert() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "d", dir_st("d", 700), true).unwrap();
        let i = t
            .lookup(FUSE_ROOT_ID, "a", file_st("a", 701), true)
            .unwrap()
            .ino;

        t.lookup(700, "b", file_st("b", 701), true).unwrap();

        let inode = t.get_inode_check(i, None).unwrap();
        assert_eq!(inode.parent, 700);
        assert_eq!(inode.name, "b");
        assert_eq!(inode.ref_ctr, 2);
        assert_eq!(inode.n_lookup(), 2);
        assert_eq!(t.try_get_path(i, None).unwrap().full_path(), "/d/b");
    }

    /// Directory lookup records child names in the directory inode's `dir.children`; children resolve under parent.
    #[test]
    fn lookup_dir_inserts_dirs_map_and_child_visible() {
        let mut t = DirTree::default();
        let d_ino = t
            .lookup(FUSE_ROOT_ID, "sub", dir_st("sub", 0), true)
            .unwrap()
            .ino;
        assert!(t.get_inode_check(d_ino, None).unwrap().is_dir);
        let inner_ino = t
            .lookup(d_ino, "inner", file_st("inner", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode(d_ino, Some("inner")).unwrap().ino, inner_ino);
    }

    #[test]
    fn try_get_path_root_only() {
        let t = DirTree::default();
        let p = t.try_get_path(FUSE_ROOT_ID, None).unwrap();
        assert_eq!(p.full_path(), "/");
    }

    #[test]
    fn try_get_path_root_with_tail() {
        let t = DirTree::default();
        let p = t.try_get_path(FUSE_ROOT_ID, Some("a")).unwrap();
        assert_eq!(p.full_path(), "/a");
    }

    #[test]
    fn try_get_path_dir_without_tail() {
        let mut t = DirTree::default();
        let d_ino = t
            .lookup(FUSE_ROOT_ID, "sub", dir_st("sub", 0), true)
            .unwrap()
            .ino;
        let p = t.try_get_path(d_ino, None).unwrap();
        assert_eq!(p.full_path(), "/sub");
    }

    #[test]
    fn try_get_path_nested_dir_and_tail() {
        let mut t = DirTree::default();
        let d_ino = t
            .lookup(FUSE_ROOT_ID, "sub", dir_st("sub", 0), true)
            .unwrap()
            .ino;
        let p = t.try_get_path(d_ino, Some("file.txt")).unwrap();
        assert_eq!(p.full_path(), "/sub/file.txt");
    }

    #[test]
    fn try_get_path_three_levels() {
        let mut t = DirTree::default();
        let a_ino = t
            .lookup(FUSE_ROOT_ID, "a", dir_st("a", 0), true)
            .unwrap()
            .ino;
        let mut b = dir_st("b", 0);
        b.path = "/a/b".to_owned();
        let b_ino = t.lookup(a_ino, "b", b, true).unwrap().ino;
        let p = t.try_get_path(b_ino, Some("c")).unwrap();
        assert_eq!(p.full_path(), "/a/b/c");
    }

    /// Segments ending in a multi-byte UTF-8 character must not be sliced at a byte index.
    #[test]
    fn try_get_path_multibyte_intermediate_dir() {
        let mut t = DirTree::default();
        let a_ino = t
            .lookup(FUSE_ROOT_ID, "中文目录", dir_st("中文目录", 0), true)
            .unwrap()
            .ino;
        let mut b = dir_st("子目录", 0);
        b.path = "/中文目录/子目录".to_owned();
        let b_ino = t.lookup(a_ino, "子目录", b, true).unwrap().ino;

        let p = t.try_get_path(a_ino, Some("file.bin")).unwrap();
        assert_eq!(p.full_path(), "/中文目录/file.bin");
        let p = t.try_get_path(b_ino, Some("文件.bin")).unwrap();
        assert_eq!(p.full_path(), "/中文目录/子目录/文件.bin");
        let p = t.try_get_path(b_ino, None).unwrap();
        assert_eq!(p.full_path(), "/中文目录/子目录");
    }

    #[test]
    fn try_get_path_multibyte_fs_path_from_conf() {
        let conf = FuseConf {
            fs_path: "/数据".to_string(),
            ..Default::default()
        };
        let mut t = DirTree::new(conf);
        let d_ino = t
            .lookup(FUSE_ROOT_ID, "sub", dir_st("sub", 0), true)
            .unwrap()
            .ino;
        let p = t.try_get_path(d_ino, Some("x")).unwrap();
        assert_eq!(p.full_path(), "/数据/sub/x");
    }

    #[test]
    fn try_get_path_prefixes_fs_path_from_conf() {
        let conf = FuseConf {
            fs_path: "s3://bucket/prefix".to_string(),
            ..Default::default()
        };
        let mut t = DirTree::new(conf);
        let d_ino = t
            .lookup(FUSE_ROOT_ID, "sub", dir_st("sub", 0), true)
            .unwrap()
            .ino;
        let p = t.try_get_path(d_ino, Some("x")).unwrap();
        assert_eq!(p.full_path(), "s3://bucket/prefix/sub/x");
    }

    /// Rename within the same parent only changes the name; ino and ref count unchanged.
    #[test]
    fn rename_within_same_parent_keeps_ino_and_ref() {
        let mut t = DirTree::default();
        let i = t
            .lookup(FUSE_ROOT_ID, "a", file_st("a", 300), true)
            .unwrap()
            .ino;
        let r = t.get_inode_check(i, None).unwrap().ref_ctr;
        t.rename(FUSE_ROOT_ID, "a", FUSE_ROOT_ID, "b").unwrap();
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("b")).unwrap().ino, i);
        assert!(t.get_inode(FUSE_ROOT_ID, Some("a")).is_none());
        assert_eq!(t.get_inode_check(i, None).unwrap().ref_ctr, r);
    }

    /// Missing `(parent, name)`: `get_inode_mut_check(parent, Some(name))` fails.
    #[test]
    fn get_child_mut_check_missing_returns_err() {
        let mut t = DirTree::default();
        assert!(t
            .get_inode_mut_check(FUSE_ROOT_ID, Some("missing"))
            .is_err());
    }

    /// `forget` on a non-existent ino succeeds (idempotent).
    #[test]
    fn forget_absent_inode_ok() {
        let mut t = DirTree::default();
        t.forget(9_999_999, 1).unwrap();
    }

    /// Root inode is never removed by `forget` via `should_unref`.
    #[test]
    fn forget_root_keeps_root_inode() {
        let mut t = DirTree::default();
        t.forget(FUSE_ROOT_ID, 1).unwrap();
        assert!(t.get_inode(FUSE_ROOT_ID, None).is_some());
        assert!(t.get_inode_check(FUSE_ROOT_ID, None).unwrap().is_root());
    }

    /// `link` bumps both ref_ctr and n_lookup:
    /// fuse_entry_out gives the kernel a new lookup ref; one matching forget is required.
    #[test]
    fn link_bumps_both_ref_and_nlookup() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "d", dir_st("d", 400), true).unwrap();
        let f = t
            .lookup(FUSE_ROOT_ID, "f", file_st("f", 0), true)
            .unwrap()
            .ino;
        let n_ref = t.get_inode_check(f, None).unwrap().ref_ctr;
        let n_lookup = t.get_inode_check(f, None).unwrap().n_lookup();
        t.link(f, 400, "hard", file_st("hard", f as i64)).unwrap();
        assert_eq!(t.get_inode_check(f, None).unwrap().ref_ctr, n_ref + 1);
        assert_eq!(t.get_inode_check(f, None).unwrap().n_lookup(), n_lookup + 1);
        assert_eq!(t.get_inode(400, Some("hard")).unwrap().ino, f);
    }

    /// Renaming over one name of a multiply-linked inode removes that link. The
    /// surviving names must see nlink-1 and the master-bumped ctime.
    #[test]
    fn rename_over_surviving_link_bumps_ctime_and_nlink() {
        let mut t = DirTree::default();
        let dst = t
            .lookup(FUSE_ROOT_ID, "dst", file_st("dst", 0), true)
            .unwrap()
            .ino;
        let mut linked = file_st("lnk", dst as i64);
        linked.nlink = 2;
        t.link(dst, FUSE_ROOT_ID, "lnk", linked).unwrap();
        let src = t
            .lookup(FUSE_ROOT_ID, "src", file_st("src", 0), true)
            .unwrap()
            .ino;
        let before = t.get_inode_check(dst, None).unwrap().clone_status().ctime();

        t.rename(FUSE_ROOT_ID, "src", FUSE_ROOT_ID, "dst").unwrap();

        let inode = t.get_inode_check(dst, None).unwrap();
        assert_eq!(inode.nlink, 1);
        assert!(inode.clone_status().ctime() > before);
        assert_eq!(t.get_ino(FUSE_ROOT_ID, Some("dst")), Some(src));
        // The survivor must resolve through the remaining name, not through
        // the path now owned by the renamed source.
        let survivor_path = t.get_path(dst).unwrap().full_path().to_string();
        assert_eq!(survivor_path, "/lnk", "{survivor_path}");
    }

    /// Rename over one of three hard links, then unlink the one the survivor
    /// was repointed to: the canonical path must still name a real link.
    #[test]
    fn rename_over_then_unlink_keeps_survivor_path_real() {
        let mut t = DirTree::default();
        let a = t
            .lookup(FUSE_ROOT_ID, "a", file_st("a", 0), true)
            .unwrap()
            .ino;
        let mut st = file_st("b", a as i64);
        st.nlink = 2;
        t.link(a, FUSE_ROOT_ID, "b", st).unwrap();
        let mut st = file_st("c", a as i64);
        st.nlink = 3;
        t.link(a, FUSE_ROOT_ID, "c", st).unwrap();
        let src = t
            .lookup(FUSE_ROOT_ID, "x", file_st("x", 0), true)
            .unwrap()
            .ino;

        t.rename(FUSE_ROOT_ID, "x", FUSE_ROOT_ID, "a").unwrap();
        assert_eq!(t.get_ino(FUSE_ROOT_ID, Some("a")), Some(src));
        let after_rename = t.get_path(a).unwrap().full_path().to_string();
        assert_ne!(after_rename, "/a", "survivor must leave the replaced name");

        let repointed_name = after_rename.trim_start_matches('/').to_string();
        t.unlink(FUSE_ROOT_ID, &repointed_name, true).unwrap();

        let survivor_path = t.get_path(a).unwrap().full_path().to_string();
        assert_ne!(survivor_path, "/a", "{survivor_path}");
        let name = survivor_path.trim_start_matches('/');
        assert_eq!(
            t.get_ino(FUSE_ROOT_ID, Some(name)),
            Some(a),
            "canonical {survivor_path} must resolve to the survivor"
        );
    }

    /// Hard links must not rewrite the inode's canonical parent/name; get_path
    /// needs a stable source path for subsequent linkat calls.
    #[test]
    fn hard_link_preserves_source_path() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "olddir", dir_st("olddir", 500), true)
            .unwrap();
        t.lookup(FUSE_ROOT_ID, "newdir", dir_st("newdir", 501), true)
            .unwrap();
        let f = t
            .lookup(500, "oldfile", file_st("oldfile", 0), true)
            .unwrap()
            .ino;
        let before = t.get_path(f).unwrap().full_path().to_string();
        let mut link_status = file_st("newfile", f as i64);
        link_status.nlink = 2;
        t.link(f, 501, "newfile", link_status).unwrap();
        let after = t.get_path(f).unwrap().full_path().to_string();
        assert_eq!(after, before);
        assert!(after.contains("olddir"));
        assert!(after.contains("oldfile"));

        t.unlink(500, "oldfile", true).unwrap();
        let surviving_path = t.get_path(f).unwrap().full_path().to_string();
        assert!(surviving_path.contains("newdir"), "{surviving_path}");
        assert!(surviving_path.contains("newfile"));
        assert!(!surviving_path.contains("oldfile"));
    }

    #[test]
    fn unlink_rollback_restores_dentry_and_link_count() {
        let mut t = DirTree::default();
        let mut st = file_st("f", 0);
        st.nlink = 1;
        let f = t.lookup(FUSE_ROOT_ID, "f", st, true).unwrap().ino;
        let nlink_before = t.get_inode_check(f, None).unwrap().nlink;
        let (_, rollback) = t.unlink(FUSE_ROOT_ID, "f", true).unwrap();
        assert!(t.get_inode(FUSE_ROOT_ID, Some("f")).is_none());
        assert_eq!(
            t.get_inode_check(f, None).unwrap().nlink,
            nlink_before.saturating_sub(1)
        );

        t.restore_unlink(rollback).unwrap();
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("f")).unwrap().ino, f);
        assert_eq!(t.get_inode_check(f, None).unwrap().nlink, nlink_before);
        assert!(!t.get_inode_check(f, None).unwrap().mark_delete);
    }

    /// Hard link: `link` adds ref_ctr; each `unlink` of a dirent subtracts ref_ctr; inode removed when zero (after forget if n_lookup).
    #[test]
    fn hard_link_ref_count_and_unlink_removes_inode_when_zero() {
        let mut t = DirTree::default();
        t.lookup(FUSE_ROOT_ID, "d", dir_st("d", 600), true).unwrap();

        let f_ino = t
            .lookup(FUSE_ROOT_ID, "f", file_st("f", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(f_ino, None).unwrap().ref_ctr, 1);

        t.link(f_ino, 600, "hard", file_st("hard", f_ino as i64))
            .unwrap();
        assert_eq!(t.get_inode_check(f_ino, None).unwrap().ref_ctr, 2);
        assert_eq!(t.get_inode(600, Some("hard")).unwrap().ino, f_ino);

        t.unlink(FUSE_ROOT_ID, "f", false).unwrap();
        assert_eq!(t.get_inode_check(f_ino, None).unwrap().ref_ctr, 1);
        assert!(t.get_inode(f_ino, None).is_some());
        assert!(t.get_inode(FUSE_ROOT_ID, Some("f")).is_none());
        assert_eq!(t.get_inode(600, Some("hard")).unwrap().ino, f_ino);

        t.unlink(600, "hard", false).unwrap();
        // ref_ctr=0 but n_lookup=2 (lookup + link), inode stays until forget
        assert!(t.get_inode(f_ino, None).is_some());
        assert_eq!(t.get_inode_check(f_ino, None).unwrap().ref_ctr, 0);
        assert_eq!(t.get_inode_check(f_ino, None).unwrap().n_lookup(), 2);

        // forget clears n_lookup; inode is removed
        t.forget(f_ino, 2).unwrap();
        assert!(t.get_inode(f_ino, None).is_none());
        assert!(t.get_inode_check(f_ino, None).is_err());
    }

    /// Renaming onto an existing target decrements the old target's ref_ctr by 1;
    /// kernel may still hold n_lookup, so inode stays until forget.
    #[test]
    fn rename_overwrites_existing_target_frees_inode() {
        let mut t = DirTree::default();

        // Create source "src" and target "dst"
        let src = t
            .lookup(FUSE_ROOT_ID, "src", file_st("src", 0), true)
            .unwrap()
            .ino;
        let dst = t
            .lookup(FUSE_ROOT_ID, "dst", file_st("dst", 0), true)
            .unwrap()
            .ino;

        assert!(t.get_inode(dst, None).is_some());

        // rename src → dst overwrites dst: ref_ctr=0, n_lookup=1, inode kept
        t.rename(FUSE_ROOT_ID, "src", FUSE_ROOT_ID, "dst").unwrap();

        // "src" dirent gone; "dst" dirent points at src's ino
        assert!(t.get_inode(FUSE_ROOT_ID, Some("src")).is_none());
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("dst")).unwrap().ino, src);

        // old dst inode kept (n_lookup=1), ref_ctr zero
        assert!(t.get_inode(dst, None).is_some());
        assert_eq!(t.get_inode_check(dst, None).unwrap().ref_ctr, 0);
        assert_eq!(t.get_inode_check(dst, None).unwrap().n_lookup(), 1);

        // forget removes inode from dcache
        t.forget(dst, 1).unwrap();
        assert!(t.get_inode(dst, None).is_none());
    }

    /// Rename-over-target: target ref_ctr hits zero but n_lookup > 0 → inode kept until forget;
    /// matches deferred delete and kernel dentry lifetime.
    #[test]
    fn rename_overwrites_target_with_active_lookup_keeps_inode() {
        let mut t = DirTree::default();

        let src = t
            .lookup(FUSE_ROOT_ID, "src", file_st("src", 0), true)
            .unwrap()
            .ino;
        // Two lookups on "dst": ref_ctr=1 (single dirent), n_lookup=2
        t.lookup(FUSE_ROOT_ID, "dst", file_st("dst", 0), true)
            .unwrap();
        let dst = t
            .lookup(FUSE_ROOT_ID, "dst", file_st("dst", 0), true)
            .unwrap()
            .ino;
        assert_eq!(t.get_inode_check(dst, None).unwrap().ref_ctr, 1);
        assert_eq!(t.get_inode_check(dst, None).unwrap().n_lookup(), 2);

        t.rename(FUSE_ROOT_ID, "src", FUSE_ROOT_ID, "dst").unwrap();

        // "dst" dirent now points at src's ino
        assert_eq!(t.get_inode(FUSE_ROOT_ID, Some("dst")).unwrap().ino, src);

        // old dst: ref_ctr=0, n_lookup=2 → should_unref() false → inode kept
        assert!(t.get_inode(dst, None).is_some());
        assert_eq!(t.get_inode_check(dst, None).unwrap().ref_ctr, 0);
        assert_eq!(t.get_inode_check(dst, None).unwrap().n_lookup(), 2);

        // forget clears n_lookup; inode removed
        t.forget(dst, 2).unwrap();
        assert!(t.get_inode(dst, None).is_none());
    }

    /// `clear` evicts expired inodes only after the kernel lookup reference is released,
    /// while still skipping open handles, fresh entries, directories with cached children, and root.
    #[test]
    fn clear_evicts_expired_inodes_and_respects_all_constraints() {
        use std::time::Duration;

        let conf = FuseConf {
            node_cache_ttl: Duration::from_secs(60),
            ..Default::default()
        };
        let mut t = DirTree::new(conf);

        // Case 1: expired, ref_ctr=0, but n_lookup=1 → kept until FORGET
        // Simulates unlinked file (ref_ctr=0) while kernel still holds dentry (n_lookup=1):
        // should_unref() false, no FORGET yet, inode still in dcache.
        let f1 = t
            .lookup(FUSE_ROOT_ID, "f1", file_st("f1", 0), true)
            .unwrap()
            .ino;
        t.unlink(FUSE_ROOT_ID, "f1", false).unwrap();
        assert_eq!(t.get_inode_check(f1, None).unwrap().ref_ctr, 0);
        assert_eq!(t.get_inode_check(f1, None).unwrap().n_lookup(), 1);
        t.get_inode_mut(f1, None).unwrap().last_access = 0; // force past TTL

        // Case 2: still linked, fresh last_access → not evicted (per-inode TTL not expired)
        let f2 = t
            .lookup(FUSE_ROOT_ID, "f2", file_st("f2", 0), true)
            .unwrap()
            .ino;
        // Do not zero last_access: clear() does not consult ref_ctr; expiry is last_access-based.

        // Case 3: expired with n_lookup=0, but open handle → not evicted
        let f3 = t
            .lookup(FUSE_ROOT_ID, "f3", file_st("f3", 0), true)
            .unwrap()
            .ino;
        t.forget(f3, 1).unwrap();
        t.get_inode_mut(f3, None).unwrap().last_access = 0;

        // Case 4: ref_ctr=0 but not expired → not evicted
        let f4 = t
            .lookup(FUSE_ROOT_ID, "f4", file_st("f4", 0), true)
            .unwrap()
            .ino;
        t.unlink(FUSE_ROOT_ID, "f4", false).unwrap();
        // last_access is fresh; within 60s TTL

        // Case 5: expired empty dir with n_lookup=1 → kept until FORGET
        let d1 = t
            .lookup(FUSE_ROOT_ID, "d1", dir_st("d1", 500), true)
            .unwrap()
            .ino;
        t.unlink(FUSE_ROOT_ID, "d1", false).unwrap(); // like rmdir; DirEntry.children empty
        t.get_inode_mut(d1, None).unwrap().last_access = 0;

        // Case 6: expired dir with n_lookup=0 but cached children → not evicted
        // Evicting would orphan cached children and break path reconstruction.
        let d2 = t
            .lookup(FUSE_ROOT_ID, "d2", dir_st("d2", 600), true)
            .unwrap()
            .ino;
        t.lookup(d2, "child", file_st("child", 0), true).unwrap(); // d2.children has "child"
        t.forget(d2, 1).unwrap();
        t.get_inode_mut(d2, None).unwrap().last_access = 0;

        // Case 7: expired file after FORGET → evicted
        let f5 = t
            .lookup(FUSE_ROOT_ID, "f5", file_st("f5", 0), true)
            .unwrap()
            .ino;
        t.forget(f5, 1).unwrap();
        t.get_inode_mut(f5, None).unwrap().last_access = 0;

        // Case 8: expired empty directory after FORGET → evicted
        let d3 = t
            .lookup(FUSE_ROOT_ID, "d3", dir_st("d3", 800), true)
            .unwrap()
            .ino;
        t.forget(d3, 1).unwrap();
        t.get_inode_mut(d3, None).unwrap().last_access = 0;

        // Run clear; treat f3 as having an open handle
        evict_all(&mut t, |ino| ino == f3);

        assert!(
            t.get_inode(f1, None::<&str>).is_some(),
            "f1 should stay until the kernel sends FORGET"
        );
        assert!(
            t.get_inode(f2, None::<&str>).is_some(),
            "f2 should stay (last_access still within TTL)"
        );
        assert!(
            t.get_inode(f3, None::<&str>).is_some(),
            "f3 should stay (open handle)"
        );
        assert!(
            t.get_inode(f4, None::<&str>).is_some(),
            "f4 should stay (not expired)"
        );
        assert!(
            t.get_inode(d1, None::<&str>).is_some(),
            "d1 should stay until the kernel sends FORGET"
        );
        assert!(
            t.get_inode(d2, None::<&str>).is_some(),
            "d2 should stay (has cached children)"
        );
        assert!(
            t.get_inode(f5, None::<&str>).is_none(),
            "f5 should be evicted after FORGET"
        );
        assert!(
            t.get_inode(d3, None::<&str>).is_none(),
            "d3 should be evicted after FORGET"
        );
        assert!(
            t.get_inode(FUSE_ROOT_ID, None::<&str>).is_some(),
            "root must never be evicted"
        );

        // cache_ttl==0: per-inode check is `last_access + 0 <= now`; stale last_access still evicts.
        let mut t0 = DirTree::default();
        let fx = t0
            .lookup(FUSE_ROOT_ID, "fx", file_st("fx", 0), true)
            .unwrap()
            .ino;
        t0.forget(fx, 1).unwrap();
        t0.get_inode_mut(fx, None).unwrap().last_access = 0;
        evict_all(&mut t0, |_| false);
        assert!(
            t0.get_inode(fx, None::<&str>).is_none(),
            "cache_ttl=0 still evicts when last_access + ttl <= now"
        );
    }

    /// `evict` runs under a different lock hold than `evict_candidates`, so it
    /// must re-validate every candidate instead of trusting the earlier scan.
    #[test]
    fn evict_rechecks_candidates_changed_after_scan() {
        let mut tree = DirTree::default();
        let expired = |tree: &mut DirTree, name: &str| {
            let ino = tree
                .lookup(FUSE_ROOT_ID, name, file_st(name, 0), true)
                .unwrap()
                .ino;
            tree.forget(ino, 1).unwrap();
            tree.get_inode_mut(ino, None).unwrap().last_access = 0;
            ino
        };
        let relooked = expired(&mut tree, "relooked");
        let opened = expired(&mut tree, "opened");
        let gone = expired(&mut tree, "gone");

        let mut candidates = tree.evict_candidates(|_| false);
        candidates.sort_unstable();
        let mut want = vec![relooked, opened, gone];
        want.sort_unstable();
        assert_eq!(candidates, want);

        tree.lookup(FUSE_ROOT_ID, "relooked", file_st("relooked", 0), true)
            .unwrap();
        assert_eq!(tree.evict(&[gone], |_| false), 1);

        assert_eq!(tree.evict(&candidates, |ino| ino == opened), 0);
        assert!(tree.get_inode(FUSE_ROOT_ID, Some("relooked")).is_some());
        assert!(tree.get_inode(FUSE_ROOT_ID, Some("opened")).is_some());
        assert!(tree.get_inode(gone, None::<&str>).is_none());
    }

    /// The kernel may continue addressing an inode by nodeid until it sends FORGET.
    /// TTL expiry alone must not discard that mapping.
    #[test]
    fn clear_keeps_expired_inode_with_kernel_lookup_reference() {
        let mut tree = DirTree::default();
        let ino = tree
            .lookup(FUSE_ROOT_ID, "held", dir_st("held", 700), true)
            .unwrap()
            .ino;
        tree.get_inode_mut(ino, None).unwrap().last_access = 0;

        evict_all(&mut tree, |_| false);

        assert!(
            tree.get_inode(ino, None::<&str>).is_some(),
            "an inode with an outstanding kernel lookup reference must stay addressable"
        );
    }

    /// A failed deferred delete keeps `mark_delete` set for later retry or
    /// persisted-state recovery. TTL cleanup must not silently discard it.
    #[test]
    fn clear_keeps_expired_pending_delete_until_completion() {
        let mut tree = DirTree::default();
        let ino = tree
            .lookup(FUSE_ROOT_ID, "pending", file_st("pending", 900), true)
            .unwrap()
            .ino;
        tree.forget(ino, 1).unwrap();
        tree.unlink(FUSE_ROOT_ID, "pending", true).unwrap();
        tree.get_inode_mut(ino, None).unwrap().last_access = 0;

        evict_all(&mut tree, |_| false);

        assert!(
            tree.pending_delete(ino),
            "TTL cleanup must preserve pending deferred-delete state"
        );
        assert!(
            tree.get_dir_check(FUSE_ROOT_ID)
                .unwrap()
                .is_deleted_child("pending"),
            "the deleted-child marker must remain available for completion"
        );

        tree.clear_mark_delete(ino).unwrap();
        evict_all(&mut tree, |_| false);
        assert!(
            tree.get_inode(ino, None::<&str>).is_none(),
            "completed deferred-delete state may be evicted after TTL expiry"
        );
    }

    /// Regression: unstable backend ids must not allocate fresh ids repeatedly.
    #[test]
    fn next_id_diverges_when_backend_id_unassigned() {
        use crate::FUSE_UNKNOWN_INO;
        let t = DirTree::default();

        // id == 0 (<= FUSE_ROOT_ID): both calls allocate, and must differ.
        let a = t.next_id(0).unwrap();
        let b = t.next_id(0).unwrap();
        assert_ne!(
            a, b,
            "two next_id(0) calls must return distinct inos (this is why create must not call next_ino twice)"
        );

        // id == FUSE_UNKNOWN_INO: same divergence.
        let c = t.next_id(FUSE_UNKNOWN_INO as i64).unwrap();
        let d = t.next_id(FUSE_UNKNOWN_INO as i64).unwrap();
        assert_ne!(
            c, d,
            "two next_id(FUSE_UNKNOWN_INO) calls must return distinct inos"
        );

        // Allocated inos never collide with reserved sentinels.
        for id in [a, b, c, d] {
            assert_ne!(id, FUSE_ROOT_ID);
            assert_ne!(id, FUSE_UNKNOWN_INO);
        }

        // Negative values are invalid backend metadata, not unassigned ids.
        for id in [-1, i64::MIN] {
            assert_eq!(t.next_id(id).unwrap_err().errno, libc::EIO);
        }

        // Stable backend ids are returned verbatim and stable across calls.
        let stable = 12_345_u64;
        assert_eq!(t.next_id(stable as i64).unwrap(), stable);
        assert_eq!(t.next_id(stable as i64).unwrap(), stable);
    }

    #[test]
    fn lookup_rejects_negative_backend_inode_ids() {
        let mut t = DirTree::default();

        for (name, id) in [("minus-one", -1), ("min", i64::MIN)] {
            let result = t.lookup(FUSE_ROOT_ID, name, file_st(name, id), true);
            match result {
                Ok(_) => panic!("negative backend inode id {id} must be rejected"),
                Err(error) => assert_eq!(error.errno, libc::EIO),
            }
            assert!(t.get_inode(FUSE_ROOT_ID, Some(name)).is_none());
        }

        t.lookup(FUSE_ROOT_ID, "cached", file_st("cached", 12_345), true)
            .unwrap();
        let result = t.lookup(FUSE_ROOT_ID, "cached", file_st("cached", -1), true);
        match result {
            Ok(_) => panic!("a negative refresh id must not update a cached dentry"),
            Err(error) => assert_eq!(error.errno, libc::EIO),
        }
        assert_eq!(
            t.get_inode(FUSE_ROOT_ID, Some("cached"))
                .unwrap()
                .clone_status()
                .id,
            12_345
        );
    }
}

#[cfg(test)]
mod preview_tests {
    use super::DirTree;
    use crate::{FuseResult, FUSE_ROOT_ID};
    use curvine_config::FuseConf;
    use curvine_model::FileStatus;

    #[test]
    fn export_preflight_rejects_reserved_id_and_replaced_inode() {
        let conf = FuseConf {
            export_mode: true,
            ..Default::default()
        };
        let mut tree = DirTree::new(conf);
        let first = FileStatus::with_name(100, "first".to_string(), false);
        let reserved = FileStatus::with_name(0, "reserved".to_string(), false);
        assert!(tree
            .preview_lookup_status(FUSE_ROOT_ID, "first", &first)
            .is_ok());
        assert!(tree
            .preview_lookup_status(FUSE_ROOT_ID, "reserved", &reserved)
            .is_err());
        assert!(tree.get_inode(100, None).is_none());

        tree.lookup(FUSE_ROOT_ID, "first", first, true).unwrap();
        let replacement = FileStatus::with_name(101, "first".to_string(), false);
        // A replacement at the same name is not a reuse of the cached node: the
        // preflight passes because the lookup will install the new inode under
        // its own id.
        assert!(tree
            .preview_lookup_status(FUSE_ROOT_ID, "first", &replacement)
            .is_ok());
        assert_eq!(tree.get_inode(100, None).unwrap().n_lookup(), 1);
    }

    /// Another client replaced the file at a cached name. The daemon must not
    /// keep the old node for it — that would serve one file under another file's
    /// node id — and must not fail the lookup either: the name belongs to the new
    /// inode now, so it is installed under its own backend id.
    #[test]
    fn export_lookup_adopts_a_replacement_at_the_same_name() {
        let conf = FuseConf {
            export_mode: true,
            ..Default::default()
        };
        let mut tree = DirTree::new(conf);
        let first = FileStatus::with_name(100, "f".to_string(), false);
        tree.lookup(FUSE_ROOT_ID, "f", first, true).unwrap();

        let replacement = FileStatus::with_name(101, "f".to_string(), false);
        let adopted = tree
            .lookup(FUSE_ROOT_ID, "f", replacement, true)
            .map(|inode| inode.ino)
            .unwrap();
        assert_eq!(adopted, 101);
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("f")), Some(101));

        // The old node keeps its own id for whatever still holds it, but no name
        // reaches it any more, so a handle for it can only resolve through the
        // master's stale verdict.
        let old = tree.get_inode(100, None).unwrap();
        assert!(old.is_unlinked());
        assert_eq!(old.n_lookup(), 1, "the kernel ref is untouched");
    }

    /// A rename-over whose incoming inode is already cached is the normal case
    /// after any `ls`: the preflight must accept a node id the tree already
    /// holds instead of refusing it as "invented".
    #[test]
    fn export_lookup_adopts_a_replacement_whose_inode_is_already_cached() {
        let mut tree = warm_dst_and_src();

        // Another client renames src over dst; the master answers dst -> 101.
        let moved = FileStatus::with_name(101, "dst".to_string(), false);
        tree.preview_lookup_status(FUSE_ROOT_ID, "dst", &moved)
            .expect("a cached backend id is a usable node id");

        let adopted = tree
            .lookup(FUSE_ROOT_ID, "dst", moved, true)
            .map(|inode| inode.ino)
            .unwrap();
        assert_eq!(adopted, 101);
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("dst")), Some(101));
        assert_eq!(tree.get_inode(101, None).unwrap().name, "dst");
        assert_replaced_occupant_released(&tree);
        assert_moved_file_named_once(&tree);
    }

    /// The moved file has one link, so `src` no longer names it: its dentry
    /// goes with the move, and `dst` is the only one left. Each kernel LOOKUP
    /// is still a ref the kernel repays with FORGET.
    fn assert_moved_file_named_once(tree: &DirTree) {
        let b = tree.get_inode(101, None).unwrap();
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("src")), None);
        assert_eq!(b.ref_ctr, 1, "one cached dentry: dst");
        assert_eq!(b.n_lookup(), 2, "the kernel looked it up as src and as dst");
    }

    /// A file with several links may still be live under its other name, so
    /// that dentry stays.
    #[test]
    fn export_lookup_keeps_the_other_names_of_a_hard_linked_replacement() {
        let mut tree = warm_dst_and_src();
        let mut moved = FileStatus::with_name(101, "dst".to_string(), false);
        moved.nlink = 2;
        tree.lookup(FUSE_ROOT_ID, "dst", moved, true).unwrap();
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("src")), Some(101));
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("dst")), Some(101));
        assert_eq!(tree.get_inode(101, None).unwrap().ref_ctr, 2);
    }

    /// The moved-from dentry used to outlive the node: once 101 was evicted,
    /// `src` named an inode the tree no longer held, and every later lookup or
    /// listing of a new `src` failed with ENOENT.
    #[test]
    fn export_rename_over_leaves_no_dentry_behind_after_eviction() {
        let mut tree = warm_dst_and_src();
        let moved = FileStatus::with_name(101, "dst".to_string(), false);
        tree.lookup(FUSE_ROOT_ID, "dst", moved, true).unwrap();
        tree.forget(101, 2).unwrap();
        tree.forget(100, 1).unwrap();
        tree.get_inode_mut(101, None).unwrap().last_access = 0;
        assert_eq!(tree.evict(&[101], |_| false), 1);

        let fresh = FileStatus::with_name(102, "src".to_string(), false);
        tree.preview_lookup_status(FUSE_ROOT_ID, "src", &fresh)
            .expect("a new src previews");
        let ino = tree
            .lookup(FUSE_ROOT_ID, "src", fresh, true)
            .map(|inode| inode.ino)
            .expect("a new src looks up");
        assert_eq!(ino, 102);
    }

    /// The same rename-over seen first by a READDIRPLUS of the directory, which
    /// is where the old preflight failed the whole `ls` with `EIO`: both phases
    /// of `read_dir_common_inner` run over the master's post-rename listing.
    #[test]
    fn export_readdirplus_adopts_a_replacement_whose_inode_is_already_cached() {
        let mut tree = warm_dst_and_src();

        // After src -> dst on the master, the listing holds dst -> 101 only.
        let listing = [FileStatus::with_name(101, "dst".to_string(), false)];
        let inos = readdirplus_pass(&mut tree, FUSE_ROOT_ID, &listing)
            .expect("a READDIRPLUS over the replaced name succeeds");
        assert_eq!(inos, vec![101]);
        assert_eq!(tree.get_ino(FUSE_ROOT_ID, Some("dst")), Some(101));
        assert_replaced_occupant_released(&tree);
        assert_moved_file_named_once(&tree);
    }

    /// Both names warmed, as one `ls` leaves them: `dst` -> 100, `src` -> 101.
    fn warm_dst_and_src() -> DirTree {
        let conf = FuseConf {
            export_mode: true,
            ..Default::default()
        };
        let mut tree = DirTree::new(conf);
        tree.lookup(
            FUSE_ROOT_ID,
            "dst",
            FileStatus::with_name(100, "dst".to_string(), false),
            true,
        )
        .unwrap();
        tree.lookup(
            FUSE_ROOT_ID,
            "src",
            FileStatus::with_name(101, "src".to_string(), false),
            true,
        )
        .unwrap();
        tree
    }

    /// The replaced occupant loses its dentry but keeps the kernel's ref: the
    /// kernel may still address 100 by nodeid until it sends FORGET.
    fn assert_replaced_occupant_released(tree: &DirTree) {
        let a = tree.get_inode(100, None).expect("kept until FORGET");
        assert_eq!(a.ref_ctr, 0, "the dst dentry no longer names 100");
        assert!(a.is_unlinked());
        assert_eq!(a.n_lookup(), 1, "the kernel ref is untouched");
    }

    /// The two dcache phases of `read_dir_common_inner` with `plus = true`:
    /// preflight every child without mutating, then look each one up.
    fn readdirplus_pass(
        tree: &mut DirTree,
        parent: u64,
        listing: &[FileStatus],
    ) -> FuseResult<Vec<u64>> {
        for status in listing {
            tree.preview_lookup_status(parent, &status.name, status)?;
        }
        listing
            .iter()
            .map(|status| {
                tree.lookup(parent, &status.name, status.clone(), true)
                    .map(|inode| inode.ino)
            })
            .collect()
    }

    #[test]
    fn export_lookup_reuses_cached_inode_for_hard_link() {
        let conf = FuseConf {
            export_mode: true,
            ..Default::default()
        };
        let mut tree = DirTree::new(conf);
        let first = FileStatus::with_name(100, "first".to_string(), false);
        let second = FileStatus::with_name(100, "second".to_string(), false);
        assert_eq!(
            tree.lookup(FUSE_ROOT_ID, "first", first, true).unwrap().ino,
            100
        );
        assert_eq!(
            tree.lookup(FUSE_ROOT_ID, "second", second, true)
                .unwrap()
                .ino,
            100
        );
    }

    /// Mirrors the READDIRPLUS flow: entry 1 previews fine, entry 2 is stale.
    /// The failure must happen before entry 1 commits anything to the dcache.
    #[test]
    fn batch_preflight_rejects_later_stale_entry_before_any_commit() {
        let mut tree = DirTree::new(FuseConf::default());

        let first = FileStatus::with_name(100, "first".to_string(), false);
        let stale = FileStatus::with_name(200, "stale".to_string(), false);
        let stale_ino = tree
            .lookup(FUSE_ROOT_ID, "stale", stale.clone(), true)
            .unwrap()
            .ino;
        tree.unlink(FUSE_ROOT_ID, "stale", true).unwrap();
        let stale_refs = tree.get_inode(stale_ino, None).unwrap().n_lookup();

        // Entry 1 passes preflight but must not be committed yet.
        assert!(tree
            .preview_lookup_status(FUSE_ROOT_ID, "first", &first)
            .is_ok());

        // Entry 2 fails preflight and aborts the whole batch.
        let err = tree
            .preview_lookup_status(FUSE_ROOT_ID, "stale", &stale)
            .unwrap_err();
        assert!(err.to_string().contains("marked for deletion"));

        // Entry 1 left no dentry, no inode and no lookup reference behind.
        assert!(tree.get_inode(FUSE_ROOT_ID, Some("first")).is_none());
        assert!(tree.get_inode(100, None).is_none());
        assert_eq!(
            tree.get_inode(stale_ino, None).unwrap().n_lookup(),
            stale_refs,
            "preflight must not change lookup refcounts"
        );
    }

    #[test]
    fn preview_of_valid_entry_does_not_take_a_lookup_ref() {
        let tree = DirTree::new(FuseConf::default());
        let entry = FileStatus::with_name(300, "entry".to_string(), false);

        assert!(tree
            .preview_lookup_status(FUSE_ROOT_ID, "entry", &entry)
            .is_ok());

        assert!(tree.get_inode(FUSE_ROOT_ID, Some("entry")).is_none());
        assert!(tree.get_inode(300, None).is_none());
    }
}
