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

use crate::master::SyncFsDir;
use arc_swap::ArcSwap;
use curvine_config::{UfsConf, UfsConfBuilder};
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_model::{cv_sub_path, join_mount_sub_path, MountInfo, MountOptions};
use log::{info, warn};
use rand::Rng;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::convert::Into;
use std::ops::{Bound, Deref, DerefMut};
use std::sync::{Arc, RwLock, RwLockWriteGuard};

#[derive(Clone)]
pub struct MountTableInner {
    ufs2mountid: HashMap<String, u32>,
    mountid2entry: HashMap<u32, MountInfo>,
    mountpath2id: HashMap<String, u32>,
    bind_view_paths: HashSet<String>,
    bind_view_source_roots: BTreeSet<String>,
    bind_view_missing_source: Option<(String, u32)>,
    mount_child_parents: HashSet<String>,
    fs_mode_count: usize,
}

impl MountTableInner {
    fn is_plain_cv_path(path: &str) -> bool {
        path.starts_with('/')
            && !path.contains("//")
            && (path == Path::SEPARATOR || !path.ends_with(Path::SEPARATOR))
    }

    /// True when `path` or one of its CV ancestors is in `roots`.
    /// `path` must be a plain CV path.
    fn has_ancestor_in(path: &str, roots: &HashSet<String>) -> bool {
        let mut current = path;
        loop {
            if roots.contains(current) {
                return true;
            }
            if current == Path::SEPARATOR {
                return false;
            }
            current = match current.rfind(Path::SEPARATOR) {
                Some(0) => Path::SEPARATOR,
                Some(idx) => &current[..idx],
                None => return false,
            };
        }
    }

    /// True when `path` is a CV path under (or equal to) a bind view root.
    /// Non-plain paths are treated conservatively; callers that parsed the path
    /// already can rely on the component-aware logic below.
    fn path_hits_bind_view(&self, path: &str) -> bool {
        if !Self::is_plain_cv_path(path) {
            return true;
        }
        if self.bind_view_paths.is_empty() {
            return false;
        }
        Self::has_ancestor_in(path, &self.bind_view_paths)
    }

    /// True when `path` is an ancestor of (or equal to) a bind view source
    /// root. An exact hit covers the source root itself; `/` is an ancestor of
    /// every absolute root. Otherwise every root below `path` starts with
    /// `path` plus a separator, and those roots form one contiguous range, so
    /// seeking from that prefix and checking the first candidate ignores
    /// siblings such as `/data/ds-old` or `/data/ds-00000` in O(log views).
    fn path_may_touch_bind_source(&self, path: &str) -> bool {
        if !Self::is_plain_cv_path(path) {
            return true;
        }
        if self.bind_view_source_roots.is_empty() {
            return false;
        }
        if self.bind_view_source_roots.contains(path) {
            return true;
        }
        if path == Path::SEPARATOR {
            return true;
        }
        let descendant_prefix = format!("{path}{}", Path::SEPARATOR);
        self.bind_view_source_roots
            .range::<str, _>((
                Bound::Included(descendant_prefix.as_str()),
                Bound::Unbounded,
            ))
            .next()
            .is_some_and(|root| root.starts_with(&descendant_prefix))
    }

    fn refresh_path_indexes(&mut self) {
        self.bind_view_paths.clear();
        self.bind_view_source_roots.clear();
        self.bind_view_missing_source = None;
        self.mount_child_parents.clear();
        self.fs_mode_count = 0;
        for entry in self.mountid2entry.values() {
            if entry.is_fs_mode() {
                self.fs_mode_count += 1;
            }
            if let Some((parent, name)) = entry.cv_path.rsplit_once(Path::SEPARATOR) {
                if !name.is_empty() {
                    self.mount_child_parents.insert(parent.to_string());
                }
            }
            let Some(source_id) = entry.bind_of else {
                continue;
            };
            self.bind_view_paths.insert(entry.cv_path.clone());
            let Some(sub_path) = entry
                .bind_sub_path
                .as_deref()
                .filter(|sub_path| !sub_path.is_empty())
            else {
                continue;
            };
            match self.mountid2entry.get(&source_id) {
                Some(source) => {
                    self.bind_view_source_roots
                        .insert(join_mount_sub_path(&source.cv_path, sub_path));
                }
                None => {
                    if self.bind_view_missing_source.is_none() {
                        self.bind_view_missing_source = Some((entry.cv_path.clone(), source_id));
                    }
                }
            }
        }
    }
}

/// A CV path that resolves through a bind view.
#[derive(Debug, Clone)]
pub struct ResolvedView {
    pub view_mount_id: u32,
    /// View prefix, e.g. `/view`.
    pub view_path: String,
    pub source_mount_id: u32,
    /// Source prefix, e.g. `/data` or `/data/dsx` for a subdirectory view.
    pub source_path: String,
}

/// Strip a component-safe CV prefix. Shared with the client so master and
/// client canonicalization cannot disagree.
pub(crate) fn strip_cv_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    cv_sub_path(prefix, path)
}

pub struct MountTable {
    inner: RwLock<MountTableInner>,
    /// Lock-free snapshot for path canonicalization. Canonicalization runs
    /// while `fs_dir` is already held, so it must never wait on the table
    /// write lock (the writer waits on `fs_dir`).
    snapshot: ArcSwap<MountTableInner>,
    fs_dir: SyncFsDir,
}

struct MountTableWriteGuard<'a> {
    inner: RwLockWriteGuard<'a, MountTableInner>,
    snapshot: &'a ArcSwap<MountTableInner>,
    refresh_indexes: bool,
}

impl MountTableWriteGuard<'_> {
    /// Keep the derived indexes: the write does not change any mount path,
    /// binding, or write type (the last is rejected by `MountManager::update_mount`).
    fn keep_path_indexes(&mut self) {
        self.refresh_indexes = false;
    }
}

impl Deref for MountTableWriteGuard<'_> {
    type Target = MountTableInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for MountTableWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Drop for MountTableWriteGuard<'_> {
    fn drop(&mut self) {
        // Publish only after the write guard is released logically: the guard
        // is still held here, so no writer can interleave before the store.
        if self.refresh_indexes {
            self.inner.refresh_path_indexes();
        }
        self.snapshot.store(Arc::new(self.inner.clone()));
    }
}

impl MountTable {
    pub fn new(fs_dir: SyncFsDir) -> Self {
        let initial = MountTableInner {
            ufs2mountid: HashMap::new(),
            mountid2entry: HashMap::new(),
            mountpath2id: HashMap::new(),
            bind_view_paths: HashSet::new(),
            bind_view_source_roots: BTreeSet::new(),
            bind_view_missing_source: None,
            mount_child_parents: HashSet::new(),
            fs_mode_count: 0,
        };
        MountTable {
            snapshot: ArcSwap::from_pointee(initial.clone()),
            inner: RwLock::new(initial),
            fs_dir,
        }
    }

    fn write_inner(&self) -> FsResult<MountTableWriteGuard<'_>> {
        match self.inner.write() {
            Ok(inner) => Ok(MountTableWriteGuard {
                inner,
                snapshot: &self.snapshot,
                refresh_indexes: true,
            }),
            Err(e) => err_box!("mount table write lock poisoned: {}", e),
        }
    }

    //for new master node
    pub fn restore(&self) -> FsResult<()> {
        let mounts = self.fs_dir.read().get_mount_table()?;
        self.replace_with_mounts(mounts)
    }

    pub fn restore_best_effort(&self) {
        // Drop the fs_dir read guard before replace_with_mounts takes the
        // mount-table write lock. add/update take the table lock first and then
        // fs_dir.write(); holding fs_dir.read() across the table lock here
        // would invert that order and can deadlock.
        let mounts = self.fs_dir.read().get_mount_table();
        match mounts {
            Ok(mounts) => {
                if let Err(e) = self.replace_with_mounts(mounts) {
                    warn!("failed to restore mount table: {}", e);
                }
            }
            Err(e) => {
                warn!("failed to restore mount table: {}", e);
            }
        }
    }

    fn replace_with_mounts(&self, mounts: Vec<MountInfo>) -> FsResult<()> {
        let mut restored = MountTableInner {
            ufs2mountid: HashMap::new(),
            mountid2entry: HashMap::new(),
            mountpath2id: HashMap::new(),
            bind_view_paths: HashSet::new(),
            bind_view_source_roots: BTreeSet::new(),
            bind_view_missing_source: None,
            mount_child_parents: HashSet::new(),
            fs_mode_count: 0,
        };

        // Regular mounts first: a view may reference a source that appears
        // later in the persisted table.
        let mut views = Vec::new();
        for mnt in mounts {
            if mnt.bind_of.is_some() {
                views.push(mnt);
                continue;
            }
            if restored
                .ufs2mountid
                .insert(mnt.ufs_path.to_string(), mnt.mount_id)
                .is_some()
            {
                return err_box!("duplicate restored UFS mount path {}", mnt.ufs_path);
            }
            if restored
                .mountpath2id
                .insert(mnt.cv_path.to_string(), mnt.mount_id)
                .is_some()
            {
                return err_box!("duplicate restored CV mount path {}", mnt.cv_path);
            }
            if restored.mountid2entry.insert(mnt.mount_id, mnt).is_some() {
                return err_box!("duplicate restored mount id");
            }
        }

        for mnt in views {
            let source_id = match mnt.bind_of {
                Some(id) => id,
                None => unreachable!("views are partitioned by bind_of"),
            };
            let Some(source) = restored.mountid2entry.get(&source_id) else {
                return err_box!(
                    "restored bind view {} references missing source mount {}",
                    mnt.cv_path,
                    source_id
                );
            };
            if source.bind_of.is_some() {
                return err_box!(
                    "restored bind view {} references another view {}",
                    mnt.cv_path,
                    source_id
                );
            }
            // The view's UFS root is the source's root plus its sub path. A
            // mismatch means the record was written by a buggy build or the
            // sub path was lost; binding a view to the wrong objects is worse
            // than failing the restore.
            let expected_ufs = join_mount_sub_path(
                &source.ufs_path,
                mnt.bind_sub_path.as_deref().unwrap_or_default(),
            );
            if mnt.ufs_path != expected_ufs {
                return err_box!(
                    "restored bind view {} has ufs_path {} but its source {} implies {}",
                    mnt.cv_path,
                    mnt.ufs_path,
                    source.cv_path,
                    expected_ufs
                );
            }
            // A view must not overwrite the source's UFS index, and its CV
            // path must still be unique.
            if restored
                .mountpath2id
                .insert(mnt.cv_path.to_string(), mnt.mount_id)
                .is_some()
            {
                return err_box!("duplicate restored CV mount path {}", mnt.cv_path);
            }
            if restored.mountid2entry.insert(mnt.mount_id, mnt).is_some() {
                return err_box!("duplicate restored mount id");
            }
        }

        *self.write_inner()? = restored;
        Ok(())
    }

    /// True when at least one mount writes through to UFS, so a journal
    /// replay may owe it a UFS side effect.
    pub fn has_fs_mode_mount(&self) -> bool {
        self.snapshot.load().fs_mode_count > 0
    }

    // ufs maybe mounted already or has prefix overlap with existing mounts.
    pub fn exists(&self, ufs_path: &str) -> FsResult<bool> {
        let inner = self.snapshot.load();
        Ok(Self::exists_locked(&inner, ufs_path))
    }

    /// True when `path` is under (or equal to) a bind view root. Unrelated
    /// paths keep the bind-free path even while views exist elsewhere.
    pub fn path_is_under_bind_view(&self, path: &str) -> bool {
        self.snapshot.load().path_hits_bind_view(path)
    }

    /// True when a mount root appears directly under `parent` in the mount
    /// table, so listing that directory may need to merge mount-root entries.
    pub fn has_mount_children(&self, parent: &str) -> bool {
        self.snapshot.load().mount_child_parents.contains(parent)
    }

    /// Put `old` back into every index an update replaced it in.
    fn restore_entry_locked(inner: &mut MountTableInner, old: &MountInfo) {
        inner.mountid2entry.insert(old.mount_id, old.clone());
        inner.mountpath2id.insert(old.cv_path.clone(), old.mount_id);
        if old.bind_of.is_none() {
            inner.ufs2mountid.insert(old.ufs_path.clone(), old.mount_id);
        }
    }

    fn exists_locked(inner: &MountTableInner, ufs_path: &str) -> bool {
        inner.ufs2mountid.contains_key(ufs_path)
    }

    fn check_conflict_locked(inner: &MountTableInner, cv_path: &str) -> FsResult<()> {
        for info in inner.mountid2entry.values() {
            if Path::has_prefix(cv_path, &info.cv_path) {
                return err_box!("mount point {} is a prefix of {}", info.cv_path, cv_path);
            }

            if Path::has_prefix(&info.cv_path, cv_path) {
                return err_box!("mount point {} is a prefix of {}", cv_path, info.cv_path);
            }

            // Nested UFS mounts are allowed: a subdirectory mount inherits the
            // parent's connection settings, and UFS lookup below resolves the
            // longest matching prefix. Exact duplicates are rejected by `exists`.
        }

        Ok(())
    }

    pub fn check_conflict(&self, cv_path: &str, _ufs_path: &str) -> FsResult<()> {
        let inner = self.snapshot.load();
        Self::check_conflict_locked(&inner, cv_path)
    }

    // mountid maybe occupied
    pub fn has_mounted(&self, mount_id: u32) -> FsResult<bool> {
        let inner = self.snapshot.load();
        Ok(inner.mountid2entry.contains_key(&mount_id))
    }

    pub fn unprotected_add_mount(&self, info: MountInfo) -> FsResult<()> {
        // The properties map can hold UFS credentials; log identifiers only.
        info!("add mount: id={} path={}", info.mount_id, info.cv_path);
        if info.bind_of.is_some() {
            return err_box!(
                "bind mount {} must be journaled as BindMount, not Mount",
                info.cv_path
            );
        }

        let mut inner = self.write_inner()?;
        inner
            .ufs2mountid
            .insert(info.ufs_path.to_string(), info.mount_id);
        inner
            .mountpath2id
            .insert(info.cv_path.to_string(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info);

        Ok(())
    }

    /// Insert a bind view during journal replay. A view never owns the UFS
    /// index: the source keeps its `ufs_path` mapping.
    pub fn unprotected_add_bind_mount(&self, info: MountInfo) -> FsResult<()> {
        info!(
            "add bind mount: id={} path={} source={:?}",
            info.mount_id, info.cv_path, info.bind_of
        );

        let source_id = match info.bind_of {
            Some(id) => id,
            None => return err_box!("bind mount {} has no source", info.cv_path),
        };

        let mut inner = self.write_inner()?;
        let (source_is_view, source_ufs_path) = match inner.mountid2entry.get(&source_id) {
            Some(source) => (source.bind_of.is_some(), source.ufs_path.clone()),
            None => {
                return err_box!(
                    "bind mount {} references missing source mount {}",
                    info.cv_path,
                    source_id
                )
            }
        };
        if source_is_view {
            return err_box!(
                "bind mount {} references another view {}",
                info.cv_path,
                source_id
            );
        }
        let expected_ufs = join_mount_sub_path(
            &source_ufs_path,
            info.bind_sub_path.as_deref().unwrap_or_default(),
        );
        if info.ufs_path != expected_ufs {
            return err_box!(
                "bind mount {} has ufs_path {} but its source implies {}",
                info.cv_path,
                info.ufs_path,
                expected_ufs
            );
        }
        match inner.mountpath2id.get(&info.cv_path).copied() {
            Some(existing_id) if existing_id != info.mount_id => {
                return err_box!(
                    "bind mount path {} already belongs to mount {}",
                    info.cv_path,
                    existing_id
                )
            }
            Some(_) => {}
            None => {
                inner
                    .mountpath2id
                    .insert(info.cv_path.clone(), info.mount_id);
            }
        }
        inner.mountid2entry.insert(info.mount_id, info);

        Ok(())
    }

    pub fn add_mount(
        &self,
        mount_id: u32,
        cv_path: &str,
        ufs_path: &str,
        mnt_opt: &MountOptions,
    ) -> FsResult<()> {
        // Keep the duplicate/conflict checks and the insert under one lock.
        // Separate read locks would let two concurrent adds both pass, then
        // overwrite each other's index entries.
        let mut inner = self.write_inner()?;
        if Self::exists_locked(&inner, ufs_path) {
            return err_box!("{} already exists in mount table", ufs_path);
        }

        if inner.mountpath2id.contains_key(cv_path) {
            return err_box!("{} already exists in mount table", cv_path);
        }

        Self::check_conflict_locked(&inner, cv_path)?;

        let info = mnt_opt.clone().to_info(mount_id, cv_path, ufs_path);
        let mut fs_dir = self.fs_dir.write();
        if let Err(err) = fs_dir.store_mount(info.clone(), true) {
            inner.keep_path_indexes();
            return Err(err);
        }

        inner
            .ufs2mountid
            .insert(info.ufs_path.to_string(), info.mount_id);
        inner
            .mountpath2id
            .insert(info.cv_path.to_string(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info);
        drop(inner);
        Ok(())
    }

    /// Insert a prepared bind view. A view shares the source inode tree and
    /// UFS, so it must not create a mount-point directory or enter
    /// `ufs2mountid`.
    pub fn add_bind_mount(&self, info: MountInfo) -> FsResult<()> {
        let source_id = match info.bind_of {
            Some(id) => id,
            None => return err_box!("bind mount {} has no source", info.cv_path),
        };

        let mut inner = self.write_inner()?;
        if inner.mountpath2id.contains_key(&info.cv_path) {
            return err_box!("{} already exists in mount table", info.cv_path);
        }
        Self::check_conflict_locked(&inner, &info.cv_path)?;

        let (source_is_view, source_write_type, source_ufs_path) =
            match inner.mountid2entry.get(&source_id) {
                Some(source) => (
                    source.bind_of.is_some(),
                    source.write_type,
                    source.ufs_path.clone(),
                ),
                None => return err_box!("bind source mount {} not found", source_id),
            };
        if source_is_view {
            return err_box!("bind source mount {} is itself a view", source_id);
        }
        let expected_ufs = join_mount_sub_path(
            &source_ufs_path,
            info.bind_sub_path.as_deref().unwrap_or_default(),
        );
        if info.ufs_path != expected_ufs {
            return err_box!(
                "bind view {} has ufs_path {} but its source implies {}",
                info.cv_path,
                info.ufs_path,
                expected_ufs
            );
        }
        if info.write_type != source_write_type {
            return err_box!(
                "bind view {} write type must match its source {}",
                info.cv_path,
                source_id
            );
        }

        let mut fs_dir = self.fs_dir.write();
        // The manager checks `exists` before taking this lock; a create that
        // landed in between would be shadowed by the view and unreachable.
        // Resolve BEFORE inserting into the indexes: a resolution error must
        // not publish a view that was never persisted or journaled.
        let view_inp = crate::master::meta::inode::InodePath::resolve(
            fs_dir.root_ptr(),
            &info.cv_path,
            &fs_dir.store,
        )?;
        if view_inp.get_last_inode().is_some() {
            return err_box!("bind view path {} already exists", info.cv_path);
        }
        inner
            .mountpath2id
            .insert(info.cv_path.clone(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info.clone());
        if let Err(err) = fs_dir.store_bind_mount(info.clone(), true) {
            inner.mountpath2id.remove(&info.cv_path);
            inner.mountid2entry.remove(&info.mount_id);
            return Err(err);
        }
        drop(inner);
        Ok(())
    }

    pub fn update_mount(&self, info: MountInfo) -> FsResult<()> {
        let mut inner = self.write_inner()?;
        let old = match inner.mountid2entry.get(&info.mount_id) {
            Some(old) => old.clone(),
            None => return err_box!("failed found {} entry", info.mount_id),
        };
        if old.cv_path != info.cv_path || old.ufs_path != info.ufs_path {
            return err_box!("cannot change mount path");
        }
        if old.bind_of != info.bind_of || old.bind_sub_path != info.bind_sub_path {
            return err_box!("cannot change bind source");
        }
        // Only non-indexed fields (options, properties, access mode) can change
        // from here, so skip the full index rebuild on drop.
        inner.keep_path_indexes();

        // A view never owns the UFS index entry (its ufs_path is the resolved
        // source subdirectory); only a regular mount owns one.
        if info.bind_of.is_none() {
            inner
                .ufs2mountid
                .insert(info.ufs_path.to_string(), info.mount_id);
        }
        inner
            .mountpath2id
            .insert(info.cv_path.to_string(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info.clone());

        let mut fs_dir = self.fs_dir.write();
        let stored = if info.bind_of.is_some() {
            fs_dir.store_bind_mount(info.clone(), true)
        } else {
            fs_dir.store_mount(info.clone(), true)
        };
        if let Err(err) = stored {
            Self::restore_entry_locked(&mut inner, &old);
            return Err(err);
        }
        drop(inner);
        Ok(())
    }

    pub fn assign_mount_id(&self) -> FsResult<u32> {
        let mut rng = rand::thread_rng();
        for _ in 0..10 {
            let new_id = rng.gen::<u32>();
            if !self.has_mounted(new_id)? {
                return Ok(new_id);
            }
        }

        err_box!("failed assign mount id")
    }

    pub fn umount(&self, mount_path: &str) -> FsResult<()> {
        let mut inner = self.write_inner()?;

        let mount_id = match inner.mountpath2id.get(mount_path) {
            Some(&id) => id,
            None => return err_box!("failed found {} to umount", mount_path),
        };

        let entry = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => entry.clone(),
            None => return err_box!("failed found {} matched mountentry to umount", mount_id),
        };

        if inner
            .mountid2entry
            .values()
            .any(|e| e.bind_of == Some(mount_id))
        {
            return err_box!("mount {} has bind views; unmount them first", entry.cv_path);
        }

        let had_ufs =
            entry.bind_of.is_none() && inner.ufs2mountid.get(&entry.ufs_path) == Some(&mount_id);
        if had_ufs {
            inner.ufs2mountid.remove(&entry.ufs_path);
        }
        inner.mountpath2id.remove(&entry.cv_path);
        inner.mountid2entry.remove(&mount_id);

        let mut fs_dir = self.fs_dir.write();
        if let Err(err) = fs_dir.unmount(mount_id) {
            inner.mountid2entry.insert(entry.mount_id, entry.clone());
            inner
                .mountpath2id
                .insert(entry.cv_path.clone(), entry.mount_id);
            if had_ufs {
                inner
                    .ufs2mountid
                    .insert(entry.ufs_path.clone(), entry.mount_id);
            }
            return Err(err);
        }
        drop(inner);
        Ok(())
    }

    /// use ufs_uri to find ufs config
    pub fn get_ufs_conf(&self, ufs_path: &String) -> FsResult<UfsConf> {
        let inner = self.snapshot.load();

        let mount_id = match inner.ufs2mountid.get(ufs_path) {
            Some(&id) => id,
            None => return err_box!("failed found {}", ufs_path),
        };

        let properties = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => &entry.properties,
            None => return err_box!("failed found {} properties", mount_id),
        };

        let mut ufs_conf_builder = UfsConfBuilder::default();
        for (k, v) in properties {
            ufs_conf_builder.add_config(k, v);
        }
        let ufs_conf = ufs_conf_builder.build();
        Ok(ufs_conf)
    }

    pub fn get_mount_info(&self, path: &Path) -> FsResult<Option<MountInfo>> {
        let list = path.get_possible_mounts();
        let is_cv = path.is_cv();
        let inner = self.snapshot.load();

        // Most specific first: nested UFS mounts are legal and must win over
        // their parent. CV paths are still protected from nesting by
        // `check_conflict`, so this only changes the UFS lookup.
        for mnt in list.into_iter().rev() {
            let option_id = if is_cv {
                inner.mountpath2id.get(&mnt)
            } else {
                inner.ufs2mountid.get(&mnt)
            };
            if let Some(id) = option_id {
                let Some(entry) = inner.mountid2entry.get(id) else {
                    return err_box!(
                        "mount table corrupt: path {} references missing mount id {}",
                        mnt,
                        id
                    );
                };
                return Ok(Some(entry.clone()));
            }
        }

        Ok(None)
    }

    pub fn get_mount_info_by_id(&self, mount_id: u32) -> FsResult<MountInfo> {
        let inner = self.snapshot.load();
        let entry = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => entry.clone(),
            None => return err_box!("failed found {} entry", mount_id),
        };
        Ok(entry)
    }

    pub fn get_mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let inner = self.snapshot.load();
        let table = inner.mountid2entry.values().cloned().collect();
        Ok(table)
    }

    pub fn unprotected_umount_by_id(&self, mount_id: u32) -> FsResult<()> {
        let mut inner = self.write_inner()?;

        let info = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => entry.clone(),
            None => return err_box!("failed found {} entry", mount_id),
        };
        if inner
            .mountid2entry
            .values()
            .any(|e| e.bind_of == Some(mount_id))
        {
            return err_box!("mount {} has bind views; unmount them first", info.cv_path);
        }

        if info.bind_of.is_none() && inner.ufs2mountid.get(&info.ufs_path) == Some(&mount_id) {
            inner.ufs2mountid.remove(&info.ufs_path);
        }
        inner.mountpath2id.remove(&info.cv_path);
        inner.mountid2entry.remove(&mount_id);
        Ok(())
    }

    /// Ids of views whose `bind_of` points at `mount_id`.
    pub fn view_dependents(&self, mount_id: u32) -> FsResult<Vec<u32>> {
        let inner = self.snapshot.load();
        Ok(inner
            .mountid2entry
            .values()
            .filter(|entry| entry.bind_of == Some(mount_id))
            .map(|entry| entry.mount_id)
            .collect())
    }

    /// Most specific mount covering a canonical CV path.
    pub fn covering_mount_id(&self, cv_path: &str) -> FsResult<Option<u32>> {
        let path = Path::from_str(cv_path)?;
        let inner = self.snapshot.load();
        for mnt in path.get_possible_mounts().into_iter().rev() {
            if let Some(&id) = inner.mountpath2id.get(&mnt) {
                return Ok(Some(id));
            }
        }
        Ok(None)
    }

    /// Most specific mount record covering the original (possibly view) path.
    pub fn covering_mount(&self, path: &Path) -> FsResult<Option<MountInfo>> {
        self.get_mount_info(path)
    }

    /// If `path` is an ancestor of (or equal to) the source root of a
    /// subdirectory bind view, return that view's CV path. Root views are
    /// excluded: their source is a mount root, which `is_mount_root` already
    /// protects. The comparison is component-safe, so `/data/ds/x` does not
    /// match a view source of `/data/ds`.
    pub fn bind_view_source_ancestor(&self, path: &str) -> FsResult<Option<String>> {
        let inner = self.snapshot.load();
        if let Some((view_path, source_id)) = &inner.bind_view_missing_source {
            return err_box!(
                "bind view {} references missing source mount {}",
                view_path,
                source_id
            );
        }
        if !inner.path_may_touch_bind_source(path) {
            return Ok(None);
        }
        for entry in inner.mountid2entry.values() {
            let Some(source_id) = entry.bind_of else {
                continue;
            };
            let Some(sub_path) = entry
                .bind_sub_path
                .as_deref()
                .filter(|sub_path| !sub_path.is_empty())
            else {
                continue;
            };
            let Some(source) = inner.mountid2entry.get(&source_id) else {
                return err_box!(
                    "bind view {} references missing source mount {}",
                    entry.cv_path,
                    source_id
                );
            };
            let source_root = join_mount_sub_path(&source.cv_path, sub_path);
            if cv_sub_path(path, &source_root).is_some() {
                return Ok(Some(entry.cv_path.clone()));
            }
        }
        Ok(None)
    }

    /// Resolve a CV path through a bind view. Returns `None` when the path is
    /// not under a view; the most specific mount wins.
    pub fn resolve_view(&self, path: &Path) -> FsResult<Option<ResolvedView>> {
        if !path.is_cv() {
            return Ok(None);
        }
        let inner = self.snapshot.load();
        if !inner.path_hits_bind_view(path.path()) {
            return Ok(None);
        }
        for mnt in path.get_possible_mounts().into_iter().rev() {
            let Some(&id) = inner.mountpath2id.get(&mnt) else {
                continue;
            };
            let Some(entry) = inner.mountid2entry.get(&id) else {
                return err_box!(
                    "mount table corrupt: path {} references missing mount id {}",
                    mnt,
                    id
                );
            };
            let Some(source_id) = entry.bind_of else {
                return Ok(None);
            };
            let Some(source) = inner.mountid2entry.get(&source_id) else {
                return err_box!(
                    "mount table corrupt: view {} references missing source {}",
                    entry.cv_path,
                    source_id
                );
            };
            let sub_path = entry.bind_sub_path.clone().unwrap_or_default();
            return Ok(Some(ResolvedView {
                view_mount_id: id,
                view_path: entry.cv_path.clone(),
                source_mount_id: source_id,
                source_path: join_mount_sub_path(&source.cv_path, &sub_path),
            }));
        }
        Ok(None)
    }

    /// Map a view path to its canonical source path. Returns the input path
    /// unchanged when it is not under a view.
    pub fn canonical_cv_path(&self, path: &Path) -> FsResult<(String, Option<ResolvedView>)> {
        let Some(view) = self.resolve_view(path)? else {
            return Ok((path.path().to_string(), None));
        };
        let rest = match strip_cv_prefix(path.path(), &view.view_path) {
            Some(rest) => rest,
            None => {
                return err_box!(
                    "path {} matched view {} without a component prefix",
                    path.path(),
                    view.view_path
                )
            }
        };
        let canonical = if rest.is_empty() {
            view.source_path.clone()
        } else {
            format!("{}{}{}", view.source_path, Path::SEPARATOR, rest)
        };
        Ok((canonical, Some(view)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::journal::JournalWriter;
    use crate::master::meta::inode::ttl::TtlBucketList;
    use crate::master::meta::FsDir;
    use crate::master::quota::eviction::evictor::{Evictor, LRUEvictor};
    use crate::master::quota::eviction::EvictionConf;
    use crate::master::Master;
    use curvine_config::{ClusterConf, JournalConf};
    use curvine_model::WriteType;
    use curvine_raft::raft::RaftClient;
    use curvine_runtime::common::{FileUtils, Utils};
    use curvine_runtime::sync::ArcRwLock;

    #[test]
    fn add_mount_rolls_back_in_memory_state_when_store_mount_fails() -> FsResult<()> {
        Master::init_test_metrics();

        let mut conf = ClusterConf {
            testing: true,
            format_master: true,
            journal: JournalConf {
                enable: true,
                snapshot_entries: 1,
                writer_channel_size: 16,
                ..Default::default()
            },
            ..Default::default()
        };
        conf.change_test_meta_dir(format!("add_mount_rollback_{}", Utils::rand_str(6)));

        let rt = conf.journal.create_runtime();
        let client = RaftClient::from_conf(rt, &conf.journal);
        let writer = Arc::new(JournalWriter::new(true, client, &conf.journal)?);

        let ttl_bucket_list = Arc::new(TtlBucketList::new(
            conf.master.ttl_bucket_interval_ms() as i64
        )?);
        let evictor: Arc<dyn Evictor> = Arc::new(LRUEvictor::new(EvictionConf::from_conf(&conf)));
        let fs_dir = ArcRwLock::new(FsDir::new(&conf, writer, ttl_bucket_list, evictor)?);
        let mount_table = MountTable::new(fs_dir);

        // Blocking checkpoint_dir with a regular file forces journal_writer.log_mount
        // -> maybe_emit_snapshot -> create_checkpoint to fail inside store_mount.
        let checkpoint_dir = conf.db_conf().checkpoint_dir.clone();
        FileUtils::create_parent_dir(&checkpoint_dir, true)?;
        std::fs::write(&checkpoint_dir, b"not a directory")?;

        let mnt_opt = MountOptions::builder()
            .write_type(WriteType::FsMode)
            .build();
        let cv_path = "/mnt/fs";
        let ufs_path = "file:///tmp/curvine-add-mount-rollback";

        assert!(mount_table
            .add_mount(42, cv_path, ufs_path, &mnt_opt)
            .is_err());

        // None of the in-memory maps or derived snapshot indexes may retain the failed mount.
        assert!(!mount_table.has_mounted(42)?);
        assert!(!mount_table.exists(ufs_path)?);
        assert!(mount_table.get_mount_table()?.is_empty());
        assert!(!mount_table.has_fs_mode_mount());
        assert!(mount_table
            .get_mount_info(&Path::from_str(cv_path)?)?
            .is_none());
        assert!(mount_table
            .get_mount_info(&Path::from_str(ufs_path)?)?
            .is_none());

        // Removing the failure condition allows the same mount to be retried cleanly.
        std::fs::remove_file(&checkpoint_dir)?;
        mount_table.add_mount(42, cv_path, ufs_path, &mnt_opt)?;
        assert!(mount_table.has_mounted(42)?);
        assert!(mount_table.exists(ufs_path)?);
        assert!(mount_table.has_fs_mode_mount());
        assert_eq!(mount_table.get_mount_table()?.len(), 1);

        Ok(())
    }
}
