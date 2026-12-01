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
use curvine_config::{UfsConf, UfsConfBuilder};
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_model::{MountInfo, MountOptions};
use log::{info, warn};
use rand::Rng;
use std::collections::HashMap;
use std::convert::Into;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

pub struct MountTableInner {
    ufs2mountid: HashMap<String, u32>,
    mountid2entry: HashMap<u32, MountInfo>,
    mountpath2id: HashMap<String, u32>,
}

pub struct MountTable {
    inner: RwLock<MountTableInner>,
    fs_dir: SyncFsDir,
}

impl MountTable {
    pub fn new(fs_dir: SyncFsDir) -> Self {
        MountTable {
            inner: RwLock::new(MountTableInner {
                ufs2mountid: HashMap::new(),
                mountid2entry: HashMap::new(),
                mountpath2id: HashMap::new(),
            }),
            fs_dir,
        }
    }

    fn read_inner(&self) -> FsResult<RwLockReadGuard<'_, MountTableInner>> {
        match self.inner.read() {
            Ok(inner) => Ok(inner),
            Err(e) => err_box!("mount table read lock poisoned: {}", e),
        }
    }

    fn write_inner(&self) -> FsResult<RwLockWriteGuard<'_, MountTableInner>> {
        match self.inner.write() {
            Ok(inner) => Ok(inner),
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
        };

        for mnt in mounts {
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

        *self.write_inner()? = restored;
        Ok(())
    }

    // ufs maybe mounted already or has prefix overlap with existing mounts.
    pub fn exists(&self, ufs_path: &str) -> FsResult<bool> {
        let inner = self.read_inner()?;
        Ok(Self::exists_locked(&inner, ufs_path))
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
        let inner = self.read_inner()?;
        Self::check_conflict_locked(&inner, cv_path)
    }

    // mountid maybe occupied
    pub fn has_mounted(&self, mount_id: u32) -> FsResult<bool> {
        let inner = self.read_inner()?;
        Ok(inner.mountid2entry.contains_key(&mount_id))
    }

    pub fn unprotected_add_mount(&self, info: MountInfo) -> FsResult<()> {
        info!("add mount: {:?}", info);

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
        inner
            .ufs2mountid
            .insert(info.ufs_path.to_string(), info.mount_id);
        inner
            .mountpath2id
            .insert(info.cv_path.to_string(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info.clone());

        let mut fs_dir = self.fs_dir.write();
        fs_dir.store_mount(info, true)?;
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

        inner
            .ufs2mountid
            .insert(info.ufs_path.to_string(), info.mount_id);
        inner
            .mountpath2id
            .insert(info.cv_path.to_string(), info.mount_id);
        inner.mountid2entry.insert(info.mount_id, info.clone());

        let mut fs_dir = self.fs_dir.write();
        fs_dir.store_mount(info, true)?;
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

        let ufs_path = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => entry.ufs_path.clone(),
            None => return err_box!("failed found {} matched mountentry to umount", mount_id),
        };

        inner.ufs2mountid.remove(&ufs_path);
        inner.mountpath2id.remove(mount_path);
        inner.mountid2entry.remove(&mount_id);

        let mut fs_dir = self.fs_dir.write();
        fs_dir.unmount(mount_id)?;

        Ok(())
    }

    /// use ufs_uri to find ufs config
    pub fn get_ufs_conf(&self, ufs_path: &String) -> FsResult<UfsConf> {
        let inner = self.read_inner()?;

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
        let inner = self.read_inner()?;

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
        let inner = self.read_inner()?;
        let entry = match inner.mountid2entry.get(&mount_id) {
            Some(entry) => entry.clone(),
            None => return err_box!("failed found {} entry", mount_id),
        };
        Ok(entry)
    }

    pub fn get_mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let inner = self.read_inner()?;
        let table = inner.mountid2entry.values().cloned().collect();
        Ok(table)
    }

    pub fn unprotected_umount_by_id(&self, mount_id: u32) -> FsResult<()> {
        let mut inner = self.write_inner()?;

        let info = match inner.mountid2entry.remove(&mount_id) {
            Some(entry) => entry,
            None => return err_box!("failed found {} entry", mount_id),
        };

        inner.ufs2mountid.remove(&info.ufs_path);
        inner.mountpath2id.remove(&info.cv_path);
        Ok(())
    }
}
