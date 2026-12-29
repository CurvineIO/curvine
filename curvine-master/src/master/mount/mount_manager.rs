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
use crate::master::fs::MasterFilesystem;
use crate::master::mount::normalize_cv_path;
use crate::master::mount::MountTable;
use crate::master::{self, SyncFsDir};
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::{self, CurvineURI, Path};
use curvine_model::{
    cv_sub_path, join_mount_sub_path, normalize_mount_sub_path, MkdirOpts, MountInfo, MountOptions,
    WriteType,
};
use curvine_ufs_api::{CosnConf, S3Conf};
use log::{info, warn};
use std::sync::Arc;

pub struct MountManager {
    master_fs: MasterFilesystem,
    mount_table: Arc<MountTable>,
    /// Serializes the read-merge-write in `update_mount`; the table lock alone
    /// cannot protect a merge computed from an earlier snapshot.
    update_lock: std::sync::Mutex<()>,
}

impl MountManager {
    pub fn new(master_fs: MasterFilesystem) -> Self {
        let mount_table = master_fs.mount_table.clone();
        MountManager {
            master_fs,
            mount_table,
            update_lock: std::sync::Mutex::new(()),
        }
    }

    /// recovery mount points from store
    pub fn restore(&self) -> FsResult<()> {
        self.mount_table.restore()
    }

    pub fn restore_best_effort(&self) {
        self.mount_table.restore_best_effort()
    }

    fn create_mount_point(&self, mount_path: &str) -> FsResult<bool> {
        let exist = self.master_fs.exists(mount_path)?;
        if exist {
            return Ok(true);
        }

        let opts = MkdirOpts::with_create(true);
        self.master_fs.mkdir_with_opts(mount_path, opts)?;
        Ok(true)
    }

    fn normalize_mount_config(
        mount: &mut MountInfo,
        allow_s3_env_credentials: bool,
        allow_cosn_env_credentials: bool,
    ) -> FsResult<()> {
        if mount.write_cache && !mount.write_cache_enabled() {
            return err_box!(
                "write_cache requires cache_mode with read_write access_mode for mount {}",
                mount.cv_path
            );
        }

        let path = Path::from_str(&mount.ufs_path)?;

        // The data endpoint is only honoured by the S3 adapter, so a mount on any other scheme
        // must not carry it: the reads would silently stay on the primary endpoint. Validation
        // also catches a typo in the group itself.
        let data_endpoint = curvine_ufs_api::DataEndpoint::from_properties(&mount.properties)
            .map_err(|err| {
                FsError::common(format!(
                    "Invalid data endpoint configuration for {}: {}",
                    mount.ufs_path, err
                ))
            })?;
        if data_endpoint.is_some() && !matches!(path.scheme(), Some("s3" | "s3a")) {
            return err_box!(
                "{} is only supported for s3:// and s3a:// mounts; {} is a {}:// mount",
                curvine_ufs_api::URL,
                mount.ufs_path,
                path.scheme().unwrap_or("unknown")
            );
        }

        let scheme = path.scheme();
        if scheme.is_some_and(|s| s.eq_ignore_ascii_case("cosn")) {
            let cosn = CosnConf::with_map(mount.properties.clone()).map_err(|err| {
                FsError::common(format!(
                    "Invalid mount configuration for {}: {}",
                    mount.ufs_path, err
                ))
            })?;
            // `auto` reads every COS property from the worker's core-site.xml, so the mount
            // borrows the node's own COS identity. The mount RPC has no authorization, so that
            // capability is opt-in per master, mirroring `s3_allow_env_credentials`.
            if !allow_cosn_env_credentials && cosn.uses_environment_credentials() {
                return err_box!(
                    "mount {} resolves its COSN configuration from the node environment through {} = {}; \
                     set master.cosn_allow_env_credentials = true to allow it",
                    mount.ufs_path,
                    CosnConf::CRED_TYPE,
                    cosn.credential_type.as_str()
                );
            }
            // A credential provider in `static` mode can take precedence over the mount's
            // explicit AK/SK and resolve the node's environment identity, so gate it too.
            if !allow_cosn_env_credentials && cosn.uses_credential_provider() {
                return err_box!(
                    "mount {} sets {} in static mode; a COS credential provider can resolve the \
                     node environment identity, set master.cosn_allow_env_credentials = true to allow it",
                    mount.ufs_path,
                    CosnConf::CREDENTIAL_PROVIDER
                );
            }
            return Ok(());
        }
        if !scheme.is_some_and(|s| s.eq_ignore_ascii_case("s3") || s.eq_ignore_ascii_case("s3a")) {
            return Ok(());
        }

        let properties = std::mem::take(&mut mount.properties);
        mount.properties = S3Conf::canonicalize_properties(properties).map_err(|err| {
            FsError::common(format!(
                "Invalid mount configuration for {}: {}",
                mount.ufs_path, err
            ))
        })?;
        S3Conf::validate(&mount.properties).map_err(|err| {
            FsError::common(format!(
                "Invalid mount configuration for {}: {}",
                mount.ufs_path, err
            ))
        })?;
        let credential = S3Conf::credential_plan(&mount.properties).map_err(|err| {
            FsError::common(format!(
                "Invalid mount configuration for {}: {}",
                mount.ufs_path, err
            ))
        })?;

        // `role` and `auto` resolve the identity from the node environment, so the mount would use
        // the cluster's own cloud identity. The mount RPC has no authorization today (#1972), so
        // that capability is opt-in per master.
        if !allow_s3_env_credentials && credential.is_environment_resolved() {
            return err_box!(
                "mount {} resolves its S3 credential from the node environment through {} = {}; \
                 set master.s3_allow_env_credentials = true to allow it",
                mount.ufs_path,
                S3Conf::CRED_TYPE,
                mount
                    .properties
                    .get(S3Conf::CRED_TYPE)
                    .map(String::as_str)
                    .unwrap_or("auto")
            );
        }

        Ok(())
    }

    /// Canonicalize and gate a mount configuration before it is probed or stored.
    ///
    /// The Web mount API probes the UFS before calling [`Self::mount`]; running the
    /// same normalization first means the probe uses the canonical properties and
    /// the `s3_allow_env_credentials` policy that the stored mount will use, so an
    /// environment-resolved credential is refused before any UFS access.
    pub(crate) fn validate_mount_config(&self, mount: &mut MountInfo) -> FsResult<()> {
        Self::normalize_mount_config(
            mount,
            self.master_fs.conf.s3_allow_env_credentials,
            self.master_fs.conf.cosn_allow_env_credentials,
        )
    }

    /// A new mount has no stored properties to delete from, so a create that names some is a
    /// caller passing the wrong mode. Every transport reaches [`Self::add_mount`], which applies
    /// this; the web route calls it first to answer HTTP 400.
    pub(crate) fn check_create_removals(remove_properties: &[String]) -> FsResult<()> {
        if remove_properties.is_empty() {
            return Ok(());
        }
        Err(FsError::invalid_argument(
            "remove_properties requires update=true: a new mount has no stored properties to \
             remove",
        ))
    }

    /// same baseuri of ufs can only mount once
    ///
    /// ufs_uri maybe scheme://authority/xxxx/yyy,
    /// base_uri is scheme://authority/
    fn add_mount(
        &self,
        mnt_id: Option<u32>,
        mount_path: &str,
        ufs_path: &str,
        mnt_opt: &MountOptions,
    ) -> FsResult<()> {
        Self::check_create_removals(&mnt_opt.remove_properties)?;
        // The mount table keys on the exact stored strings (`mountpath2id`,
        // `ufs2mountid`, the `is_mount_root` delete guard, and the umount
        // lookup all compare them), so every mount enters storage
        // canonicalized, whatever the caller sent: the web handler, the RPC
        // handler and the CLI included. Parsing the UFS URI also lowers the
        // scheme and collapses slashes so later Path-based lookups hit it.
        let mount_path = normalize_cv_path(mount_path).map_err(FsError::invalid_argument)?;
        let ufs_path = Path::from_str(ufs_path)?.full_path().to_string();
        // `normalize_cv_path` maps an empty input to `/`; a root mount would
        // shadow every path, and the web API already refuses it.
        if mount_path == "/" {
            return err_box!("refusing to mount at /");
        }
        let assign_id = match mnt_id {
            Some(id) => id,
            None => self.mount_table.assign_mount_id()?,
        };
        let mut mount = mnt_opt.clone().to_info(assign_id, &mount_path, &ufs_path);
        Self::normalize_mount_config(
            &mut mount,
            self.master_fs.conf.s3_allow_env_credentials,
            self.master_fs.conf.cosn_allow_env_credentials,
        )?;
        let _ = self.create_mount_point(&mount_path)?;

        let mut normalized_options = mnt_opt.clone();
        normalized_options.add_properties = mount.properties;
        self.mount_table
            .add_mount(assign_id, &mount_path, &ufs_path, &normalized_options)
    }

    /// Create a bind view on a source mount root or a directory below it. The
    /// view shares the source inode tree and UFS; only policy fields are
    /// overridden.
    ///
    /// `source_sub_path` is relative to the source mount root (empty for the
    /// root). A relative sub path (rather than the fully resolved source CV
    /// path) keeps the authoritative `source_mount_id` chosen by the caller:
    /// re-resolving a path here could bind a view to a different mount if the
    /// table changes in between. It is normalized here so the RPC can name
    /// `dsx/` while the stored view always carries `dsx`.
    pub fn bind_mount(
        &self,
        view_cv_path: &str,
        source_mount_id: u32,
        source_sub_path: &str,
        mnt_opt: &MountOptions,
    ) -> FsResult<()> {
        let _guard = self
            .update_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let path = Path::from_str(view_cv_path)?;
        if !path.is_cv() || path.path() == "/" {
            return err_box!("invalid bind view path {}", view_cv_path);
        }
        if path.path() != view_cv_path {
            return err_box!("bind view path must be normalized: {}", view_cv_path);
        }
        if crate::master::meta::trash::is_reserved_path(path.path()) {
            return err_box!("bind view path {} is reserved", view_cv_path);
        }
        if self.master_fs.exists(view_cv_path)? {
            return err_box!("bind view path {} already exists", view_cv_path);
        }
        let source = self.mount_table.get_mount_info_by_id(source_mount_id)?;
        if source.bind_of.is_some() {
            return err_box!("mount {} is already a bind view", source.cv_path);
        }
        if crate::master::meta::trash::is_reserved_path(&source.cv_path) {
            return err_box!("bind source {} is reserved", source.cv_path);
        }
        let source_sub_path = normalize_mount_sub_path(source_sub_path)
            .map_err(|e| FsError::invalid_argument(e.to_string()))?;
        let source_path = join_mount_sub_path(&source.cv_path, &source_sub_path);
        self.master_fs.check_path_length(&source_path)?;
        // The view prefix must not contain (or sit inside) its own source
        // prefix: that would make canonicalization feed the view's own inode
        // tree back into itself.
        if view_cv_path == source_path || cv_sub_path(&source_path, view_cv_path).is_some() {
            return err_box!(
                "bind view {} is inside its source {}",
                view_cv_path,
                source_path
            );
        }
        if cv_sub_path(view_cv_path, &source_path).is_some() {
            return err_box!(
                "bind source {} is inside the view {}",
                source_path,
                view_cv_path
            );
        }
        // A subdirectory need not be materialized yet (a regular nested mount
        // has the same contract), but an existing entry of another type would
        // become an unusable view root.
        if !source_sub_path.is_empty() && self.master_fs.exists(&source_path)? {
            let status = self.master_fs.file_status(&source_path)?;
            if !status.is_dir {
                return err_box!("bind source {} is not a directory", source_path);
            }
        }
        // The view shares the source's inode/cache, so it must also share the
        // UFS the inode is exported to. Changing the endpoint, region,
        // credentials or provider here would let a cache hit and a UFS read
        // refer to different objects.
        Self::check_bind_no_ufs_overrides(mnt_opt)?;

        let assign_id = self.mount_table.assign_mount_id()?;
        let mut info =
            MountInfo::to_bind_info(&source, assign_id, view_cv_path, &source_sub_path, mnt_opt)
                .map_err(|e| FsError::common(e.to_string()))?;
        Self::normalize_mount_config(
            &mut info,
            self.master_fs.conf.s3_allow_env_credentials,
            self.master_fs.conf.cosn_allow_env_credentials,
        )?;
        // Master UFS write-back and read validity are selected by the canonical
        // source mount. A view must not switch write_type at all: an fs_mode
        // view over a cache_mode source would never export, and the reverse
        // would double write; even a read-only cache_mode view over an fs_mode
        // source reads an unexported inode as if it were the UFS copy (and
        // auto-cache can then replace it).
        if info.write_type != source.write_type {
            return err_box!(
                "bind view write type must match its source {}",
                source.cv_path
            );
        }
        // The view itself is a mount-table entry, not an inode, but its
        // parent must exist in the inode tree or `ls /a/b` cannot reach it.
        // Create it only after every validation passed: a rejected bind must
        // not leave a directory behind (or create one in an fs_mode UFS).
        if let Some((parent, _)) = view_cv_path.rsplit_once('/') {
            if !parent.is_empty() && !self.master_fs.exists(parent)? {
                self.master_fs.mkdir(parent, true)?;
            }
        }
        self.mount_table.add_bind_mount(info)
    }

    fn update_mount(&self, cv_path: &str, mnt_opt: &MountOptions) -> FsResult<()> {
        let _guard = self
            .update_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let path = Path::from_str(cv_path)?;
        let Some(existing) = self.get_mount_info(&path)? else {
            return err_box!("mount point {} not found for update", cv_path);
        };
        let update = Self::canonicalize_update_options(&existing.ufs_path, mnt_opt)?;
        if existing.bind_of.is_some() {
            Self::check_bind_no_ufs_overrides(&update)?;
        }
        let existing_write_type = existing.write_type;
        let existing_properties = existing.properties.clone();
        let existing_provider = existing.provider;
        let mut merged = existing.merge_with(update);
        Self::normalize_mount_config(
            &mut merged,
            self.master_fs.conf.s3_allow_env_credentials,
            self.master_fs.conf.cosn_allow_env_credentials,
        )?;
        // A write-type change would strand the existing inode/cache policy
        // (a cache-Delete mount turned fs_mode deletes the UFS object on
        // expiry). Until a safe mount-and-inode migration exists, refuse it.
        if merged.write_type != existing_write_type {
            return err_box!(
                "mount {} cannot change write type on update; unmount and mount it again",
                cv_path
            );
        }
        // A view must not turn an fs_mode export into a TTL delete.
        if let Some(source_id) = merged.bind_of {
            let source = self.mount_table.get_mount_info_by_id(source_id)?;
            if matches!(source.write_type, WriteType::FsMode) {
                merged.ttl_action = source.ttl_action;
            }
        }
        // Creation enforces that every view's write type matches its source,
        // read-only included. An update can reach the same forbidden state
        // from either side (flip the view, or flip the source under a view),
        // so re-check after the merge, before the table changes.
        Self::check_bind_write_type(&self.mount_table, &merged)?;

        self.mount_table.update_mount(merged.clone())?;
        // A view copied the source's UFS connection when it was bound; a
        // credential/provider rotation on the source must reach the views too,
        // or every stat through them keeps presenting the revoked credentials.
        if merged.bind_of.is_none()
            && (merged.properties != existing_properties || merged.provider != existing_provider)
        {
            for view_id in self.mount_table.view_dependents(merged.mount_id)? {
                let mut view = self.mount_table.get_mount_info_by_id(view_id)?;
                if view.properties != merged.properties || view.provider != merged.provider {
                    view.properties = merged.properties.clone();
                    view.provider = merged.provider;
                    if let Err(err) = self.mount_table.update_mount(view) {
                        warn!(
                            "updated source mount {}, but failed to refresh view {}: {}",
                            merged.cv_path, view_id, err
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// A bind view only overrides policy; its UFS connection is the source's.
    fn check_bind_no_ufs_overrides(mnt_opt: &MountOptions) -> FsResult<()> {
        if !mnt_opt.add_properties.is_empty()
            || !mnt_opt.remove_properties.is_empty()
            || mnt_opt.provider.is_some()
        {
            return err_box!(
                "a bind view shares its source's UFS connection; only policy overrides \
                 (ttl, access mode, auto cache, ...) are allowed"
            );
        }
        Ok(())
    }

    /// Rejects any bind view whose write type differs from its source's,
    /// read-only included: the view shares the source inode tree, so the
    /// source's write-back/read-validity policy is the only correct one.
    /// `merged` is either the updated view or the updated source (whose
    /// dependent views are then checked).
    fn check_bind_write_type(mount_table: &MountTable, merged: &MountInfo) -> FsResult<()> {
        let incompatible =
            |view: &MountInfo, source: &MountInfo| view.write_type != source.write_type;
        if let Some(source_id) = merged.bind_of {
            let source = mount_table.get_mount_info_by_id(source_id)?;
            if incompatible(merged, &source) {
                return err_box!(
                    "bind view write type must match its source {}",
                    source.cv_path
                );
            }
        } else {
            for view_id in mount_table.view_dependents(merged.mount_id)? {
                let view = mount_table.get_mount_info_by_id(view_id)?;
                if incompatible(&view, merged) {
                    return err_box!(
                        "mount {} has a bind view {} whose write type differs; \
                         update the view first",
                        merged.cv_path,
                        view.cv_path
                    );
                }
            }
        }
        Ok(())
    }

    /// Canonicalize the incoming property spellings before they are merged into the stored mount.
    ///
    /// A stored `MountInfo` already holds canonical keys, so an update that names a key by a legacy
    /// alias — for example rotating a session token through `s3.session_token`, or a role ARN
    /// through `s3.role_arn` — would otherwise leave the old canonical key and the new alias side by
    /// side, and normalization would reject the pair as a conflict although the caller supplied
    /// only one spelling. Conflicts *within* the update are still detected by
    /// `canonicalize_properties`.
    fn canonicalize_update_options(
        ufs_path: &str,
        mnt_opt: &MountOptions,
    ) -> FsResult<MountOptions> {
        let path = Path::from_str(ufs_path)?;
        if !matches!(path.scheme(), Some("s3" | "s3a")) {
            return Ok(mnt_opt.clone());
        }

        let mut update = mnt_opt.clone();
        let properties = std::mem::take(&mut update.add_properties);
        update.add_properties = S3Conf::canonicalize_properties(properties).map_err(|err| {
            FsError::common(format!("Invalid mount update for {}: {}", ufs_path, err))
        })?;
        update.remove_properties = update
            .remove_properties
            .iter()
            .map(|key| S3Conf::canonical_key(key).to_string())
            .collect();

        Ok(update)
    }

    /// same baseuri of ufs can only mount once
    ///
    /// ufs_uri maybe scheme://authority/xxxx/yyy,
    /// base_uri is scheme://authority/
    pub fn mount(
        &self,
        mnt_id: Option<u32>,
        cv_path: &str,
        ufs_path: &str,
        mnt_opt: &MountOptions,
    ) -> FsResult<()> {
        if mnt_opt.update {
            return self.update_mount(cv_path, mnt_opt);
        }

        self.add_mount(mnt_id, cv_path, ufs_path, mnt_opt)
    }

    pub fn unprotected_add_mount(&self, info: MountInfo) -> FsResult<()> {
        self.mount_table.unprotected_add_mount(info)
    }

    pub fn unprotected_add_bind_mount(&self, info: MountInfo) -> FsResult<()> {
        self.mount_table.unprotected_add_bind_mount(info)
    }

    /// Unmounts by path. The input is canonicalized with the same
    /// `normalize_cv_path` the mount side uses, so a spelling variant of a
    /// live mount (trailing or doubled slash) resolves to its entry, and a
    /// scheme-qualified input is rejected instead of silently dropping its
    /// authority.
    pub fn umount(&self, cv_path: &str) -> FsResult<()> {
        let path = normalize_cv_path(cv_path).map_err(FsError::invalid_argument)?;
        self.mount_table.umount(&path)
    }

    pub fn unmount_by_id(&self, id: u32) -> FsResult<()> {
        let info = self.mount_table.get_mount_info_by_id(id)?;
        // The stored cv_path is the table key; going through `umount` would
        // canonicalize it and miss an entry stored under a raw legacy spelling.
        // By-id is the only removal path for such pre-fix entries: the mount
        // RPC (`UnMountRequest`) carries only cv_path, so the web umount
        // handler is the escape hatch that can reach them.
        self.mount_table.umount(&info.cv_path)
    }

    pub fn unprotected_umount_by_id(&self, id: u32) -> FsResult<()> {
        self.mount_table.unprotected_umount_by_id(id)
    }

    pub fn has_mounted(&self, id: u32) -> FsResult<bool> {
        self.mount_table.has_mounted(id)
    }

    /**
     * use ufs_uri to find mount entry
     */
    pub fn get_mount_info(&self, path: &Path) -> FsResult<Option<MountInfo>> {
        self.mount_table.get_mount_info(path)
    }

    pub fn has_fs_mode_mount(&self) -> bool {
        self.mount_table.has_fs_mode_mount()
    }

    /// Reject a mutating HTTP/API request on a standby or replaying master.
    pub fn check_serving(&self) -> FsResult<()> {
        self.master_fs.master_monitor.check_serving()
    }

    pub fn get_mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let table = self.mount_table.get_mount_table()?;

        let mut entries = Vec::new();
        table.iter().for_each(|entry| {
            entries.push(entry.clone());
        });
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::MountManager;
    use curvine_model::{AccessMode, MountInfo, MountOptions, WriteType};

    fn mount_info(write_type: WriteType, access_mode: AccessMode, write_cache: bool) -> MountInfo {
        MountOptions::builder()
            .write_type(write_type)
            .access_mode(access_mode)
            .write_cache(write_cache)
            .build()
            .to_info(1, "/mnt", "file:///tmp/curvine-mount")
    }

    #[test]
    fn normalize_mount_config_accepts_write_cache_for_cache_mode_read_write() {
        let mut info = mount_info(WriteType::CacheMode, AccessMode::ReadWrite, true);

        MountManager::normalize_mount_config(&mut info, false, false).unwrap();
    }

    #[test]
    fn normalize_mount_config_rejects_write_cache_for_read_only_cache_mode() {
        let mut info = mount_info(WriteType::CacheMode, AccessMode::ReadOnly, true);

        let err = MountManager::normalize_mount_config(&mut info, false, false).unwrap_err();
        assert!(err
            .to_string()
            .contains("write_cache requires cache_mode with read_write"));
    }

    #[test]
    fn normalize_mount_config_rejects_write_cache_for_fs_mode() {
        let mut info = mount_info(WriteType::FsMode, AccessMode::ReadWrite, true);

        let err = MountManager::normalize_mount_config(&mut info, false, false).unwrap_err();
        assert!(err
            .to_string()
            .contains("write_cache requires cache_mode with read_write"));
    }

    fn s3_mount_info(properties: &[(&str, &str)]) -> MountInfo {
        let mut builder = MountOptions::builder();
        for (key, value) in properties {
            builder = builder.add_property(*key, *value);
        }
        builder.build().to_info(1, "/mnt", "s3://bucket/path")
    }

    // `role` and `auto` use the node's own cloud identity, and the mount RPC has no authorization,
    // so the master must refuse them unless the deployment opted in.
    #[test]
    fn normalize_mount_config_gates_environment_credentials() {
        let mut mount = s3_mount_info(&[
            ("s3.endpoint_url", "http://s3.example.com"),
            ("s3.region_name", "cn-test-1"),
            ("s3.credentials.type", "auto"),
        ]);

        let err = MountManager::normalize_mount_config(&mut mount, false, false).unwrap_err();
        assert!(
            err.to_string().contains("master.s3_allow_env_credentials"),
            "unexpected error: {}",
            err
        );
        MountManager::normalize_mount_config(&mut mount, true, false)
            .expect("an opted-in master accepts an environment credential");
    }

    #[test]
    fn normalize_mount_config_keeps_static_credentials_ungated() {
        let mut mount = s3_mount_info(&[
            ("s3.endpoint_url", "http://s3.example.com"),
            ("s3.region_name", "cn-test-1"),
            ("s3.credentials.access", "access-key"),
            ("s3.credentials.secret", "secret-key"),
        ]);

        MountManager::normalize_mount_config(&mut mount, false, false)
            .expect("a static key pair needs no opt-in");
    }

    // A `role` mount carrying its own source key pair uses the caller's credential, not the node
    // identity, so it passes the gate like static/sts; a bare `role` stays gated.
    #[test]
    fn normalize_mount_config_allows_role_with_a_source_key_without_opt_in() {
        let props = [
            ("s3.endpoint_url", "http://s3.example.com"),
            ("s3.region_name", "cn-test-1"),
            ("s3.credentials.type", "role"),
            ("s3.credentials.role_arn", "arn:aws:iam::1:role/ufs"),
        ];

        let mut keyed = s3_mount_info(&props);
        keyed.properties.insert(
            "s3.credentials.access".to_string(),
            "access-key".to_string(),
        );
        keyed.properties.insert(
            "s3.credentials.secret".to_string(),
            "secret-key".to_string(),
        );
        MountManager::normalize_mount_config(&mut keyed, false, false)
            .expect("a role mount with a source key pair needs no opt-in");

        let mut bare = s3_mount_info(&props);
        let err = MountManager::normalize_mount_config(&mut bare, false, false).unwrap_err();
        assert!(err.to_string().contains("master.s3_allow_env_credentials"));
    }

    fn cosn_mount_info_at(properties: &[(&str, &str)], ufs_path: &str) -> MountInfo {
        let mut builder = MountOptions::builder();
        for (key, value) in properties {
            builder = builder.add_property(*key, *value);
        }
        builder.build().to_info(1, "/mnt", ufs_path)
    }

    fn cosn_mount_info(properties: &[(&str, &str)]) -> MountInfo {
        cosn_mount_info_at(properties, "cosn://bucket-1250000000/path")
    }

    #[test]
    fn normalize_mount_config_gates_cosn_auto_regardless_of_scheme_case() {
        let mut mount = cosn_mount_info_at(
            &[("cosn.credentials.type", "auto")],
            "COSN://bucket-1250000000/path",
        );

        let err = MountManager::normalize_mount_config(&mut mount, true, false).unwrap_err();
        assert!(
            err.to_string()
                .contains("master.cosn_allow_env_credentials"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn normalize_mount_config_gates_cosn_environment_credentials() {
        let mut mount = cosn_mount_info(&[("cosn.credentials.type", "auto")]);

        let err = MountManager::normalize_mount_config(&mut mount, false, false).unwrap_err();
        assert!(
            err.to_string()
                .contains("master.cosn_allow_env_credentials"),
            "unexpected error: {}",
            err
        );
        MountManager::normalize_mount_config(&mut mount, false, true)
            .expect("an opted-in master accepts a COSN auto mount");
    }

    #[test]
    fn normalize_mount_config_keeps_static_cosn_credentials_ungated() {
        let mut mount = cosn_mount_info(&[
            ("cosn.secretId", "AKIDxxx"),
            ("cosn.secretKey", "secret"),
            ("cosn.region", "ap-guangzhou"),
            ("cosn.appid", "1250000000"),
        ]);

        MountManager::normalize_mount_config(&mut mount, false, false)
            .expect("a static COSN mount needs no opt-in");
    }

    #[test]
    fn normalize_mount_config_gates_static_cosn_credential_provider() {
        let mut mount = cosn_mount_info(&[
            ("cosn.secretId", "AKIDxxx"),
            ("cosn.secretKey", "secret"),
            ("cosn.region", "ap-guangzhou"),
            (
                "fs.cosn.credentials.provider",
                "com.example.EnvironmentCredentialProvider",
            ),
        ]);

        let err = MountManager::normalize_mount_config(&mut mount, false, false).unwrap_err();
        assert!(
            err.to_string().contains("fs.cosn.credentials.provider"),
            "unexpected error: {}",
            err
        );
        assert!(
            err.to_string()
                .contains("master.cosn_allow_env_credentials"),
            "unexpected error: {}",
            err
        );
        MountManager::normalize_mount_config(&mut mount, false, true)
            .expect("an opted-in master accepts a static COSN credential provider");
    }

    #[test]
    fn normalize_mount_config_accepts_disabled_write_cache() {
        let mut info = mount_info(WriteType::CacheMode, AccessMode::ReadOnly, false);

        MountManager::normalize_mount_config(&mut info, false, false).unwrap();
    }

    // The data endpoint group is validated when a mount is created or updated, so a header HTTP
    // cannot carry is refused here instead of failing every read of the stored mount.
    #[test]
    fn normalize_mount_config_rejects_an_invalid_data_endpoint_header() {
        let props = [
            ("s3.endpoint_url", "http://s3.example.com"),
            ("s3.region_name", "cn-test-1"),
            ("s3.credentials.access", "access-key"),
            ("s3.credentials.secret", "secret-key"),
            ("ufs.data_endpoint", "https://cdn.example.com"),
        ];

        let mut valid = s3_mount_info(&props);
        valid.properties.insert(
            "ufs.data_endpoint.header.x-cache-tag".to_string(),
            "datasets".to_string(),
        );
        MountManager::normalize_mount_config(&mut valid, false, false).unwrap();

        let mut bad_name = s3_mount_info(&props);
        bad_name.properties.insert(
            "ufs.data_endpoint.header.bad name".to_string(),
            "v".to_string(),
        );
        let err = MountManager::normalize_mount_config(&mut bad_name, false, false).unwrap_err();
        assert!(err.to_string().contains("valid HTTP header"), "{err}");

        let mut bad_value = s3_mount_info(&props);
        bad_value.properties.insert(
            "ufs.data_endpoint.header.authorization".to_string(),
            "secret\r\nx-injected: 1".to_string(),
        );
        let err = MountManager::normalize_mount_config(&mut bad_value, false, false).unwrap_err();
        assert!(err.to_string().contains("valid HTTP header value"), "{err}");
        assert!(!err.to_string().contains("secret"), "{err}");
    }
}
