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

use crate::{
    FallbackFsReader, MountCache, MountValue, UfsFileSystem, UnifiedReader, UnifiedWriter,
    WriteCacheWriter,
};
use bytes::BytesMut;
use curvine_client_core::file::{
    CurvineFileSystem, FsClient, FsContext, FsReader, FsWriter, MasterHandshake,
};
use curvine_client_core::ClientMetrics;
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, err_ext};
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::{
    FileSystem, FsKind, ListStream, Path, Reader, RpcCode, UfsReadSource, Writer,
};
use curvine_model::{
    CreateFileOpts, DeleteResult, FileAllocOpts, FileLock, FileStatus, FilesystemInfo, FreeResult,
    ListOptions, MkdirOpts, MkdirOptsBuilder, MountInfo, MountOptions, OpenFlags, RenameFlags,
    RestoreTrashResult, SetAttrOpts, TransferCommand, TransferKind, TransferState, TrashEntry,
    UFS_INODE_ID,
};
use curvine_runtime::common::TimeSpent;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::FastMutex;
use curvine_transfer_client::TransferClient;
use log::{debug, error, info, warn};
use std::borrow::Cow;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time;

#[path = "auto_cache_batch.rs"]
mod auto_cache_batch;

const TRANSFER_SUBMIT_MAX_ATTEMPTS: usize = 3;

#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum CacheValidity {
    Valid,
    Invalid(Option<FileStatus>),
}

#[allow(clippy::large_enum_variant)]
enum CacheLookup {
    Hit(FallbackFsReader),
    Miss(&'static str),
}

#[derive(Clone)]
struct AsyncCachePending {
    paths: Arc<FastMutex<HashSet<String>>>,
    capacity: usize,
    submit_slots: Arc<Semaphore>,
}

enum AsyncCacheAdmission {
    Accepted(AsyncCachePermit),
    AlreadyPending,
    Overloaded,
}

struct AsyncCachePermit {
    path: String,
    paths: Arc<FastMutex<HashSet<String>>>,
}

impl AsyncCachePending {
    fn new(capacity: usize, submit_concurrency: usize) -> Self {
        Self {
            paths: Arc::new(FastMutex::new(HashSet::new())),
            capacity,
            submit_slots: Arc::new(Semaphore::new(submit_concurrency)),
        }
    }

    fn try_admit(&self, path: String) -> AsyncCacheAdmission {
        let mut paths = self.paths.lock();
        if paths.contains(&path) {
            return AsyncCacheAdmission::AlreadyPending;
        }
        if paths.len() >= self.capacity {
            return AsyncCacheAdmission::Overloaded;
        }
        paths.insert(path.clone());

        AsyncCacheAdmission::Accepted(AsyncCachePermit {
            path,
            paths: self.paths.clone(),
        })
    }
}

impl Drop for AsyncCachePermit {
    fn drop(&mut self) {
        self.paths.lock().remove(&self.path);
    }
}

#[derive(Clone)]
pub struct UnifiedFileSystem {
    cv: CurvineFileSystem,
    mount_cache: Arc<MountCache>,
    enable_unified: bool,
    enable_read_ufs: bool,
    audit_logging_enabled: bool,
    async_cache_pending: AsyncCachePending,
    batch_hints: Option<tokio::sync::mpsc::Sender<auto_cache_batch::Hint>>,
    metrics: &'static ClientMetrics,
}

impl UnifiedFileSystem {
    pub fn with_rt(conf: impl Into<ClusterConf>, rt: Arc<Runtime>) -> FsResult<Self> {
        Self::with_rt_and_client_name(conf, rt, None)
    }

    /// Build a filesystem that adopts `client_name` instead of a fresh UUID.
    ///
    /// Used by the FUSE hot-reload successor to inherit the previous process's
    /// client name, so file locks and writer sessions registered under that
    /// name keep matching after the reload (#2693).
    pub fn with_rt_and_client_name(
        conf: impl Into<ClusterConf>,
        rt: Arc<Runtime>,
        client_name: Option<String>,
    ) -> FsResult<Self> {
        let conf = conf.into();
        let update_interval_ms = conf.client.mount_update_ttl_ms;
        let enable_unified = conf.client.enable_unified_fs;
        let enable_read_ufs = conf.client.enable_rust_read_ufs;
        let audit_logging_enabled = conf.client.audit_logging_enabled;
        let async_cache_pending_capacity = conf.transfer.client_pending_queue_size();
        let async_cache_submit_concurrency = conf.transfer.client_submit_concurrency();

        let batch_size = (conf.transfer.enable_batch_load && conf.transfer.is_standalone())
            .then_some(conf.transfer.client_batch_size);
        let cv = CurvineFileSystem::with_rt_and_client_name(conf, rt.clone(), client_name)?;
        let mut fs = UnifiedFileSystem {
            cv,
            mount_cache: Arc::new(MountCache::new(update_interval_ms)),
            enable_unified,
            enable_read_ufs,
            audit_logging_enabled,
            async_cache_pending: AsyncCachePending::new(
                async_cache_pending_capacity,
                async_cache_submit_concurrency,
            ),
            batch_hints: None,
            metrics: FsContext::get_metrics(),
        };
        if let Some(size) = batch_size {
            fs.batch_hints = Some(auto_cache_batch::start(
                &fs,
                size,
                async_cache_pending_capacity,
            )?);
        }
        Ok(fs)
    }

    fn audit<T>(
        &self,
        cmd: &str,
        src: &str,
        dst: &str,
        res: FsResult<T>,
        used_us: u64,
    ) -> FsResult<T> {
        if self.audit_logging_enabled {
            let err_suffix: Cow<'_, str> = match &res {
                Err(e) => Cow::Owned(format!(" err={:?}", e.kind())),
                Ok(_) => Cow::Borrowed(""),
            };
            info!(
                target: "audit",
                "cmd={} ok={} src={} dst={} usedUs={}{}",
                cmd,
                res.is_ok(),
                src,
                dst,
                used_us,
                err_suffix,
            );
        }

        res
    }

    fn op_metric(&self, cmd: &str, used_us: u64) {
        self.metrics
            .metadata_operation_duration
            .with_label_values(&[cmd])
            .observe(used_us as f64);
    }

    async fn track<F, T>(&self, cmd: &str, src: &str, dst: &str, fut: F) -> FsResult<T>
    where
        F: Future<Output = FsResult<T>>,
    {
        let spent = TimeSpent::new();
        let res = fut.await;
        let used_us = spent.used_us();

        self.op_metric(cmd, used_us);
        self.audit(cmd, src, dst, res, used_us)
    }

    pub fn conf(&self) -> &ClusterConf {
        self.cv.conf()
    }

    pub fn cv(&self) -> &CurvineFileSystem {
        &self.cv
    }

    pub fn fs_context(&self) -> &Arc<FsContext> {
        self.cv.fs_context_ref()
    }

    pub fn fs_client(&self) -> Arc<FsClient> {
        self.cv.fs_client()
    }

    // Check if the path is a mount point, if so, return the mount point information.
    pub async fn get_mount(
        &self,
        path: &Path,
        rpc_code: RpcCode,
    ) -> FsResult<Option<(Path, Arc<MountValue>)>> {
        if !path.is_cv() {
            return err_box!("path is not curvine path");
        }

        if !self.enable_unified {
            return Ok(None);
        }

        let state = self.mount_cache.get_mount(self, path).await?;
        if let Some(mnt) = state {
            Self::check_mount_write(&mnt.info, rpc_code, path)?;

            let ufs_path = mnt.get_ufs_path(path)?;
            Ok(Some((ufs_path, mnt)))
        } else {
            Ok(None)
        }
    }

    // Reject a write rpc aimed at a read-only cache_mode mount.
    // Kept free of cache lookups so the verdict can be unit tested: the mount
    // cache is only populated from master RPCs.
    fn check_mount_write(mnt: &MountInfo, rpc_code: RpcCode, path: &Path) -> FsResult<()> {
        let read_only = mnt.is_read_only_cache_mode()
            || (mnt.bind_of.is_some() && mnt.access_mode.is_read_only());
        if read_only && Self::is_mount_write_rpc(rpc_code) {
            return err_ext!(FsError::read_only_msg(format!(
                "{} on read_only mount {}",
                rpc_code, path
            )));
        }
        Ok(())
    }

    /// Whether `path` is the root of `mount`: the mount point itself rather than an entry inside
    /// the mounted tree.
    fn is_mount_root(path: &Path, mount: &MountInfo) -> bool {
        path.path() == mount.cv_path
    }

    /// The master's status of a mount root, as this client reports it.
    ///
    /// The mode, owner and times are those of the inode the mount point resolves to; the inode id
    /// is withheld. Two bind views of one directory resolve to the same inode, and the FUSE
    /// dcache takes a second name for a known id as another link to one node and re-points the
    /// node's path at it: a request sent through a read-only view would then travel the
    /// writable view's path and pass its access check. Without an id each mount point keeps a
    /// node of its own. This holds for both mount types: an fs_mode view root is as much an
    /// alias as a cache-mode one, and a listing reports it without an id too (the master strips
    /// the id of every mount root it adds to a listing).
    fn mount_root_status(mut status: FileStatus) -> FileStatus {
        status.id = UFS_INODE_ID;
        status
    }

    fn is_mount_write_rpc(rpc_code: RpcCode) -> bool {
        matches!(
            rpc_code,
            RpcCode::Mkdir
                | RpcCode::Delete
                | RpcCode::CreateFile
                | RpcCode::AppendFile
                | RpcCode::Rename
                | RpcCode::SetAttr
                | RpcCode::Symlink
                | RpcCode::Link
                | RpcCode::ResizeFile
                | RpcCode::SetLock
        )
    }

    pub async fn get_mount_checked(
        &self,
        path: &Path,
        rpc_code: RpcCode,
    ) -> FsResult<Option<(Path, Arc<MountValue>)>> {
        match self.get_mount(path, rpc_code).await? {
            Some((ufs_path, mount)) if mount.info.is_cache_mode() => {
                // A cache-mode mutation writes the UFS object directly, so the
                // master's later rejection cannot undo it. When this op runs
                // through a writable view, refresh the mount first: another
                // client may have turned the view read-only, and the cached
                // record would still allow the write.
                if mount.info.bind_of.is_some() && mount.info.access_mode.is_read_write() {
                    self.mount_cache.check_update(self, true).await?;
                    match self.get_mount(path, rpc_code).await? {
                        Some((fresh_path, fresh)) if fresh.info.is_cache_mode() => {
                            if fresh.info.access_mode.is_read_only() {
                                return err_ext!(FsError::read_only_msg(format!(
                                    "write through read-only bind view {}",
                                    fresh.info.cv_path
                                )));
                            }
                            Ok(Some((fresh_path, fresh)))
                        }
                        _ => Ok(None),
                    }
                } else {
                    Ok(Some((ufs_path, mount)))
                }
            }
            _ => Ok(None),
        }
    }

    pub async fn get_filesystem_info(&self) -> FsResult<FilesystemInfo> {
        let fut = async { self.cv.get_filesystem_info().await };
        self.track("GetFilesystemInfo", "", "", fut).await
    }

    /// Client-master version handshake: report this client's `component_info`
    /// and cache the master's advertised version / protocol / capabilities.
    pub async fn handshake(&self) -> FsResult<MasterHandshake> {
        let fut = async { self.cv.handshake().await };
        self.track("GetFilesystemInfo", "", "", fut).await
    }

    /// Cached master handshake (version / protocol / capabilities). Before the
    /// first handshake and against legacy masters this reports a legacy peer,
    /// which is never rejected.
    pub fn master_handshake(&self) -> MasterHandshake {
        self.cv.master_handshake()
    }

    /// Record the local mount path this client session serves.
    ///
    /// Only the FUSE mount point has one; every client heartbeat then reports it
    /// so the master can attribute the session to a mount (#2930). SDK and CLI
    /// sessions never call it and keep reporting no mount point.
    pub fn set_session_mount_point(&self, mount_point: impl Into<String>) {
        self.cv.set_session_mount_point(mount_point);
    }

    /// Local mount path reported on the client heartbeat, if any.
    pub fn session_mount_point(&self) -> Option<String> {
        self.cv.session_mount_point()
    }

    pub async fn get_filesystem_info_bytes(&self) -> FsResult<BytesMut> {
        let fut = async { self.cv.get_filesystem_info_bytes().await };
        self.track("GetFilesystemInfo", "", "", fut).await
    }

    pub async fn mount(&self, ufs_path: &Path, cv_path: &Path, opts: MountOptions) -> FsResult<()> {
        let fut = async {
            self.cv.mount(ufs_path, cv_path, opts).await?;
            self.mount_cache.check_update(self, true).await?;
            Ok(())
        };
        self.track("Mount", cv_path.path(), ufs_path.full_path(), fut)
            .await
    }

    pub async fn bind_mount(
        &self,
        cv_path: &Path,
        source_mount_id: u32,
        bind_sub_path: &str,
        opts: MountOptions,
    ) -> FsResult<()> {
        let fut = async {
            let result = self
                .cv
                .bind_mount(cv_path, source_mount_id, bind_sub_path, opts)
                .await;
            if let Err(err) = result {
                // The bind may have created a view before the client-side
                // verification failed and removed it again. Refresh so the
                // cache cannot keep serving that transient view; the refresh
                // must not mask the original bind error.
                if let Err(refresh_err) = self.mount_cache.check_update(self, true).await {
                    warn!(
                        "failed to refresh mount cache after bind error: {}",
                        refresh_err
                    );
                }
                return Err(err);
            }
            self.mount_cache.check_update(self, true).await?;
            Ok(())
        };
        self.track("BindMount", cv_path.path(), "", fut).await
    }

    pub async fn umount(&self, cv_path: &Path) -> FsResult<()> {
        let fut = async {
            self.cv.umount(cv_path).await?;
            self.mount_cache.remove(cv_path);
            Ok(())
        };
        self.track("Umount", cv_path.path(), "", fut).await
    }

    pub async fn toggle_path(&self, path: &Path, check_cache: bool) -> FsResult<Option<Path>> {
        if check_cache {
            let state = self.mount_cache.get_mount(self, path).await?;
            if let Some(mnt) = state {
                let toggle_path = mnt.toggle_path(path)?;
                Ok(Some(toggle_path))
            } else {
                Ok(None)
            }
        } else {
            match self.get_mount_info(path).await? {
                Some(mnt) => {
                    let toggle_path = mnt.toggle_path(path)?;
                    Ok(Some(toggle_path))
                }
                None => Ok(None),
            }
        }
    }

    pub async fn get_mount_info(&self, path: &Path) -> FsResult<Option<MountInfo>> {
        let fut = async { self.cv.get_mount_info(path).await };
        self.track("GetMountInfo", path.path(), "", fut).await
    }

    pub async fn get_mount_info_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        let fut = async { self.cv.get_mount_info_bytes(path).await };
        self.track("GetMountInfo", path.path(), "", fut).await
    }

    pub async fn get_mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let fut = async { self.cv.get_mount_table().await };
        self.track("GetMountTable", "", "", fut).await
    }

    pub fn clone_runtime(&self) -> Arc<Runtime> {
        self.cv.clone_runtime()
    }

    pub async fn free(&self, path: &Path, recursive: bool) -> FsResult<FreeResult> {
        let fut = async {
            let mount = if self.enable_unified {
                self.get_mount(path, RpcCode::Free)
                    .await?
                    .map(|(_, mount)| mount.info.clone())
            } else {
                // Cache-only commands still need the master's hierarchical mount
                // lookup, but must not initialize or access a UFS client.
                self.get_mount_info(path).await?
            };

            match mount {
                None => err_box!(
                    "the current path is not mounted to ufs, so the `free` command cannot be executed."
                ),
                // Cache mode: drop Curvine metadata and blocks via cv.delete.
                // UFS is untouched; the returned DeleteResult is converted to
                // FreeResult so the CLI can report inode/byte stats.
                Some(mount) if mount.is_cache_mode() => {
                    self.free_cache_mode(path, &mount, recursive).await
                }
                Some(_) => self.cv.free(path, recursive).await,
            }
        };
        self.track("Free", path.path(), "", fut).await
    }

    async fn free_cache_mode(
        &self,
        path: &Path,
        mount: &MountInfo,
        recursive: bool,
    ) -> FsResult<FreeResult> {
        let mut total = FreeResult::default();

        if path.path() == mount.cv_path && recursive {
            for status in self.cv.list_status(path).await? {
                let child = Path::from_str(status.path)?;
                match self.cv.delete_with_opts(&child, true, true).await {
                    Ok(res) => {
                        let res: FreeResult = res.into();
                        total.inodes += res.inodes;
                        total.bytes += res.bytes;
                    }
                    Err(FsError::FileNotFound(_)) => {}
                    Err(e) => {
                        return Err(e);
                    }
                }
            }
        } else {
            total = self
                .cv
                .delete_with_opts(path, recursive, true)
                .await?
                .into();
        }

        Ok(total)
    }

    pub async fn symlink(&self, target: &str, link: &Path, force: bool) -> FsResult<()> {
        let fut = async {
            match self.get_mount_checked(link, RpcCode::Symlink).await? {
                None => self.cv.symlink(target, link, force).await,
                Some(_) => err_ext!(FsError::unsupported("symlink")),
            }
        };
        self.track("Symlink", target, link.path(), fut).await
    }

    pub async fn symlink_with_owner_group(
        &self,
        target: &str,
        link: &Path,
        force: bool,
        owner: Option<String>,
        group: Option<String>,
    ) -> FsResult<()> {
        let fut = async {
            match self.get_mount_checked(link, RpcCode::Symlink).await? {
                None => {
                    self.cv
                        .symlink_with_owner_group(target, link, force, owner, group)
                        .await
                }
                Some(_) => err_ext!(FsError::unsupported("symlink")),
            }
        };
        self.track("Symlink", target, link.path(), fut).await
    }

    pub async fn create_special_node(
        &self,
        path: &Path,
        opts: CreateFileOpts,
    ) -> FsResult<FileStatus> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::CreateFile).await? {
                None => self.cv.create_special_node(path, opts).await,
                Some(_) => err_ext!(FsError::unsupported("mknod")),
            }
        };
        self.track("CreateSpecialNode", "", path.path(), fut).await
    }

    pub async fn link(&self, src_path: &Path, dst_path: &Path) -> FsResult<()> {
        let fut = async {
            let _ = self.get_mount_checked(dst_path, RpcCode::Link).await?;
            match self.get_mount_checked(src_path, RpcCode::Link).await? {
                None => self.cv.link(src_path, dst_path).await,
                Some(_) => err_ext!(FsError::unsupported("link")),
            }
        };
        self.track("Link", src_path.path(), dst_path.path(), fut)
            .await
    }

    pub async fn resize(&self, path: &Path, opts: FileAllocOpts) -> FsResult<()> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ResizeFile).await? {
                None => self.cv.resize(path, opts).await,
                Some(_) => err_ext!(FsError::unsupported("resize")),
            }
        };
        self.track("Resize", path.path(), "", fut).await
    }

    async fn check_cache_validity(
        &self,
        cv_status: &FileStatus,
        ufs_path: &Path,
        mount: &MountValue,
    ) -> FsResult<CacheValidity> {
        if mount.info.read_verify_ufs {
            let ufs_status = mount.ufs()?.get_status(ufs_path).await?;
            if cv_status.cv_valid(Some(&ufs_status)) {
                Ok(CacheValidity::Valid)
            } else {
                Ok(CacheValidity::Invalid(Some(ufs_status)))
            }
        } else if cv_status.cv_valid(None) {
            Ok(CacheValidity::Valid)
        } else {
            Ok(CacheValidity::Invalid(None))
        }
    }

    async fn open_after_cache_miss(
        &self,
        path: &Path,
        ufs_path: &Path,
        mount: &MountValue,
        reason: &'static str,
    ) -> FsResult<UnifiedReader> {
        if !self.enable_read_ufs {
            return err_ext!(FsError::unsupported_ufs_read(path.path()));
        }
        debug!("read from ufs, ufs path {}, cv path: {}", ufs_path, path);
        let ufs = mount.ufs()?;
        // Count an attempted open even when it fails, independently of bytes read.
        self.metrics.ufs_fallback.with_label_values(&[reason]).inc();
        let reader = ufs.open(ufs_path).await?;
        Ok(reader.with_ufs_source(UfsReadSource::Foreground))
    }

    async fn get_cv_reader(
        &self,
        cv_path: &Path,
        ufs_path: &Path,
        mount: &MountValue,
    ) -> FsResult<CacheLookup> {
        let mut blocks = match self.cv.get_block_locations(cv_path).await {
            Ok(blocks) => blocks,
            Err(e) => {
                let reason = match e {
                    FsError::FileNotFound(_) => "cache_miss",
                    FsError::Expired(_) => "cache_invalid",
                    _ => {
                        error!("failed to get block locations for {}: {}", cv_path, e);
                        "metadata_error"
                    }
                };
                return Ok(CacheLookup::Miss(reason));
            }
        };

        if mount.info.is_fs_mode() {
            if blocks.cv_exists() {
                let cv_reader = FsReader::new(cv_path.clone(), self.cv.fs_context(), blocks)?;
                Ok(CacheLookup::Hit(FallbackFsReader::new(
                    cv_reader,
                    ufs_path.clone(),
                    mount.ufs()?,
                    mount.info.is_fs_mode(),
                )))
            } else if blocks.ufs_exists() {
                Ok(CacheLookup::Miss("cache_miss"))
            } else {
                err_box!("path {} data lost", cv_path)
            }
        } else {
            match self
                .check_cache_validity(&blocks.status, ufs_path, mount)
                .await?
            {
                CacheValidity::Valid => {
                    blocks.status.apply_ufs_fields();
                    let cv_reader = FsReader::new(cv_path.clone(), self.cv.fs_context(), blocks)?;
                    Ok(CacheLookup::Hit(FallbackFsReader::new(
                        cv_reader,
                        ufs_path.clone(),
                        mount.ufs()?,
                        mount.info.is_fs_mode(),
                    )))
                }
                CacheValidity::Invalid(_) => Ok(CacheLookup::Miss("cache_invalid")),
            }
        }
    }

    pub fn async_cache(&self, source_path: &Path) -> FsResult<()> {
        self.async_cache_at_mount(source_path, None)
    }

    fn async_cache_at_mount(
        &self,
        source_path: &Path,
        observed: Option<Arc<MountValue>>,
    ) -> FsResult<()> {
        let source_path = match observed.as_ref() {
            Some(mount) if !source_path.is_cv() => mount.get_cv_path(source_path)?.clone_uri(),
            _ => source_path.clone_uri(),
        };
        let pending_permit = match self.async_cache_pending.try_admit(source_path.clone()) {
            AsyncCacheAdmission::Accepted(pending) => pending,
            AsyncCacheAdmission::AlreadyPending => {
                self.metrics
                    .async_cache_admission_skipped
                    .with_label_values(&["already_pending"])
                    .inc();
                debug!("async cache request already pending for {}", source_path);
                return Ok(());
            }
            AsyncCacheAdmission::Overloaded => {
                self.metrics
                    .async_cache_admission_skipped
                    .with_label_values(&["overloaded"])
                    .inc();
                debug!(
                    "skip async cache request for {} because the client pending queue is full, capacity={}",
                    source_path, self.async_cache_pending.capacity
                );
                return Ok(());
            }
        };
        if let Some(sender) = &self.batch_hints {
            if sender
                .try_send(auto_cache_batch::Hint::new(pending_permit, observed))
                .is_err()
            {
                self.metrics
                    .async_cache_admission_skipped
                    .with_label_values(&["overloaded"])
                    .inc();
            }
            return Ok(());
        }
        let fs = self.clone();
        let log = self.audit_logging_enabled;
        let metrics = self.metrics;
        self.fs_context().rt().spawn(async move {
            let _pending_permit = pending_permit;
            let _submit_permit = match fs
                .async_cache_pending
                .submit_slots
                .clone()
                .acquire_owned()
                .await
            {
                Ok(permit) => permit,
                Err(err) => {
                    warn!("async cache submit limiter closed unexpectedly: {}", err);
                    return;
                }
            };
            let time = TimeSpent::new();
            let res = fs.submit_async_cache(&source_path).await;

            let used_us = time.used_us();
            let metric_name = res
                .as_ref()
                .map(|(cmd, _, _)| cmd.as_str())
                .unwrap_or("SubmitCacheJob");
            metrics
                .metadata_operation_duration
                .with_label_values(&[metric_name])
                .observe(used_us as f64);

            match res {
                Err(e) => warn!("submit async cache error for {}: {}", source_path, e),
                Ok((cmd, job_id, target_path)) => {
                    if log {
                        info!(
                            target: "audit",
                            "cmd={} ok={} src={} dst={} usedUs={}",
                            cmd,
                            true,
                            source_path,
                            target_path,
                           used_us
                        );
                    }
                    debug!("submitted async cache job {} for {}", job_id, source_path);
                }
            }
        });

        Ok(())
    }

    async fn submit_async_cache(&self, source_path: &str) -> FsResult<(String, String, String)> {
        let client = TransferClient::with_context(self.fs_context())?;
        let command = self
            .cache_transfer_command(&Path::from_str(source_path)?)
            .await?;
        let target_path = command.target_path.clone();
        let rep = match submit_transfer_with_backoff(&client, command).await {
            Ok(rep) => rep,
            // A concurrent load of the same object (another alias or the
            // source mount) already warms it; this async request is satisfied.
            Err(FsError::TransferAlreadyRunning(_)) => {
                return Ok(("SubmitTransfer".to_string(), String::new(), target_path));
            }
            Err(err) => return Err(err),
        };
        Ok(("SubmitTransfer".to_string(), rep.job_id, target_path))
    }

    /// Builds the cache-mode transfer command that populates `requested_path`'s
    /// Curvine copy from its UFS backing object (UFS -> Curvine).
    ///
    /// `requested_path` may name either side; the command always carries both.
    /// Cache mode treats the UFS object as authoritative, so it must exist
    /// before anything is submitted.
    ///
    /// Only the cache-mode paths build transfers this way. FsMode write-back is
    /// Curvine -> UFS and belongs to the master's journal replay, so
    /// [`Self::wait_job_complete`] never submits a transfer for an fs_mode path.
    async fn cache_transfer_command(&self, requested_path: &Path) -> FsResult<TransferCommand> {
        let mount = self
            .mount_cache
            .get_mount(self, requested_path)
            .await?
            .ok_or_else(|| FsError::common(format!("{} is not mounted", requested_path)))?;
        let (cv_path, ufs_path) = if requested_path.is_cv() {
            (requested_path.clone(), mount.get_ufs_path(requested_path)?)
        } else {
            (mount.get_cv_path(requested_path)?, requested_path.clone())
        };
        // A view and its source must submit the same transfer job key
        // (kind:source:target); the target is the canonical source path. The
        // command carries the policy of the mount that was actually addressed
        // (a view), so the shared job still creates the inode with the
        // caller's ttl/replicas/block size. Two views of one object share the
        // first job's policy; a later submit with a different policy dedups
        // onto it (one inode has one policy).
        let cv_path = self.mount_cache.canonical_cv_path(&cv_path)?;
        // Resolving the UFS handler fails for a mount without usable UFS
        // backing, and the UFS object itself has to be there already.
        mount.ufs()?.get_status(&ufs_path).await?;

        // Normalize the Curvine side: `cv://authority/path` and `/path` are
        // one job key, and the server normalizes the target but not the id.
        let cv_target = cv_path.path();
        let mut command = TransferCommand {
            kind: TransferKind::Load,
            source_path: ufs_path.clone_uri(),
            target_path: cv_target.to_string(),
            client_request_id: TransferCommand::default_client_request_id(
                TransferKind::Load,
                ufs_path.clone_uri(),
                cv_target,
            ),
            submitter: "curvine-client".to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: Vec::new(),
        };
        // Only a view overrides policy. An ordinary mount's command keeps the
        // pre-upgrade shape so a persisted request id still dedups (and the
        // planner reads that mount's policy directly).
        if mount.info.bind_of.is_some() {
            command.apply_mount_policy(&mount.info);
        }
        Ok(command)
    }

    /// Waits until `path`'s data has reached the far side of its mount.
    ///
    /// The behaviour follows the mount's write type:
    ///
    /// - `CacheMode` submits the UFS -> Curvine load built by
    ///   [`Self::cache_transfer_command`] and waits for that transfer job.
    /// - `FsMode` submits nothing. FsMode write-back is passive: the master's
    ///   journal replay exports Curvine -> UFS on its own, and a client export
    ///   for the same path would collide with it — the transfer store dedups on
    ///   `job_key` (`kind:source:target`), so while the journal's export is still
    ///   running the client's is rejected as `TransferAlreadyRunning`. Instead
    ///   this polls the Curvine inode against the live UFS object until
    ///   [`FileStatus::ufs_valid`] holds, i.e. until the exporter has stamped the
    ///   UFS snapshot (`ufs_mtime`, `len`) that the object actually carries.
    ///
    /// In both modes an unmounted path, or a mount without usable UFS backing,
    /// fails before anything is submitted or awaited.
    pub async fn wait_job_complete(&self, path: &Path, fail_if_not_found: bool) -> FsResult<()> {
        let mount = self
            .mount_cache
            .get_mount(self, path)
            .await?
            .ok_or_else(|| FsError::common(format!("{} is not mounted", path)))?;

        if mount.info.is_fs_mode() {
            let (cv_path, ufs_path) = if path.is_cv() {
                (path.clone(), mount.get_ufs_path(path)?)
            } else {
                (mount.get_cv_path(path)?, path.clone())
            };
            let ufs = mount.ufs()?;
            return self
                .wait_ufs_write_back(
                    &cv_path,
                    &ufs_path,
                    &ufs,
                    &self.cv.conf().client,
                    fail_if_not_found,
                )
                .await;
        }

        let command = self.cache_transfer_command(path).await?;
        let client = TransferClient::with_context(self.fs_context())?;
        let job = match submit_transfer_with_backoff(&client, command).await {
            Ok(job) => job,
            // Another alias (or the source mount) is loading the same object
            // with its own policy. Join it by waiting for the inode to become
            // a valid cache copy instead of failing.
            Err(FsError::TransferAlreadyRunning(_)) => {
                return self.wait_cache_inode_loaded(path, fail_if_not_found).await;
            }
            Err(err) => return Err(err),
        };
        wait_transfer_complete(
            &client,
            &job.job_id,
            &self.cv.conf().client,
            fail_if_not_found,
        )
        .await
    }

    /// Polls until `path`'s Curvine inode is a complete, valid cache copy.
    /// Used when another transfer (a different alias of the same object)
    /// already owns the load, so this client cannot wait on its own job id.
    async fn wait_cache_inode_loaded(&self, path: &Path, fail_if_not_found: bool) -> FsResult<()> {
        let mount = self
            .mount_cache
            .get_mount(self, path)
            .await?
            .ok_or_else(|| FsError::common(format!("{} is not mounted", path)))?;
        let cv_path = if path.is_cv() {
            path.clone()
        } else {
            mount.get_cv_path(path)?
        };
        let cv_path = self.mount_cache.canonical_cv_path(&cv_path)?;
        let client_conf = &self.cv.conf().client;
        let timeout = Duration::from_millis(client_conf.max_sync_wait_timeout_ms);
        let mut ticks = 0_u64;
        let mut last_err: Option<FsError> = None;
        let wait = async {
            loop {
                match self.cv.get_status(&cv_path).await {
                    Ok(status) if status.is_complete() && status.cv_valid(None) => return Ok(()),
                    Ok(_) => {}
                    Err(err) if is_not_found(&err) && fail_if_not_found => return Err(err),
                    Err(err) => last_err = Some(err),
                }
                ticks += 1;
                let sleep_ms = client_conf
                    .sync_check_interval_max_ms
                    .min(client_conf.sync_check_interval_min_ms.saturating_mul(ticks));
                time::sleep(Duration::from_millis(sleep_ms)).await;
            }
        };
        match time::timeout(timeout, wait).await {
            Ok(res) => res,
            Err(_) => {
                let reason = match &last_err {
                    Some(err) => format!(", last error: {}", err),
                    None => String::new(),
                };
                err_box!(
                    "timed out after {} ms waiting for another load of {} to finish{}",
                    timeout.as_millis(),
                    path.path(),
                    reason
                )
            }
        }
    }

    /// Polls until the fs_mode write-back of `cv_path` is visible in `ufs_path`.
    ///
    /// No transfer is submitted here: the master's journal replay owns the
    /// export, this only observes it landing. The interval grows from
    /// `sync_check_interval_min_ms` to `sync_check_interval_max_ms` and the whole
    /// wait is bounded by `max_sync_wait_timeout_ms`.
    ///
    /// A missing Curvine inode is not a transient state when
    /// `fail_if_not_found` is set: nothing will ever land, so the wait fails fast
    /// instead of burning the whole timeout. Unset, a missing inode is polled
    /// like any other not-yet-visible state, matching the cache-mode path.
    async fn wait_ufs_write_back(
        &self,
        cv_path: &Path,
        ufs_path: &Path,
        ufs: &UfsFileSystem,
        client_conf: &curvine_config::ClientConf,
        fail_if_not_found: bool,
    ) -> FsResult<()> {
        let timeout = Duration::from_millis(client_conf.max_sync_wait_timeout_ms);
        let elapsed = TimeSpent::new();
        let mut ticks = 0_u64;
        // A freshly written file has no UFS object yet, so status lookups fail
        // for a while; keep the last failure for the timeout message.
        let mut last_err: Option<FsError> = None;

        let wait = async {
            loop {
                // The Curvine status is fetched separately from the UFS one so
                // a vanished inode can be told apart from a UFS object that has
                // not appeared yet.
                match self.cv.get_status(cv_path).await {
                    Ok(cv_status) => match ufs.get_status(ufs_path).await {
                        Ok(ufs_status) => {
                            if cv_status.ufs_valid(&ufs_status) {
                                return Ok(());
                            }
                            last_err = None;
                        }
                        Err(err) => last_err = Some(err),
                    },
                    Err(err) if fail_if_not_found && is_not_found(&err) => return Err(err),
                    Err(err) => last_err = Some(err),
                }

                ticks += 1;
                let sleep_ms = client_conf
                    .sync_check_interval_max_ms
                    .min(client_conf.sync_check_interval_min_ms.saturating_mul(ticks));
                time::sleep(Duration::from_millis(sleep_ms)).await;

                if ticks.is_multiple_of(u64::from(client_conf.sync_check_log_tick)) {
                    info!(
                        "waiting for the fs_mode UFS write-back of {} to land, elapsed: {} ms",
                        cv_path.path(),
                        elapsed.used_ms()
                    );
                }
            }
        };

        match time::timeout(timeout, wait).await {
            Ok(res) => res,
            Err(_) => {
                let reason = match &last_err {
                    Some(err) => format!(", last error: {}", err),
                    None => ", UFS object still inconsistent with the Curvine inode".to_string(),
                };
                err_box!(
                    "timed out after {} ms waiting for the fs_mode UFS write-back of {} to {}{}",
                    timeout.as_millis(),
                    cv_path.path(),
                    ufs_path.path(),
                    reason
                )
            }
        }
    }

    pub async fn cleanup(&self) {
        self.cv.cleanup().await
    }

    pub fn disable_unified(&mut self) {
        self.enable_unified = false
    }

    pub async fn copy_ufs_file(
        &self,
        path: &Path,
        mnt: &MountValue,
        opts: CreateFileOpts,
        cv_len: i64,
    ) -> FsResult<()> {
        let opts = mnt.info.merge_create_opts(opts);
        let ufs_path = mnt.get_ufs_path(path)?;
        let mut reader = mnt.ufs()?.open(&ufs_path).await?;
        if reader.len() != cv_len {
            return err_box!(
                "file length mismatch: cv_path={:?}, ufs_path={:?}, ufs_len={}, cv_len={}",
                path,
                ufs_path,
                reader.len(),
                cv_len
            );
        }

        let flags = OpenFlags::new_create().set_overwrite(true);
        let mut writer = self.cv.open_with_opts(path, opts, flags).await?;

        loop {
            let data = reader.async_read(None).await?;
            if data.is_empty() {
                break;
            }
            writer.async_write(data).await?;
        }
        reader.complete().await?;
        writer.complete().await?;

        Ok(())
    }

    pub async fn open_for_write(&self, path: &Path) -> FsResult<UnifiedWriter> {
        let opts = self.cv().create_opts_builder().create_parent(true).build();
        let flags = OpenFlags::new_write_only().set_create(true);
        self.open_with_opts(path, opts, flags).await
    }

    // The open path is boxed: in debug builds every nested async layer keeps
    // its own copy of the inner future on the stack, and FUSE request tasks
    // run on 2 MiB worker stacks.
    pub fn open_with_opts<'a>(
        &'a self,
        path: &'a Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<UnifiedWriter>> + 'a {
        Box::pin(self.open_with_opts0(path, opts, flags, true))
    }

    /// `open_with_opts` without first-block pre-allocation on the Curvine
    /// side, for a caller that completes the file without writing.
    pub fn open_without_first_block<'a>(
        &'a self,
        path: &'a Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<UnifiedWriter>> + 'a {
        Box::pin(self.open_with_opts0(path, opts, flags, false))
    }

    async fn delete_cv_cache_best_effort(&self, path: &Path) {
        if let Err(e) = self.cv.delete_with_opts(path, false, true).await {
            if !matches!(e, FsError::FileNotFound(_)) {
                warn!("failed to delete cache for {}: {}", path, e);
            }
        }
    }

    async fn open_cv_writer(
        &self,
        path: &Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
        alloc_first_block: bool,
    ) -> FsResult<FsWriter> {
        if alloc_first_block {
            self.cv.open_with_opts(path, opts, flags).await
        } else {
            self.cv.open_without_first_block(path, opts, flags).await
        }
    }

    async fn open_with_opts0(
        &self,
        path: &Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
        alloc_first_block: bool,
    ) -> FsResult<UnifiedWriter> {
        let time = TimeSpent::new();
        let mut write_path = path.path().to_owned();

        let fut = async {
            let rpc_code = if flags.read_only() && !flags.create() {
                RpcCode::OpenFile
            } else {
                RpcCode::CreateFile
            };
            match self.get_mount(path, rpc_code).await? {
                None => {
                    let writer = self
                        .open_cv_writer(path, opts, flags, alloc_first_block)
                        .await?;
                    Ok(UnifiedWriter::Cv(writer))
                }

                Some((_, mount)) if mount.info.is_fs_mode() => {
                    let opts = mount.info.merge_create_opts(opts);
                    let mut writer = self
                        .open_cv_writer(path, opts.clone(), flags, alloc_first_block)
                        .await?;
                    if writer.file_blocks().data_exists() || flags.overwrite() {
                        Ok(UnifiedWriter::Cv(writer))
                    } else {
                        writer.complete().await?;

                        info!(
                            "copying data from UFS to CV, path={}, len={}",
                            path,
                            writer.status().len
                        );
                        self.copy_ufs_file(path, &mount, opts.clone(), writer.status().len)
                            .await?;

                        let writer = self.cv.open_with_opts(path, opts, flags).await?;
                        Ok(UnifiedWriter::Cv(writer))
                    }
                }

                Some((ufs_path, mount)) => {
                    write_path = ufs_path.full_path().to_owned();
                    let ufs = mount.ufs()?;
                    if flags.append() {
                        let writer = ufs.append(&ufs_path).await?;
                        self.delete_cv_cache_best_effort(path).await;
                        Ok(writer)
                    } else {
                        let writer = ufs.create(&ufs_path, flags.overwrite()).await?;

                        if mount.info.write_cache_enabled() {
                            let mirror_opts = mount.info.merge_create_opts(opts);
                            match WriteCacheWriter::new(
                                writer,
                                self.cv.clone(),
                                ufs,
                                path.clone(),
                                ufs_path.clone(),
                                mirror_opts,
                            )
                            .await
                            {
                                Ok(writer) => Ok(UnifiedWriter::WriteCache(Box::new(writer))),
                                Err((writer, e)) => {
                                    warn!(
                                        "failed to open write cache mirror for cv_path={}, ufs_path={}: {}",
                                        path, ufs_path, e
                                    );
                                    self.delete_cv_cache_best_effort(path).await;
                                    Ok(writer)
                                }
                            }
                        } else {
                            self.delete_cv_cache_best_effort(path).await;
                            Ok(writer)
                        }
                    }
                }
            }
        };

        let res = fut.await;

        let used_us = time.used_us();
        self.op_metric("Open", used_us);

        let cmd = format!("Open:{}", flags.access_mark());
        self.audit(&cmd, &write_path, "", res, used_us)
    }

    pub async fn mkdir_with_opts(
        &self,
        path: &Path,
        opts: MkdirOpts,
    ) -> FsResult<Option<FileStatus>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::Mkdir).await? {
                None => Ok(Some(self.cv.mkdir_with_opts(path, opts).await?)),

                Some((ufs_path, mount)) => {
                    let flag = mount.ufs()?.mkdir(&ufs_path, opts.create_parent).await?;
                    if !flag {
                        err_ext!(FsError::file_exists(ufs_path.path()))
                    } else {
                        Ok(None)
                    }
                }
            }
        };
        self.track("Mkdir", path.path(), "", fut).await
    }

    pub async fn fuse_set_attr(
        &self,
        path: &Path,
        opts: SetAttrOpts,
    ) -> FsResult<Option<FileStatus>> {
        let fut = async {
            // An fs_mode mount root reaches the master through the `None` arm below, because
            // `get_mount_checked` only tracks cache-mode mounts. It is a mount point all the
            // same, so its status is reported the same way: without the shared inode id.
            let fs_mode_root =
                self.get_mount(path, RpcCode::SetAttr)
                    .await?
                    .is_some_and(|(_, mount)| {
                        mount.info.is_fs_mode() && Self::is_mount_root(path, &mount.info)
                    });
            match self.get_mount_checked(path, RpcCode::SetAttr).await? {
                None => {
                    let status = self.cv.set_attr(path, opts).await?;
                    Ok(Some(if fs_mode_root {
                        Self::mount_root_status(status)
                    } else {
                        status
                    }))
                }

                // The root of a mount is a directory the mount itself describes, so its mode
                // and owner belong to the master: chmod/chown on a mount point changes the
                // inode the mount aliases (for a bind view, the source directory), exactly as
                // a bind mount of a local directory does.
                Some((_, mount)) if Self::is_mount_root(path, &mount.info) => {
                    let status = self.cv.set_attr(path, opts).await?;
                    Ok(Some(Self::mount_root_status(status)))
                }

                // An entry under a mount carries the UFS object's attributes; Curvine does not
                // own them.
                Some(_) => Ok(None),
            }
        };
        self.track("SetAttr", path.path(), "", fut).await
    }

    pub async fn get_lock(&self, path: &Path, lock: FileLock) -> FsResult<Option<FileLock>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::GetLock).await? {
                None => self.cv.get_lock(path, lock).await,
                Some(_) => err_ext!(FsError::unsupported("get_lock")),
            }
        };
        self.track("GetLock", path.path(), "", fut).await
    }

    pub async fn set_lock(&self, path: &Path, lock: FileLock) -> FsResult<Option<FileLock>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::SetLock).await? {
                None => self.cv.set_lock(path, lock).await,
                Some(_) => err_ext!(FsError::unsupported("set_lock")),
            }
        };
        self.track("SetLock", path.path(), "", fut).await
    }

    /// Opens an existing file for append. Unlike `FileSystem::append`, which
    /// creates a missing file, a missing Curvine path fails with
    /// `FileNotFound`, as Hadoop's `FileSystem.append` requires.
    pub async fn append_existing(&self, path: &Path) -> FsResult<UnifiedWriter> {
        let opts = self.cv.create_opts_builder().build();
        self.open_with_opts(path, opts, OpenFlags::new_append())
            .await
    }

    pub async fn rename_with_flags(
        &self,
        src: &Path,
        dst: &Path,
        flags: RenameFlags,
    ) -> FsResult<bool> {
        let fut = async {
            let dst_mount = self.get_mount_checked(dst, RpcCode::Rename).await?;
            match self.get_mount_checked(src, RpcCode::Rename).await? {
                None => self.cv.rename_with_flags(src, dst, flags).await,
                Some((src_ufs, mount)) => {
                    if !flags.is_empty() {
                        return err_ext!(FsError::unsupported(
                            "rename flags through unified mount"
                        ));
                    }
                    let Some((dst_ufs, dst_mount)) = dst_mount else {
                        // Different filesystem (a plain Curvine path): EXDEV,
                        // so `mv` falls back to copy+remove.
                        return err_ext!(FsError::cross_device(
                            "rename to a path outside its unified mount"
                        ));
                    };
                    // A bind view and its source share the inode tree: renaming
                    // between the two names is a no-op, not a UFS move. Compare
                    // the canonical source mounts first: independent mounts may
                    // expose the same object and must stay cross-device.
                    let src_source_id = mount.info.bind_of.unwrap_or(mount.info.mount_id);
                    let dst_source_id = dst_mount.info.bind_of.unwrap_or(dst_mount.info.mount_id);
                    if src_source_id != dst_source_id {
                        return err_ext!(FsError::cross_device("rename across unified mounts"));
                    }
                    // Same filesystem: a real rename is only a no-op when both
                    // names resolve to the same inode (view/source aliases).
                    let src_canonical = self.mount_cache.canonical_cv_path(src)?;
                    let dst_canonical = self.mount_cache.canonical_cv_path(dst)?;
                    if src_canonical == dst_canonical {
                        return Ok(true);
                    }
                    let res = mount.ufs()?.rename(&src_ufs, &dst_ufs).await?;

                    // The cv entry only mirrors ufs data here; purge it instead
                    // of leaving an orphan in the recycle bin.
                    if let Err(e) = self.cv.delete_with_opts(src, true, true).await {
                        if !matches!(e, FsError::FileNotFound(_)) {
                            warn!("failed to delete cache for {}: {}", src, e);
                        }
                    }

                    Ok(res)
                }
            }
        };
        self.track("Rename", src.path(), dst.path(), fut).await
    }

    pub async fn delete_with_opts(
        &self,
        path: &Path,
        recursive: bool,
        skip_trash: bool,
    ) -> FsResult<DeleteResult> {
        self.delete_mode(path, recursive, skip_trash, false).await
    }

    /// Deletes without waiting for the master to reclaim the entry: it is staged
    /// under `/.Trash/.pending` and purged in the background, so the returned
    /// counts are zero.
    ///
    /// Only Curvine paths can be staged. A path under a mount is still deleted
    /// synchronously, because the caller (or the FUSE request) already deleted
    /// the backing UFS object and there is nothing left to restore.
    pub async fn delete_async(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        self.delete_mode(path, recursive, false, true).await
    }

    async fn delete_mode(
        &self,
        path: &Path,
        recursive: bool,
        skip_trash: bool,
        async_delete: bool,
    ) -> FsResult<DeleteResult> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::Delete).await? {
                None if async_delete && !skip_trash => self.cv.delete_async(path, recursive).await,
                None => self.cv.delete_with_opts(path, recursive, skip_trash).await,
                Some((ufs_path, mount)) => {
                    if path.path() == mount.info.cv_path {
                        return err_box!(
                            "cannot delete mount point root: cv_path={}, ufs_path={}",
                            mount.info.cv_path,
                            mount.info.ufs_path
                        );
                    }

                    let mut delete_res = mount.ufs()?.delete(&ufs_path, recursive).await?;

                    // delete cache; cached copies are internal state, never
                    // user data, so they are always purged permanently.
                    match self.cv.delete_with_opts(path, recursive, true).await {
                        Ok(res) => {
                            delete_res.inodes += res.inodes;
                            delete_res.bytes += res.bytes;
                        }
                        Err(FsError::FileNotFound(_)) => {}
                        Err(e) => {
                            warn!("failed to delete cache for {}: {}", path, e);
                        }
                    }

                    Ok(delete_res)
                }
            }
        };
        self.track("Delete", path.path(), "", fut).await
    }

    pub async fn list_trash_page(
        &self,
        page_token: Option<String>,
        page_size: Option<u32>,
    ) -> FsResult<(Vec<TrashEntry>, Option<String>)> {
        self.cv.list_trash_page(page_token, page_size).await
    }

    pub async fn list_trash(&self) -> FsResult<Vec<TrashEntry>> {
        self.cv.list_trash().await
    }

    pub async fn restore_trash(
        &self,
        path: &Path,
        dst: Option<&Path>,
        overwrite: bool,
    ) -> FsResult<RestoreTrashResult> {
        let fut = async {
            // The master also checks the destination it resolves for a default
            // restore; an explicit destination can be rejected before the RPC.
            if let Some(dst) = dst {
                let mount = self.get_mount(dst, RpcCode::Rename).await?;
                ensure_restore_dst_supported(dst, mount.as_ref().map(|(_, mount)| mount.as_ref()))?;
            }
            self.cv.restore_trash(path, dst, overwrite).await
        };
        self.track(
            "RestoreTrash",
            path.path(),
            dst.map(|dst| dst.path()).unwrap_or(""),
            fut,
        )
        .await
    }

    pub async fn empty_trash(&self) -> FsResult<DeleteResult> {
        self.cv.empty_trash().await
    }

    /// Empties the recycle bin by staging the entries for the background purger
    /// and returns `(accepted, reclaimed)`, where reclamation usually reports
    /// zeros because the purge has not run yet.
    pub async fn empty_trash_async(&self) -> FsResult<(u64, DeleteResult)> {
        self.cv.empty_trash_async().await
    }
}

// Cache-mode mounts keep UFS as the source of truth, so a CV-only entry
// restored below one would have no backing object and unified reads would
// reject it.
fn ensure_restore_dst_supported(dst: &Path, mount: Option<&MountValue>) -> FsResult<()> {
    match mount {
        Some(mount) if mount.info.is_cache_mode() => err_ext!(FsError::unsupported(format!(
            "restore trash into cache_mode mount: {}",
            dst.path()
        ))),
        _ => Ok(()),
    }
}

async fn submit_transfer_with_backoff(
    client: &TransferClient,
    command: TransferCommand,
) -> FsResult<curvine_proto::SubmitTransferResponse> {
    let mut attempt = 0usize;
    loop {
        match client.submit(command.clone()).await {
            Ok(response) => return Ok(response),
            Err(err)
                if attempt + 1 < TRANSFER_SUBMIT_MAX_ATTEMPTS
                    && retryable_transfer_submit_error(&err) =>
            {
                attempt += 1;
                let delay_ms = 200_u64.saturating_mul(1_u64 << (attempt - 1));
                warn!(
                    "retry transfer submit for {} after retryable error (attempt {}/{}): {}",
                    command.source_path,
                    attempt + 1,
                    TRANSFER_SUBMIT_MAX_ATTEMPTS,
                    err
                );
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Whether `err` means the source is gone rather than merely not visible yet:
/// the master reports a deleted inode as `FileNotFound` and an expired one as
/// `Expired`.
fn is_not_found(err: &FsError) -> bool {
    matches!(err, FsError::FileNotFound(_) | FsError::Expired(_))
}

fn retryable_transfer_submit_error(err: &FsError) -> bool {
    match err {
        FsError::IO(_)
        | FsError::Pipeline(_)
        | FsError::Timeout(_)
        | FsError::TransferOverloaded(_)
        | FsError::TransferStoreUnavailable(_) => true,
        FsError::Common(inner) => {
            let message = inner.to_string();
            message.contains("TransferQueueFull")
                || message.contains("TransferOverloaded")
                || message.contains("TransferStoreUnavailable")
                || message.contains("sqlite transfer store error:")
                || message.contains("mysql transfer store error:")
        }
        _ => false,
    }
}

async fn wait_transfer_complete(
    client: &TransferClient,
    job_id: &str,
    client_conf: &curvine_config::ClientConf,
    fail_if_not_found: bool,
) -> FsResult<()> {
    time::timeout(
        Duration::from_millis(client_conf.max_sync_wait_timeout_ms),
        wait_transfer_complete0(client, job_id, client_conf, fail_if_not_found),
    )
    .await?
}

async fn wait_transfer_complete0(
    client: &TransferClient,
    job_id: &str,
    client_conf: &curvine_config::ClientConf,
    fail_if_not_found: bool,
) -> FsResult<()> {
    let mut ticks = 0_u64;
    let elapsed = TimeSpent::new();

    loop {
        // Poll the job summary only: the waiter never reads task rows, and
        // enumerating them on every tick costs the active master a store scan.
        let status = match client.status_summary(job_id).await {
            Ok(status) => status,
            Err(FsError::JobNotFound(_)) if !fail_if_not_found => {
                time::sleep(Duration::from_millis(
                    client_conf.sync_check_interval_min_ms,
                ))
                .await;
                continue;
            }
            Err(err) => return Err(err),
        };
        let state = TransferState::from(status.state);
        match state {
            TransferState::Completed => return Ok(()),
            TransferState::Failed | TransferState::Canceled | TransferState::PartialSuccess => {
                return err_box!(
                    "transfer {} {:?}: {}",
                    status.job_id,
                    state,
                    status.progress.message
                )
            }
            TransferState::Pending
            | TransferState::Planning
            | TransferState::Dispatching
            | TransferState::Running
            | TransferState::Canceling => {
                ticks += 1;
                let sleep_ms = client_conf
                    .sync_check_interval_max_ms
                    .min(client_conf.sync_check_interval_min_ms.saturating_mul(ticks));
                time::sleep(Duration::from_millis(sleep_ms)).await;

                if ticks.is_multiple_of(u64::from(client_conf.sync_check_log_tick)) {
                    info!(
                        "waiting for transfer {} to complete, elapsed: {} ms, loaded_size={}, total_size={}",
                        status.job_id,
                        elapsed.used_ms(),
                        status.progress.loaded_size,
                        status.progress.total_size
                    );
                }
            }
        }
    }
}

impl FileSystem<UnifiedWriter, UnifiedReader> for UnifiedFileSystem {
    fn fs_kind(&self) -> FsKind {
        FsKind::Cv
    }

    async fn mkdir(&self, path: &Path, create_parent: bool) -> FsResult<bool> {
        let opts = MkdirOptsBuilder::with_conf(&self.cv.conf().client)
            .create_parent(create_parent)
            .build();
        match self.mkdir_with_opts(path, opts).await {
            Ok(_) => Ok(true),
            Err(FsError::FileAlreadyExists(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn create(&self, path: &Path, overwrite: bool) -> FsResult<UnifiedWriter> {
        let flags = OpenFlags::new_write_only()
            .set_create(true)
            .set_overwrite(overwrite);
        let opts = self.cv.create_opts_builder().create_parent(true).build();
        self.open_with_opts(path, opts, flags).await
    }

    async fn append(&self, path: &Path) -> FsResult<UnifiedWriter> {
        let flags = OpenFlags::new_append().set_create(true);
        let opts = self.cv.create_opts_builder().build();
        self.open_with_opts(path, opts, flags).await
    }

    async fn exists(&self, path: &Path) -> FsResult<bool> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::Exists).await? {
                None => self.cv.exists(path).await,
                Some((ufs_path, mount)) => mount.ufs()?.exists(&ufs_path).await,
            }
        };
        self.track("Exists", path.path(), "", fut).await
    }

    async fn open(&self, path: &Path) -> FsResult<UnifiedReader> {
        let time = TimeSpent::new();
        let mut read_path = path.path().to_owned();

        let fut = async {
            let (ufs_path, mount) = match self.get_mount(path, RpcCode::OpenFile).await? {
                None => {
                    let reader = UnifiedReader::Cv(self.cv.open(path).await?);
                    return if reader.status().is_expired() {
                        err_ext!(FsError::file_expired(path.path()))
                    } else {
                        Ok(reader)
                    };
                }
                Some(v) => v,
            };

            match self.get_cv_reader(path, &ufs_path, &mount).await? {
                CacheLookup::Hit(reader) => {
                    debug!(
                        "read from Curvine(cache), ufs path {}, cv path: {}",
                        ufs_path, path
                    );

                    self.metrics
                        .mount_cache_hits
                        .with_label_values(&[mount.mount_id()])
                        .inc();

                    Ok(UnifiedReader::Fallback(reader))
                }
                CacheLookup::Miss(reason) => {
                    self.metrics
                        .mount_cache_misses
                        .with_label_values(&[mount.mount_id()])
                        .inc();

                    if mount.info.auto_cache() {
                        // Admission is per addressed cache target, even when multiple
                        // mounts read the same UFS object. Batch routing resolves the source.
                        if let Err(err) = self.async_cache_at_mount(path, Some(mount.clone())) {
                            warn!("skip async cache request for {}: {}", path, err);
                        }
                    }

                    read_path = ufs_path.full_path().to_owned();
                    self.open_after_cache_miss(path, &ufs_path, &mount, reason)
                        .await
                }
            }
        };

        let res = fut.await;

        let used_us = time.used_us();
        self.op_metric("Open", used_us);

        self.audit("Open:R", &read_path, "", res, used_us)
    }

    async fn rename(&self, src: &Path, dst: &Path) -> FsResult<bool> {
        self.rename_with_flags(src, dst, RenameFlags::empty()).await
    }

    async fn delete(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        let skip_trash = self.cv.conf().client.skip_trash;
        self.delete_with_opts(path, recursive, skip_trash).await
    }

    async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        let fut = async {
            match self.get_mount(path, RpcCode::FileStatus).await? {
                None => self.cv.get_status(path).await,

                Some((_, mnt)) if mnt.info.is_fs_mode() => match self.cv.get_status(path).await {
                    // An fs_mode mount root is an alias too: the master status carries the
                    // shared inode id, and reporting it would let the FUSE dcache merge the
                    // root and its bind views into one node. The children keep the master id
                    // (a hard link must stay one node); see issue #2904 for routing inside a
                    // view.
                    Ok(status) if Self::is_mount_root(path, &mnt.info) => {
                        Ok(Self::mount_root_status(status))
                    }
                    other => other,
                },

                Some((ufs_path, mnt)) => match self.cv.get_status(path).await {
                    // A mount point is a directory the mount describes, not cached data: the
                    // master holds its mode and owner (set through chmod/chown on the mount
                    // point), while the UFS status of an object store carries none. Reading the
                    // master here also keeps the views of one directory in agreement.
                    Ok(status) if Self::is_mount_root(path, &mnt.info) => {
                        Ok(Self::mount_root_status(status))
                    }

                    Ok(mut v) => match self.check_cache_validity(&v, &ufs_path, &mnt).await? {
                        CacheValidity::Valid => {
                            v.apply_ufs_fields();
                            Ok(v)
                        }
                        CacheValidity::Invalid(Some(ufs_status)) => Ok(ufs_status),
                        CacheValidity::Invalid(None) => mnt.ufs()?.get_status(&ufs_path).await,
                    },

                    Err(e) => {
                        if !matches!(e, FsError::FileNotFound(_) | FsError::Expired(_)) {
                            warn!("failed to get status file {}: {}", path, e);
                        };
                        mnt.ufs()?.get_status(&ufs_path).await
                    }
                },
            }
        };
        self.track("GetStatus", path.path(), "", fut).await
    }

    async fn list_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ListStatus).await? {
                None => self.cv.list_status(path).await,
                Some((ufs_path, mount)) => mount.ufs()?.list_status(&ufs_path).await,
            }
        };
        self.track("ListStatus", path.path(), "", fut).await
    }

    /// Expands a glob pattern into matching Curvine paths. As with
    /// [`FileSystem::list_status`], only a cache_mode mount reads UFS, and it
    /// does so literally (the unescaped name): a pattern under a mount is not
    /// expanded. An fs_mode mount lists the Curvine tree.
    async fn glob_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::GlobStatus).await? {
                None => self.cv.glob_status(path).await,
                Some((_, mount)) => {
                    let literal = Path::from_str(curvine_fs_api::glob::unescape_glob(path.path()))?;
                    let ufs_path = mount.get_ufs_path(&literal)?;
                    mount.ufs()?.list_status(&ufs_path).await
                }
            }
        };
        self.track("GlobStatus", path.path(), "", fut).await
    }

    /// Expands a glob pattern into the matched entries themselves. As with
    /// [`FileSystem::get_status`], only a cache_mode mount resolves the entry
    /// in UFS; an fs_mode mount uses the Curvine tree.
    async fn glob_entries(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::GlobStatus).await? {
                None => self.cv.glob_entries(path).await,
                Some((_, mount)) => {
                    let literal = Path::from_str(curvine_fs_api::glob::unescape_glob(path.path()))?;
                    let ufs_path = mount.get_ufs_path(&literal)?;
                    let status = mount.ufs()?.get_status(&ufs_path).await?;
                    Ok(vec![status])
                }
            }
        };
        self.track("GlobEntries", path.path(), "", fut).await
    }

    async fn list_status_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ListStatus).await? {
                None => self.cv.list_status_bytes(path).await,
                Some((ufs_path, mount)) => mount.ufs()?.list_status_bytes(&ufs_path).await,
            }
        };
        self.track("ListStatus", path.path(), "", fut).await
    }

    async fn list_options(&self, path: &Path, options: ListOptions) -> FsResult<Vec<FileStatus>> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ListOptions).await? {
                None => Ok(self.cv.list_options(path, options).await?.take()),
                Some((ufs_path, mount)) => mount.ufs()?.list_options(&ufs_path, options).await,
            }
        };
        self.track("ListOptions", path.path(), "", fut).await
    }

    async fn list_options_bytes(&self, path: &Path, options: ListOptions) -> FsResult<BytesMut> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ListOptions).await? {
                None => self.cv.list_options_bytes(path, options).await,
                Some((ufs_path, mount)) => {
                    mount.ufs()?.list_options_bytes(&ufs_path, options).await
                }
            }
        };
        self.track("ListOptions", path.path(), "", fut).await
    }

    async fn list_stream(&self, path: &Path, options: ListOptions) -> FsResult<ListStream> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::ListOptions).await? {
                None => self.cv.list_stream(path, options).await,
                Some((ufs_path, mount)) => mount.ufs()?.list_stream(&ufs_path, options).await,
            }
        };
        self.track("ListStream", path.path(), "", fut).await
    }

    async fn set_attr(&self, path: &Path, opts: SetAttrOpts) -> FsResult<()> {
        let fut = async {
            match self.get_mount_checked(path, RpcCode::SetAttr).await? {
                None => {
                    self.cv.set_attr(path, opts).await?;
                }
                // A mount point is a directory of the mount, so its mode and owner are the
                // master's (see `fuse_set_attr`); other entries under a mount are the UFS's.
                Some((_, mount)) if Self::is_mount_root(path, &mount.info) => {
                    self.cv.set_attr(path, opts).await?;
                }
                Some(_) => {}
            }
            Ok(())
        };
        self.track("SetAttr", path.path(), "", fut).await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ensure_restore_dst_supported, wait_transfer_complete0, AsyncCacheAdmission,
        AsyncCachePending, MountValue, UnifiedFileSystem,
    };
    use curvine_config::{ClientConf, ClusterConf};
    use curvine_error::{ErrorKind, FsError};
    use curvine_fs_api::{Path, RpcCode};
    use curvine_model::{AccessMode, MountInfo, WriteType};
    use curvine_net::net::{ConnState, NetUtils};
    use curvine_proto::{
        GetTransferStatusRequest, GetTransferStatusResponse, TransferProgressProto,
        TransferStateProto,
    };
    use curvine_rpc::handler::{HandlerService, MessageHandler};
    use curvine_rpc::message::{Message, MessageBuilder};
    use curvine_rpc::server::{RpcServer, ServerConf};
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
    use curvine_transfer_client::TransferClient;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[test]
    fn async_cache_pending_enforces_capacity_and_releases_slots() {
        let pending = AsyncCachePending::new(1, 1);
        let first = match pending.try_admit("ufs://bucket/a".to_string()) {
            AsyncCacheAdmission::Accepted(permit) => permit,
            _ => panic!("first request should be accepted"),
        };

        assert!(matches!(
            pending.try_admit("ufs://bucket/a".to_string()),
            AsyncCacheAdmission::AlreadyPending
        ));
        assert!(matches!(
            pending.try_admit("ufs://bucket/b".to_string()),
            AsyncCacheAdmission::Overloaded
        ));

        drop(first);
        assert!(matches!(
            pending.try_admit("ufs://bucket/b".to_string()),
            AsyncCacheAdmission::Accepted(_)
        ));
    }

    #[test]
    fn async_cache_pending_deduplicates_concurrent_requests() {
        let pending = Arc::new(AsyncCachePending::new(32, 4));
        let accepted = Arc::new(Mutex::new(Vec::new()));
        let already_pending = Arc::new(AtomicUsize::new(0));
        let overloaded = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();

        for _ in 0..32 {
            let pending = pending.clone();
            let accepted = accepted.clone();
            let already_pending = already_pending.clone();
            let overloaded = overloaded.clone();
            threads.push(std::thread::spawn(move || {
                match pending.try_admit("ufs://bucket/same".to_string()) {
                    AsyncCacheAdmission::Accepted(permit) => {
                        accepted.lock().unwrap().push(permit);
                    }
                    AsyncCacheAdmission::AlreadyPending => {
                        already_pending.fetch_add(1, Ordering::Relaxed);
                    }
                    AsyncCacheAdmission::Overloaded => {
                        overloaded.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }

        assert_eq!(accepted.lock().unwrap().len(), 1);
        assert_eq!(already_pending.load(Ordering::Relaxed), 31);
        assert_eq!(overloaded.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn async_cache_pending_waiters_hold_admission_until_submission_finishes() {
        let pending = AsyncCachePending::new(2, 1);
        let first_pending = match pending.try_admit("ufs://bucket/a".to_string()) {
            AsyncCacheAdmission::Accepted(permit) => permit,
            _ => panic!("first path should be admitted"),
        };
        let second_pending = match pending.try_admit("ufs://bucket/b".to_string()) {
            AsyncCacheAdmission::Accepted(permit) => permit,
            _ => panic!("second path should wait within pending capacity"),
        };

        let first_submit = pending.submit_slots.clone().try_acquire_owned().unwrap();
        assert!(pending.submit_slots.clone().try_acquire_owned().is_err());
        assert_eq!(pending.paths.lock().len(), 2);

        drop(first_submit);
        let second_submit = pending.submit_slots.clone().try_acquire_owned().unwrap();
        drop(second_submit);
        assert_eq!(pending.paths.lock().len(), 2);

        drop(first_pending);
        assert!(!pending.paths.lock().contains("ufs://bucket/a"));
        assert!(pending.paths.lock().contains("ufs://bucket/b"));
        drop(second_pending);
        assert!(pending.paths.lock().is_empty());
    }

    #[test]
    fn check_mount_write_rejects_write_rpcs_on_read_only_cache_mount() {
        // MountInfo::default() is already a read-only cache_mode mount.
        let mnt = MountInfo::default();
        let path = Path::from_str("/mnt/cache/a.log").unwrap();

        for rpc_code in [
            RpcCode::Mkdir,
            RpcCode::Delete,
            RpcCode::CreateFile,
            RpcCode::Rename,
            RpcCode::SetAttr,
        ] {
            let err = UnifiedFileSystem::check_mount_write(&mnt, rpc_code, &path)
                .expect_err("write rpc must be rejected on a read-only cache_mode mount");
            assert!(matches!(err.kind(), ErrorKind::ReadOnly), "{rpc_code}");
        }

        assert!(UnifiedFileSystem::check_mount_write(&mnt, RpcCode::FileStatus, &path).is_ok());

        let read_write = MountInfo {
            access_mode: AccessMode::ReadWrite,
            ..MountInfo::default()
        };
        assert!(UnifiedFileSystem::check_mount_write(&read_write, RpcCode::Delete, &path).is_ok());
    }

    #[test]
    fn cache_miss_counts_attempts_only_when_ufs_reads_are_allowed() {
        use curvine_fs_api::Reader;

        let rt = Arc::new(AsyncRuntime::single());
        let mut fs = UnifiedFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
        let file = std::env::temp_dir().join(format!("curvine-miss-{}", std::process::id()));
        let path = Path::new("/mnt/object").unwrap();
        let ufs_path = Path::new(format!("file://{}", file.display())).unwrap();
        let mount = MountValue::new(MountInfo {
            ufs_path: ufs_path.full_path().to_owned(),
            ..Default::default()
        })
        .unwrap();
        let attempts = fs.metrics.ufs_fallback.with_label_values(&["cache_miss"]);
        let before = attempts.get();
        std::fs::write(&file, b"data").unwrap();
        rt.block_on(async {
            fs.enable_read_ufs = false;
            assert!(fs
                .open_after_cache_miss(&path, &ufs_path, &mount, "cache_miss")
                .await
                .is_err());
            assert_eq!(attempts.get(), before);

            fs.enable_read_ufs = true;
            let mut reader = fs
                .open_after_cache_miss(&path, &ufs_path, &mount, "cache_miss")
                .await
                .unwrap();
            assert_eq!(reader.read_chunk(None).await.unwrap().len(), 4);
            assert_eq!(attempts.get(), before + 1);
            drop(reader);
            std::fs::remove_file(file).unwrap();
            assert!(fs
                .open_after_cache_miss(&path, &ufs_path, &mount, "cache_miss")
                .await
                .is_err());
            assert_eq!(attempts.get(), before + 2);
        });
    }

    #[test]
    fn glob_status_lists_a_cache_mode_mount_literally() {
        use curvine_fs_api::FileSystem;

        let dir = std::env::temp_dir().join(format!(
            "curvine-glob-mount-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.txt"), b"a").unwrap();
        std::fs::write(dir.join("b.txt"), b"b").unwrap();

        let mut conf = ClusterConf::default();
        conf.client.mount_update_ttl_ms = 60_000;
        let rt = Arc::new(AsyncRuntime::single());
        let fs = UnifiedFileSystem::with_rt(conf, rt.clone()).unwrap();
        fs.mount_cache
            .insert_mount_for_test(MountInfo {
                mount_id: 1,
                cv_path: "/mnt".to_string(),
                ufs_path: format!("file://{}", dir.display()),
                write_type: WriteType::CacheMode,
                access_mode: AccessMode::ReadWrite,
                ..Default::default()
            })
            .unwrap();

        let statuses = rt
            .block_on(fs.glob_status(&Path::from_str("/mnt").unwrap()))
            .expect("list the mounted directory");
        assert_eq!(statuses.len(), 2, "{statuses:?}");
        assert!(statuses.iter().any(|s| s.name == "a.txt"));
        assert!(statuses.iter().any(|s| s.name == "b.txt"));

        let entries = rt
            .block_on(fs.glob_entries(&Path::from_str("/mnt/a.txt").unwrap()))
            .expect("list the mounted file entry");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "a.txt");

        // A pattern under a cache_mode mount is not expanded; it is a literal
        // (missing) name, matching list_status.
        assert!(rt
            .block_on(fs.glob_status(&Path::from_str("/mnt/*.txt").unwrap()))
            .is_err());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn ensure_restore_dst_supported_rejects_cache_mode_mounts() {
        let dst = Path::from_str("/mnt/cache/a.log").unwrap();
        assert!(ensure_restore_dst_supported(&dst, None).is_ok());

        let fs_mode = MountValue::new(MountInfo {
            write_type: WriteType::FsMode,
            ..Default::default()
        })
        .unwrap();
        assert!(ensure_restore_dst_supported(&dst, Some(&fs_mode)).is_ok());

        let cache_mode = MountValue::new(MountInfo::default()).unwrap();
        let err = ensure_restore_dst_supported(&dst, Some(&cache_mode)).unwrap_err();
        assert!(matches!(err, FsError::Unsupported(_)), "got {err:?}");
    }

    /// Stub transfer master: records `GetTransferStatus` requests and answers
    /// them from a prepared queue.
    #[derive(Clone, Default)]
    struct SummaryOnlyTransferMaster {
        requests: Arc<Mutex<Vec<GetTransferStatusRequest>>>,
        responses: Arc<Mutex<VecDeque<GetTransferStatusResponse>>>,
    }

    impl HandlerService for SummaryOnlyTransferMaster {
        type Item = Self;

        fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
            self.clone()
        }
    }

    impl MessageHandler for SummaryOnlyTransferMaster {
        type Error = FsError;

        fn handle(&self, msg: &Message) -> Result<Message, FsError> {
            assert_eq!(msg.code(), RpcCode::GetTransferStatus as i8);
            self.requests.lock().unwrap().push(msg.parse_header()?);
            let response = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("the waiter polled more often than the stub was fed");
            Ok(MessageBuilder::success_with_header(msg, response).build())
        }
    }

    fn summary_status(job_id: &str, state: TransferStateProto) -> GetTransferStatusResponse {
        GetTransferStatusResponse {
            job_id: job_id.to_string(),
            run_id: 1,
            state: state as i32,
            progress: TransferProgressProto::default(),
            tasks: Vec::new(),
            task_summary: None,
            ..Default::default()
        }
    }

    /// Starts the stub master on a held port and returns a closure that stops
    /// the server and waits for its accept loop to end.
    fn start_summary_master(
        responses: Vec<GetTransferStatusResponse>,
    ) -> (SummaryOnlyTransferMaster, String, impl FnOnce()) {
        let master = SummaryOnlyTransferMaster::default();
        master.responses.lock().unwrap().extend(responses);

        let server = RpcServer::new(
            ServerConf::with_hostname("127.0.0.1", NetUtils::hold_available_port()),
            master.clone(),
        );
        let stop = server.stop_handle();
        let endpoint = format!("127.0.0.1:{}", server.bind_addr().port);
        let server_rt = server.clone_rt();
        let mut listener = server.start();
        server_rt
            .block_on(listener.wait_startup())
            .expect("the stub transfer master must start");

        let stop_master = move || {
            stop.notify_one();
            server_rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), listener.wait_stop())
                    .await
                    .expect("the stub transfer master must stop within 5s")
                    .expect("the stub transfer master must stop cleanly")
            });
        };
        (master, endpoint, stop_master)
    }

    fn summary_wait_client(endpoint: &str) -> (TransferClient, Arc<AsyncRuntime>, ClientConf) {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![endpoint.to_string()];
        let client_rt = Arc::new(AsyncRuntime::single());
        let client = TransferClient::with_rt(&conf, client_rt.clone()).expect("transfer client");

        let client_conf = ClientConf {
            sync_check_interval_min_ms: 1,
            sync_check_interval_max_ms: 1,
            // Keep the periodic "still waiting" log out of the test output.
            sync_check_log_tick: u32::MAX,
            ..Default::default()
        };
        (client, client_rt, client_conf)
    }

    #[test]
    fn wait_transfer_complete_polls_the_job_summary_only() {
        let (master, endpoint, stop_master) = start_summary_master(vec![
            summary_status("job-1", TransferStateProto::TransferRunning),
            summary_status("job-1", TransferStateProto::TransferCompleted),
        ]);
        let (client, client_rt, client_conf) = summary_wait_client(&endpoint);

        client_rt
            .block_on(wait_transfer_complete0(
                &client,
                "job-1",
                &client_conf,
                true,
            ))
            .expect("summary-only responses must complete the wait");

        let requests = master.requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            2,
            "Running then Completed is polled once each"
        );
        for request in requests.iter() {
            assert_eq!(request.job_id, "job-1");
            assert_eq!(
                request.include_tasks,
                Some(false),
                "the waiter must not enumerate task rows"
            );
        }
        drop(requests);
        stop_master();
    }

    #[test]
    fn wait_transfer_complete_reports_the_failure_message_from_the_summary() {
        let mut failed = summary_status("job-2", TransferStateProto::TransferFailed);
        failed.progress.message = "quota exceeded on /data".to_string();
        let (master, endpoint, stop_master) = start_summary_master(vec![failed]);
        let (client, client_rt, client_conf) = summary_wait_client(&endpoint);

        let err = client_rt
            .block_on(wait_transfer_complete0(
                &client,
                "job-2",
                &client_conf,
                true,
            ))
            .expect_err("a failed summary must surface as an error");
        assert!(
            err.to_string().contains("quota exceeded on /data"),
            "the failure reason must reach the caller: {err}"
        );

        let requests = master.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "a terminal Failed summary ends the wait");
        assert_eq!(requests[0].include_tasks, Some(false));
        drop(requests);
        stop_master();
    }
}
