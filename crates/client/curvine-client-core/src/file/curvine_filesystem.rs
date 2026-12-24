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

use crate::block::BatchBlockWriter;
use crate::file::{FsClient, FsContext, FsReader, FsWriter, FsWriterBase, MasterHandshake};
use crate::ClientMetrics;
use async_stream::stream;
use bytes::BytesMut;
use curvine_config::ClusterConf;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::{FileSystem, FsKind, ListStream, Path, Reader, Writer};
use curvine_model::ProtoUtils;
use curvine_model::{CommitBlock, DeleteResult, FreeResult, ListOptions, ListResult};
use curvine_model::{
    CreateFileOpts, CreateFileOptsBuilder, FileAllocOpts, FileBlocks, FileLock, FileStatus,
    FilesystemInfo, MkdirOpts, MkdirOptsBuilder, MountInfo, MountOptions, OpenFlags, RenameFlags,
    RestoreTrashResult, SetAttrOpts, TrashEntry,
};
use curvine_proto::GetCvMetadataSnapshotPageResponse;
use curvine_rpc::client::ClientConf;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use log::info;
use std::future::Future;
use std::sync::Arc;

#[derive(Clone)]
pub struct CurvineFileSystem {
    pub(crate) fs_context: Arc<FsContext>,
    pub(crate) fs_client: Arc<FsClient>,
}

impl CurvineFileSystem {
    pub fn with_rt(conf: impl Into<ClusterConf>, rt: Arc<Runtime>) -> FsResult<Self> {
        Self::with_rt_and_client_name(conf, rt, None)
    }

    /// Build a filesystem that adopts `client_name` instead of a fresh UUID.
    ///
    /// Used by the FUSE hot-reload successor to inherit the previous process's
    /// client name so locks and writer sessions registered under it keep
    /// matching after the reload (#2693). The heartbeat task started here then
    /// renews the master session lease under the same name.
    pub fn with_rt_and_client_name(
        conf: impl Into<ClusterConf>,
        rt: Arc<Runtime>,
        client_name: Option<String>,
    ) -> FsResult<Self> {
        let conf = conf.into();
        let fs_context = Arc::new(FsContext::with_rt_and_client_name(
            conf,
            rt.clone(),
            client_name,
        )?);
        let fs_client = FsClient::new(fs_context.clone());
        let fs = Self {
            fs_context,
            fs_client: Arc::new(fs_client),
        };

        FsContext::start_clean_task(&fs.fs_context, fs.fs_context.block_pool.clone());
        // Keep the master-side session lease alive so state owned by this client
        // (locks, writer markers) is reclaimed after a crash instead of lingering.
        FsContext::start_heartbeat_task(&fs.fs_context);

        let c = &fs.conf().client;
        info!(
            "Create new filesystem, version: {}, masters: {}, threads: {}-{}, \
            buffer(rw): {}-{}, conn timeout(ms): {}-{}, rpc timeout(ms): {}-{}, data timeout(ms): {}",
            curvine_sys::version::full_version(),
            fs.conf().masters_string(),
            rt.io_threads(),
            rt.worker_threads(),
            c.read_chunk_size,
            c.write_chunk_size,
            c.conn_timeout_ms,
            c.conn_retry_max_duration_ms,
            c.rpc_timeout_ms,
            c.rpc_retry_max_duration_ms,
            c.data_timeout_ms
        );

        Ok(fs)
    }

    pub fn conf(&self) -> &ClusterConf {
        &self.fs_context.conf
    }

    /// Record the local mount path this client session serves.
    ///
    /// Set by the FUSE mount point, which is the only component that knows a
    /// local path; every client heartbeat then reports it so the master can
    /// attribute the session to a mount (#2930). SDK and CLI sessions never
    /// call it and keep reporting no mount point.
    pub fn set_session_mount_point(&self, mount_point: impl Into<String>) {
        self.fs_context.set_session_mount_point(mount_point);
    }

    /// Local mount path reported on the client heartbeat, if any.
    pub fn session_mount_point(&self) -> Option<String> {
        self.fs_context.session_mount_point()
    }

    pub fn rpc_conf(&self) -> &ClientConf {
        self.fs_context.rpc_conf()
    }

    pub async fn mkdir_with_opts(&self, path: &Path, opts: MkdirOpts) -> FsResult<FileStatus> {
        self.fs_client.mkdir(path, opts).await
    }

    pub async fn mkdir(&self, path: &Path, create_parent: bool) -> FsResult<bool> {
        let opts = MkdirOptsBuilder::with_conf(&self.fs_context.conf.client)
            .create_parent(create_parent)
            .build();
        match self.mkdir_with_opts(path, opts).await {
            Ok(_) => Ok(true),
            Err(e) => {
                if matches!(e, FsError::FileAlreadyExists(_)) {
                    Ok(false)
                } else {
                    Err(e)
                }
            }
        }
    }

    pub async fn create_with_opts(
        &self,
        path: &Path,
        opts: CreateFileOpts,
        overwrite: bool,
    ) -> FsResult<FsWriter> {
        let (status, first_block) = self
            .fs_client
            .create_for_write(path, opts, overwrite)
            .await?;
        let file_blocks = FileBlocks::new(status, vec![]);
        let writer = FsWriter::with_first_block(
            self.fs_context.clone(),
            path.clone(),
            file_blocks,
            false,
            first_block,
        );
        Ok(writer)
    }

    pub fn create_opts_builder(&self) -> CreateFileOptsBuilder {
        CreateFileOptsBuilder::with_conf(&self.fs_context.conf.client)
            .client_name(self.fs_context.clone_client_name())
    }

    pub async fn create(&self, path: &Path, overwrite: bool) -> FsResult<FsWriter> {
        let opts = self.create_opts_builder().create_parent(true).build();
        self.create_with_opts(path, opts, overwrite).await
    }

    pub async fn append(&self, path: &Path) -> FsResult<FsWriter> {
        let opts = self.create_opts_builder().create_parent(false).build();
        let flags = OpenFlags::new_append().set_create(true);
        self.open_with_opts(path, opts, flags).await
    }

    pub async fn exists(&self, path: &Path) -> FsResult<bool> {
        self.fs_client.exists(path).await
    }

    pub async fn open(&self, path: &Path) -> FsResult<FsReader> {
        let file_blocks = self.fs_client.get_block_locations(path).await?;

        let reader = FsReader::new(path.clone(), self.fs_context.clone(), file_blocks)?;
        Ok(reader)
    }

    pub async fn open_for_write(&self, path: &Path, overwrite: bool) -> FsResult<FsWriter> {
        let create_opts = self.create_opts_builder().create_parent(true).build();
        let flags = OpenFlags::new_write_only()
            .set_create(true)
            .set_overwrite(overwrite);
        self.open_with_opts(path, create_opts, flags).await
    }

    // The two public entry points return the inner future instead of being
    // `async fn`s: another async layer here grows the stack of every caller
    // (FUSE request tasks run on 2 MiB worker stacks).
    pub fn open_with_opts<'a>(
        &'a self,
        path: &'a Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<FsWriter>> + 'a {
        self.open_with_opts0(path, None, opts, flags, true)
    }

    pub fn open_with_opts_by_id<'a>(
        &'a self,
        path: &'a Path,
        inode_id: i64,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<FsWriter>> + 'a {
        self.open_with_opts0(path, Some(inode_id), opts, flags, true)
    }

    /// `open_with_opts` without first-block pre-allocation, for a caller that
    /// completes the file without writing (e.g. FUSE `O_CREAT|O_RDONLY`).
    pub fn open_without_first_block<'a>(
        &'a self,
        path: &'a Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<FsWriter>> + 'a {
        self.open_with_opts0(path, None, opts, flags, false)
    }

    async fn open_with_opts0(
        &self,
        path: &Path,
        inode_id: Option<i64>,
        opts: CreateFileOpts,
        flags: OpenFlags,
        alloc_first_block: bool,
    ) -> FsResult<FsWriter> {
        let (file_block, first_block) = match inode_id {
            Some(inode_id) => {
                self.fs_client
                    .open_for_write_by_id(path, inode_id, opts, flags, alloc_first_block)
                    .await?
            }
            None => {
                self.fs_client
                    .open_for_write(path, opts, flags, alloc_first_block)
                    .await?
            }
        };
        let writer = FsWriter::with_first_block(
            self.fs_context.clone(),
            path.clone(),
            file_block,
            flags.append(),
            first_block,
        );
        Ok(writer)
    }

    pub async fn rename(&self, src: &Path, dst: &Path) -> FsResult<bool> {
        self.rename_with_flags(src, dst, RenameFlags::empty()).await
    }

    pub async fn rename_with_flags(
        &self,
        src: &Path,
        dst: &Path,
        flags: RenameFlags,
    ) -> FsResult<bool> {
        self.fs_client.rename(src, dst, flags).await
    }

    pub async fn delete(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        self.delete_with_opts(path, recursive, false).await
    }

    pub async fn delete_with_opts(
        &self,
        path: &Path,
        recursive: bool,
        skip_trash: bool,
    ) -> FsResult<DeleteResult> {
        self.fs_client
            .delete_with_opts(path, recursive, skip_trash)
            .await
    }

    pub async fn defer_delete(&self, path: &Path, inode_id: i64) -> FsResult<String> {
        self.fs_client.defer_delete(path, inode_id).await
    }

    /// Deletes without waiting for the master to reclaim the entry; see
    /// [`FsClient::delete_async`].
    pub async fn delete_async(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        self.fs_client.delete_async(path, recursive).await
    }

    pub async fn list_trash_page(
        &self,
        page_token: Option<String>,
        page_size: Option<u32>,
    ) -> FsResult<(Vec<TrashEntry>, Option<String>)> {
        self.fs_client.list_trash_page(page_token, page_size).await
    }

    pub async fn list_trash(&self) -> FsResult<Vec<TrashEntry>> {
        self.fs_client.list_trash().await
    }

    pub async fn restore_trash(
        &self,
        path: &Path,
        dst: Option<&Path>,
        overwrite: bool,
    ) -> FsResult<RestoreTrashResult> {
        self.fs_client.restore_trash(path, dst, overwrite).await
    }

    pub async fn empty_trash(&self) -> FsResult<DeleteResult> {
        self.fs_client.empty_trash().await
    }

    pub async fn empty_trash_async(&self) -> FsResult<(u64, DeleteResult)> {
        self.fs_client.empty_trash_async().await
    }

    pub async fn free(&self, path: &Path, recursive: bool) -> FsResult<FreeResult> {
        self.fs_client.free(path, recursive).await
    }

    pub async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        self.fs_client.file_status(path).await
    }

    pub async fn get_status_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        self.fs_client.file_status_bytes(path).await
    }

    pub async fn list_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        self.fs_client.list_status(path).await
    }

    /// Expands a glob pattern into matching paths and lists every match.
    pub async fn glob_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        self.fs_client.glob_status(path).await
    }

    /// Expands a glob pattern and returns the matched entries themselves.
    pub async fn glob_entries(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        self.fs_client.glob_entries(path).await
    }

    pub async fn get_cv_metadata_snapshot_page(
        &self,
        page_token: Option<String>,
        page_size: Option<u32>,
    ) -> FsResult<GetCvMetadataSnapshotPageResponse> {
        self.fs_client
            .get_cv_metadata_snapshot_page(page_token, page_size)
            .await
    }

    pub async fn list_status_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        self.fs_client.list_status_bytes(path).await
    }

    pub async fn list_options(&self, path: &Path, opts: ListOptions) -> FsResult<ListResult> {
        self.fs_client.list_options(path, opts).await
    }

    pub async fn list_stream(&self, path: &Path, options: ListOptions) -> FsResult<ListStream> {
        let fs = self.clone();
        let path = path.clone();
        let (limit, mut start_after) = (options.limit, options.start_after);

        let stream = stream! {
            loop {
                let options = ListOptions {
                    limit,
                    start_after: start_after.clone(),
                };
                let mut page = match fs.list_options(&path, options).await {
                    Ok(p) => p,
                    Err(e) => {
                        yield Err(e);
                        break;
                    }
                };

                // Older masters hide trash staging entries after truncating,
                // so a short page is not EOF there. `has_more` answers
                // directly; when it is unknown, keep paging until an empty
                // page.
                if page.is_empty() {
                    break;
                }

                let last_name = page.last().map(|s| s.name.clone());
                for status in page.take() {
                    yield Ok(status);
                }

                if !page.has_more {
                    break;
                }
                start_after = last_name;
            }
        };

        Ok(ListStream::new(stream))
    }

    pub async fn list_options_bytes(&self, path: &Path, opts: ListOptions) -> FsResult<BytesMut> {
        self.fs_client.list_options_bytes(path, opts).await
    }

    pub async fn list_files(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        self.fs_client.list_files(path).await
    }

    pub async fn get_block_locations(&self, path: &Path) -> FsResult<FileBlocks> {
        self.fs_client.get_block_locations(path).await
    }

    pub async fn get_filesystem_info(&self) -> FsResult<FilesystemInfo> {
        self.fs_client.get_filesystem_info().await
    }

    /// Client-master version handshake: report this client's `component_info`
    /// and cache the master's advertised version / protocol / capabilities.
    pub async fn handshake(&self) -> FsResult<MasterHandshake> {
        self.fs_client.handshake().await
    }

    /// Cached master handshake (version / protocol / capabilities). Before the
    /// first handshake and against legacy masters this reports a legacy peer,
    /// which is never rejected.
    pub fn master_handshake(&self) -> MasterHandshake {
        self.fs_client.master_handshake()
    }

    pub async fn get_filesystem_info_bytes(&self) -> FsResult<BytesMut> {
        self.fs_client.get_filesystem_info_bytes().await
    }

    pub async fn get_mount_table(&self) -> FsResult<Vec<MountInfo>> {
        let res = self.fs_client.get_mount_table().await?;
        let table = res
            .mount_table
            .into_iter()
            .map(ProtoUtils::mount_info_from_pb)
            .collect();

        Ok(table)
    }

    pub async fn mount(&self, ufs_path: &Path, cv_path: &Path, opts: MountOptions) -> FsResult<()> {
        if !opts.update && ufs_path.scheme().is_none() {
            return err_box!("ufs path {} invalid must be start with schema://", ufs_path);
        }
        if cv_path.is_root() {
            return err_box!("mount path can not be root");
        }

        self.fs_client.mount(ufs_path, cv_path, opts).await?;
        Ok(())
    }

    pub async fn bind_mount(
        &self,
        cv_path: &Path,
        source_mount_id: u32,
        bind_sub_path: &str,
        opts: MountOptions,
    ) -> FsResult<()> {
        if cv_path.is_root() {
            return err_box!("bind path can not be root");
        }
        self.fs_client
            .bind_mount(cv_path, source_mount_id, bind_sub_path, opts)
            .await?;
        Ok(())
    }

    pub async fn umount(&self, cv_path: &Path) -> FsResult<()> {
        self.fs_client.umount(cv_path).await?;
        Ok(())
    }

    pub async fn set_attr(&self, path: &Path, opts: SetAttrOpts) -> FsResult<FileStatus> {
        self.fs_client.set_attr(path, opts).await
    }

    pub async fn set_attr_by_id(
        &self,
        path: &Path,
        inode_id: i64,
        opts: SetAttrOpts,
    ) -> FsResult<FileStatus> {
        self.fs_client.set_attr_by_id(path, inode_id, opts).await
    }

    pub async fn symlink(&self, target: &str, link: &Path, force: bool) -> FsResult<()> {
        self.fs_client.symlink(target, link, force).await
    }

    pub async fn symlink_with_owner_group(
        &self,
        target: &str,
        link: &Path,
        force: bool,
        owner: Option<String>,
        group: Option<String>,
    ) -> FsResult<()> {
        self.fs_client
            .symlink_with_owner_group(target, link, force, owner, group)
            .await
    }

    pub async fn link(&self, src_path: &Path, dst_path: &Path) -> FsResult<()> {
        self.fs_client.link(src_path, dst_path).await
    }

    pub async fn create_special_node(
        &self,
        path: &Path,
        opts: CreateFileOpts,
    ) -> FsResult<FileStatus> {
        self.fs_client.create_special_node(path, opts).await
    }

    pub async fn get_mount_info(&self, path: &Path) -> FsResult<Option<MountInfo>> {
        self.fs_client.get_mount_info(path).await
    }

    pub async fn get_mount_info_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        self.fs_client.get_mount_info_bytes(path).await
    }

    pub async fn resize(&self, path: &Path, opts: FileAllocOpts) -> FsResult<()> {
        let create_opts = self.create_opts_builder().create_parent(true).build();
        let flags = OpenFlags::new_write_only()
            .set_create(true)
            .set_overwrite(false);
        let file_blocks = self
            .fs_client
            .open_with_opts(path, create_opts, flags)
            .await?;

        let mut writer = FsWriterBase::new(self.fs_context.clone(), path.clone(), file_blocks, 0);
        writer.resize(opts).await?;
        writer.complete().await?;

        Ok(())
    }

    pub async fn resize_by_id(
        &self,
        path: &Path,
        inode_id: i64,
        opts: FileAllocOpts,
    ) -> FsResult<()> {
        self.fs_client.resize_by_id(path, inode_id, opts).await?;
        Ok(())
    }

    pub async fn get_lock(&self, path: &Path, lock: FileLock) -> FsResult<Option<FileLock>> {
        self.fs_client.get_lock(path, lock).await
    }

    pub async fn get_lock_by_id(
        &self,
        path: &Path,
        inode_id: i64,
        lock: FileLock,
    ) -> FsResult<Option<FileLock>> {
        self.fs_client.get_lock_by_id(path, inode_id, lock).await
    }

    pub async fn set_lock(&self, path: &Path, lock: FileLock) -> FsResult<Option<FileLock>> {
        self.fs_client.set_lock(path, lock).await
    }

    pub async fn set_lock_by_id(
        &self,
        path: &Path,
        inode_id: i64,
        lock: FileLock,
    ) -> FsResult<Option<FileLock>> {
        self.fs_client.set_lock_by_id(path, inode_id, lock).await
    }

    pub fn clone_runtime(&self) -> Arc<Runtime> {
        self.fs_context.clone_runtime()
    }

    pub fn fs_client(&self) -> Arc<FsClient> {
        self.fs_client.clone()
    }

    pub fn fs_context(&self) -> Arc<FsContext> {
        self.fs_context.clone()
    }

    pub fn fs_context_ref(&self) -> &Arc<FsContext> {
        &self.fs_context
    }

    pub async fn read_string(&self, path: &Path) -> FsResult<String> {
        let mut reader = self.open(path).await?;

        let len = reader.len() as usize;
        let mut buf = BytesMut::zeroed(len);

        reader.read_full(&mut buf).await?;
        reader.complete().await?;
        Ok(String::from_utf8_lossy(&buf).to_string())
    }

    pub async fn metrics_report(&self) -> FsResult<()> {
        let (metrics, watermarks) = ClientMetrics::encode()?;
        self.fs_client.metrics_report(metrics).await?;
        ClientMetrics::commit(watermarks);
        Ok(())
    }

    pub async fn write_string(&self, path: &Path, str: impl AsRef<str>) -> FsResult<()> {
        let mut writer = self.create(path, true).await?;
        writer.write(str.as_ref().as_bytes()).await?;
        writer.complete().await?;
        Ok(())
    }

    pub async fn append_string(&self, path: &Path, str: impl AsRef<str>) -> FsResult<()> {
        let mut writer = self.append(path).await?;
        writer.write(str.as_ref().as_bytes()).await?;
        writer.complete().await?;
        Ok(())
    }

    // close fs. The SDK close path still calls this; client metric reporting is
    // disabled because the master kept per-client gauge series, so its metric
    // set grew with the client count (#2750). Nothing to flush; the reporting
    // path is kept for a future bounded re-enablement.
    pub async fn cleanup(&self) {}

    pub async fn write_batch_string(&self, files: &[(Path, &str)]) -> FsResult<()> {
        let chunk_size = self.fs_context().write_chunk_size();
        let mut batch = Vec::with_capacity(files.len());
        let mut batch_memory = 0;

        for (path, content) in files.iter() {
            let content_size: usize = content.len();

            if content_size >= chunk_size {
                self.write_string(path, content.to_string()).await?;
                continue;
            }

            // TODO: Cap each internal batch at N files (eg: 256) to bound tiny-file metadata.
            if batch_memory + content_size > chunk_size {
                self.handle_batch_files(&batch).await?;
                batch.clear();
                batch_memory = 0;
            }

            batch.push((path, content));
            batch_memory += content_size;
        }

        // Final flush
        if !batch.is_empty() {
            self.handle_batch_files(&batch).await?;
        }

        Ok(())
    }

    async fn handle_batch_files(&self, files: &[(&Path, &str)]) -> FsResult<()> {
        if files.is_empty() {
            return Ok(());
        }

        // Step 1: Batch create files
        let mut create_requests = Vec::with_capacity(files.len());
        for (path, _) in files {
            let opts = self.create_opts_builder().create_parent(true).build();
            let flags = OpenFlags::new_write_only()
                .set_create(true)
                .set_overwrite(true);
            create_requests.push((path.encode(), opts, flags));
        }

        let file_statuses = self.fs_client().create_files_batch(create_requests).await?;

        // Step 2: Batch allocate blocks
        let mut add_block_requests = Vec::with_capacity(file_statuses.len());
        for ((path, _content), _status) in files.iter().zip(file_statuses.iter()) {
            add_block_requests.push(path.encode());
        }

        let allocated_blocks: Vec<curvine_model::LocatedBlock> = self
            .fs_client()
            .add_blocks_batch(add_block_requests)
            .await?;

        // The allocated blocks should correspond to the add_block_requests sent above.
        let mut batch_writer =
            BatchBlockWriter::new(self.fs_context.clone(), allocated_blocks).await?;

        // Write all data (no flushing yet)
        batch_writer.write(files).await?;

        // Step 4: Complete all files at worker side
        let commit_blocks = batch_writer.complete().await?;

        // Step 5: Batch complete at master side
        let mut complete_requests: Vec<(String, i64, Vec<CommitBlock>, String, bool)> =
            Vec::with_capacity(files.len());
        for ((path, content), commit_block) in files.iter().zip(commit_blocks.iter()) {
            complete_requests.push((
                path.encode(),
                content.len() as i64,
                vec![commit_block.clone()],
                self.fs_context().clone_client_name(),
                false,
            ));
        }
        self.fs_client()
            .complete_files_batch(complete_requests)
            .await?;
        Ok(())
    }
}

impl FileSystem<FsWriter, FsReader> for CurvineFileSystem {
    fn fs_kind(&self) -> FsKind {
        FsKind::Cv
    }

    async fn mkdir(&self, path: &Path, create_parent: bool) -> FsResult<bool> {
        self.mkdir(path, create_parent).await
    }

    async fn create(&self, path: &Path, overwrite: bool) -> FsResult<FsWriter> {
        self.create(path, overwrite).await
    }

    async fn append(&self, path: &Path) -> FsResult<FsWriter> {
        self.append(path).await
    }

    async fn exists(&self, path: &Path) -> FsResult<bool> {
        self.exists(path).await
    }

    async fn open(&self, path: &Path) -> FsResult<FsReader> {
        self.open(path).await
    }

    async fn rename(&self, src: &Path, dst: &Path) -> FsResult<bool> {
        self.rename(src, dst).await
    }

    async fn delete(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        self.delete(path, recursive).await
    }

    async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        self.get_status(path).await
    }

    async fn get_status_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        self.get_status_bytes(path).await
    }

    async fn list_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        self.list_status(path).await
    }

    async fn list_status_bytes(&self, path: &Path) -> FsResult<BytesMut> {
        self.list_status_bytes(path).await
    }

    async fn set_attr(&self, path: &Path, opts: SetAttrOpts) -> FsResult<()> {
        self.set_attr(path, opts).await?;
        Ok(())
    }

    async fn list_options(&self, path: &Path, opts: ListOptions) -> FsResult<Vec<FileStatus>> {
        Ok(self.list_options(path, opts).await?.take())
    }

    async fn list_options_bytes(&self, path: &Path, opts: ListOptions) -> FsResult<BytesMut> {
        self.list_options_bytes(path, opts).await
    }

    async fn list_stream(&self, path: &Path, opts: ListOptions) -> FsResult<ListStream> {
        self.list_stream(path, opts).await
    }
}
