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

use crate::layout::{validate_open_offset, BlockLayout, BlockTruncated};
#[cfg(target_os = "linux")]
use crate::staged_write;
use crate::{write_watermark, BlockReadContext, BlockWriteContext, FileIoBackend, VfsDir};
use crate::{
    BlockChecksum, BlockMeta, BlockState, ChecksumHeader, ChecksumVerify, CHECKSUM_FILE_SUFFIX,
    DEFAULT_CHECKSUM_CHUNK_SIZE,
};
use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_io::{IOError, IOResult, LocalFile};
use curvine_model::ExtendedBlock;
#[cfg(test)]
use curvine_runtime::common::ByteUnit;
use curvine_runtime::common::FileUtils;
use log::info;
use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy)]
pub struct FileLayout;

const ACTIVE_DIR: &str = "active";
const STAGING_DIR: &str = "staging";

/// Work prepared outside the dataset lock, published under it.
///
/// When checksums are enabled, `staging_checksum` is a synced sidecar for the
/// staging block. Dropping an unpublished plan removes it, so every failed
/// finalize path (prepare error, lost reservation, rename error) leaves no
/// orphan sidecar behind.
pub struct FileFinalizePlan {
    final_meta: BlockMeta,
    staging_path: PathBuf,
    private_source: Option<PathBuf>,
    active_path: PathBuf,
    staging_checksum: Option<PathBuf>,
}

impl FileFinalizePlan {
    pub(crate) fn final_meta(&self) -> &BlockMeta {
        &self.final_meta
    }
}

/// The last step of a sidecar publish: sync the directory after the sidecar
/// rename. It only adds durability, so callers run it after releasing the
/// dataset lock, while still holding the block's stripe lock so nothing else
/// changes the block.
#[must_use = "the sidecar rename is not durable until the directory is synced"]
pub struct SidecarSync {
    block_id: i64,
    path: PathBuf,
}

impl SidecarSync {
    /// Sync the directory. On failure the sidecar is removed so the block is
    /// unverified now rather than only after a crash; a reader that already
    /// opened it keeps a consistent pair.
    pub fn finish(self) {
        if let Err(e) = FileLayout::sync_parent_dir(&self.path) {
            log::warn!(
                "block {} published without checksum, sidecar sync failed: {}",
                self.block_id,
                e
            );
            let _ = FileLayout::remove_if_exists(&self.path);
        }
    }
}

impl Drop for FileFinalizePlan {
    fn drop(&mut self) {
        if let Some(path) = self.staging_checksum.take() {
            if let Err(e) = FileLayout::remove_if_exists(&path) {
                log::warn!(
                    "failed to remove unpublished checksum {}: {}",
                    path.display(),
                    e
                );
            }
        }
    }
}

impl FileLayout {
    fn active_dir(dir: &VfsDir) -> PathBuf {
        dir.base_path().join(ACTIVE_DIR)
    }

    fn staging_dir(dir: &VfsDir) -> PathBuf {
        dir.base_path().join(STAGING_DIR)
    }

    fn ensure_layout_dirs(dir: &VfsDir) -> CommonResult<()> {
        FileUtils::create_dir(Self::active_dir(dir), true)?;
        FileUtils::create_dir(Self::staging_dir(dir), true)?;
        Ok(())
    }

    fn block_dir(dir: &VfsDir, meta: &BlockMeta) -> CommonResult<PathBuf> {
        let path = match meta.state() {
            BlockState::Finalized => {
                let block_id = meta.id() as u64;
                let d1 = (block_id >> 48) & 0x1F;
                let d2 = (block_id >> 32) & 0x1F;
                Self::active_dir(dir)
                    .join(format!("b{}", d1))
                    .join(format!("b{}", d2))
            }
            BlockState::Writing
            | BlockState::Recovering
            | BlockState::Allocating
            | BlockState::Finalizing
            // Quarantined is SPDK-only; unreachable here but kept exhaustive.
            | BlockState::Quarantined => Self::staging_dir(dir),
        };

        if path.exists() {
            if !path.is_dir() {
                return err_box!("Path {} not a dir", path.to_string_lossy());
            }
        } else {
            try_err!(fs::create_dir_all(&path));
        }
        Ok(path)
    }

    pub fn block_path(dir: &VfsDir, meta: &BlockMeta) -> CommonResult<PathBuf> {
        Ok(Self::block_dir(dir, meta)?.join(meta.state().get_name(meta.id())))
    }

    /// Checksum sidecar path for a block file path.
    pub fn checksum_path_of(block_path: &Path) -> PathBuf {
        let mut name = OsString::from(block_path.as_os_str());
        name.push(CHECKSUM_FILE_SUFFIX);
        PathBuf::from(name)
    }

    /// Load the sidecar of `block_path`, `Ok(None)` when it does not exist.
    /// Called right after opening the block file under the dataset read lock,
    /// so both belong to the same published generation.
    ///
    /// The header is checked against `file_len` and the sidecar's own size
    /// before the rest is read, and the read is capped at that size, so a
    /// damaged or enlarged sidecar fails without loading it into memory.
    fn read_checksum(
        block_id: i64,
        block_path: &Path,
        file_len: i64,
    ) -> IOResult<Option<BlockChecksum>> {
        let checksum_path = Self::checksum_path_of(block_path);
        let mut file = match File::open(&checksum_path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let invalid = |reason: String| -> IOResult<Option<BlockChecksum>> {
            err_box!(
                "invalid checksum sidecar {}: {}",
                checksum_path.display(),
                reason
            )
        };

        let sidecar_len = file.metadata()?.len();
        let mut buf = vec![0u8; ChecksumHeader::LEN];
        match file.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                return invalid(format!("checksum data too short: {sidecar_len} bytes"));
            }
            Err(e) => return Err(e.into()),
        }
        let header = match ChecksumHeader::parse(&buf) {
            Ok(header) => header,
            Err(e) => return invalid(e.to_string()),
        };
        // Finalize materializes the file to the checksummed length, so a
        // different file length means the block changed afterwards.
        if header.data_len as i64 != file_len {
            return err_box!(
                "Block {} checksum length mismatch: checksum covers {}, file length {}",
                block_id,
                header.data_len,
                file_len
            );
        }
        let expected = match header.encoded_len() {
            Some(len) if len == sidecar_len => len,
            _ => return invalid(format!("size {sidecar_len} does not match its header")),
        };

        // One byte past `expected` detects a sidecar that grew after the size
        // check.
        let rest = expected - ChecksumHeader::LEN as u64;
        (&mut file).take(rest + 1).read_to_end(&mut buf)?;
        if buf.len() as u64 != expected {
            return invalid(format!(
                "size changed while reading, expected {expected} bytes"
            ));
        }
        match BlockChecksum::decode(&buf) {
            Ok(checksum) => Ok(Some(checksum)),
            Err(e) => invalid(e.to_string()),
        }
    }

    fn is_checksum_file(file: &str) -> bool {
        file.ends_with(CHECKSUM_FILE_SUFFIX)
    }

    /// Returns whether a file was removed.
    fn remove_if_exists(path: &Path) -> std::io::Result<bool> {
        match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Persist directory entry changes (unlink, rename) made in `path`'s parent.
    fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
        match path.parent() {
            Some(parent) => File::open(parent)?.sync_all(),
            None => Ok(()),
        }
    }

    /// Compute the sidecar for `block_path` and write it, synced, next to it.
    /// `expected_len` guards against the file changing under the read.
    ///
    /// `incremental` is the checksum a write session accumulated while writing
    /// the block. It is used only when it covers exactly `expected_len` bytes
    /// with the canonical chunk size; otherwise the file is streamed again, so
    /// the published sidecar always describes the bytes that were published.
    fn write_checksum(
        block_path: &Path,
        expected_len: i64,
        incremental: Option<BlockChecksum>,
    ) -> CommonResult<PathBuf> {
        let path = Self::checksum_path_of(block_path);
        let result = (|| -> CommonResult<()> {
            let incremental = incremental
                .filter(|sum| sum.chunk_size() == DEFAULT_CHECKSUM_CHUNK_SIZE)
                .filter(|sum| expected_len >= 0 && sum.data_len() == expected_len as u64);
            let sum = match incremental {
                Some(sum) => sum,
                None => {
                    let sum = BlockChecksum::from_reader(
                        DEFAULT_CHECKSUM_CHUNK_SIZE,
                        File::open(block_path)?,
                    )?;
                    if sum.data_len() != expected_len as u64 {
                        return err_box!(
                            "checksum of {} covered {} bytes, expected {}",
                            block_path.display(),
                            sum.data_len(),
                            expected_len
                        );
                    }
                    sum
                }
            };
            let mut file = File::create(&path)?;
            file.write_all(&sum.encode())?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(e) = result {
            let _ = Self::remove_if_exists(&path);
            return Err(e);
        }
        Ok(path)
    }

    /// `checksum` writes a synced sidecar for the staging file before publish.
    /// `incremental` optionally supplies the checksum of the bytes the write
    /// session wrote, which lets finalize skip re-reading the staging file.
    pub(crate) fn prepare_finalize(
        dir: &VfsDir,
        meta: &BlockMeta,
        committed_len: i64,
        checksum: bool,
        incremental: Option<BlockChecksum>,
    ) -> CommonResult<FileFinalizePlan> {
        Self::prepare_finalize_from(dir, meta, committed_len, checksum, incremental, |_, _| {
            Ok(None)
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn prepare_buffered_complete(
        dir: &VfsDir,
        meta: &BlockMeta,
        committed_len: i64,
        checksum: bool,
        incremental: Option<BlockChecksum>,
        writer: &crate::StagedFileWriter,
    ) -> CommonResult<FileFinalizePlan> {
        Self::prepare_finalize_from(
            dir,
            meta,
            committed_len,
            checksum,
            incremental,
            |path, is_rewrite| {
                if is_rewrite {
                    return err_box!("block {} already has a committed file", meta.id());
                }
                Ok(Some(writer.buffered_complete_source(path)?))
            },
        )
    }

    fn prepare_finalize_from(
        dir: &VfsDir,
        meta: &BlockMeta,
        committed_len: i64,
        checksum: bool,
        incremental: Option<BlockChecksum>,
        private_source: impl FnOnce(&Path, bool) -> CommonResult<Option<PathBuf>>,
    ) -> CommonResult<FileFinalizePlan> {
        let staging_path = Self::block_path(dir, meta)?;
        #[cfg(target_os = "linux")]
        staged_write::require_resolved_checkpoint(&staging_path)?;
        // Sparse seek-past-EOF resize can raise a committed block's logical
        // length on the master without rewriting worker bytes. A later partial
        // rewrite then completes with committed_len larger than the staging
        // file size. Only materialize that logical length for known rewrites;
        // first writes must still match the staging file exactly.
        let mut finalized_probe = meta.clone();
        finalized_probe.state = BlockState::Finalized;
        let active_path = Self::block_path(dir, &finalized_probe)?;
        let is_rewrite = active_path.exists();
        let private_source = private_source(&staging_path, is_rewrite)?;
        if is_rewrite && committed_len >= 0 {
            let current_len = staging_path.metadata()?.len() as i64;
            if committed_len > current_len {
                OpenOptions::new()
                    .write(true)
                    .open(&staging_path)?
                    .set_len(committed_len as u64)?;
            }
        }
        let data_path = private_source.as_deref().unwrap_or(&staging_path);
        let final_meta = BlockMeta::with_final(meta, data_path)?;
        if final_meta.len() != committed_len {
            return err_box!(
                "Block {} length mismatch, expected: {}, actual: {}",
                meta.id(),
                committed_len,
                final_meta.len()
            );
        }

        let active_path = Self::block_path(dir, &final_meta)?;
        let staging_checksum = if checksum {
            Some(Self::write_checksum(data_path, committed_len, incremental)?)
        } else {
            None
        };
        Ok(FileFinalizePlan {
            final_meta,
            staging_path,
            private_source,
            active_path,
            staging_checksum,
        })
    }

    /// Publish order keeps a block from ever pairing with another generation's
    /// sidecar, in memory and after a crash:
    ///
    /// 1. Remove any active sidecar and, if one existed, sync the directory.
    ///    Always done, because a sidecar left by an earlier generation of this
    ///    block id (rewrite, or a failed sidecar delete) is stale either way.
    /// 2. Rename the block. With a new sidecar, sync the directory so the block
    ///    rename is durable before the sidecar can become visible.
    /// 3. Rename the new sidecar. The returned [`SidecarSync`] then syncs the
    ///    directory, which the caller runs after releasing the dataset lock.
    ///    Without that sync the rename can be lost while the block stays, and
    ///    the block would pass as a legacy block whose data is not verified
    ///    (#1813).
    ///
    /// A reboot between the step 2 sync and the step 3 sync can still leave
    /// the block without its sidecar: recovery deletes the staging sidecar,
    /// so the block reads unverified under `AllowMissing`. This narrows that
    /// window but does not close it.
    ///
    /// Outcomes on failure: if step 1 fails, publish fails before the rename
    /// and rollback keeps the committed block and its sidecar. If step 2's
    /// rename fails, rollback keeps the committed block, but its sidecar is
    /// already gone and T5 handles the missing sidecar. If the sync in step 2
    /// or step 3 fails, the new block stays published without a sidecar.
    pub(crate) fn publish_finalize(
        plan: FileFinalizePlan,
    ) -> CommonResult<(BlockMeta, Option<SidecarSync>)> {
        if plan.private_source.is_some() {
            return err_box!("buffered finalize requires its private writer");
        }
        Self::publish_finalize_using(plan, |source, active| FileUtils::rename(source, active))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn publish_buffered_complete(
        plan: FileFinalizePlan,
        writer: &mut crate::StagedFileWriter,
    ) -> CommonResult<(BlockMeta, Option<SidecarSync>)> {
        if plan.private_source.is_none() {
            return err_box!("buffered finalize requires a private file");
        }
        Self::publish_finalize_using(plan, |source, active| {
            Ok(writer.persist_buffered_complete(source, active)?)
        })
    }

    fn publish_finalize_using(
        mut plan: FileFinalizePlan,
        publish_data: impl FnOnce(&Path, &Path) -> CommonResult<()>,
    ) -> CommonResult<(BlockMeta, Option<SidecarSync>)> {
        let active_checksum = Self::checksum_path_of(&plan.active_path);
        if Self::remove_if_exists(&active_checksum)? {
            Self::sync_parent_dir(&active_checksum)?;
        }
        let source = plan.private_source.as_deref().unwrap_or(&plan.staging_path);
        publish_data(source, &plan.active_path)?;
        // Keep the watermark if the rename fails: the staging file can still
        // be reopened, and its recoverable extent must not grow on failure.
        if let Err(e) = write_watermark::remove(&plan.staging_path) {
            log::warn!(
                "block {} published with a stale write watermark: {}",
                plan.final_meta.id(),
                e
            );
        }
        let mut sync = None;
        if let Some(staging_checksum) = plan.staging_checksum.take() {
            let published = Self::sync_parent_dir(&plan.active_path)
                .and_then(|_| fs::rename(&staging_checksum, &active_checksum));
            match published {
                Ok(()) => {
                    sync = Some(SidecarSync {
                        block_id: plan.final_meta.id(),
                        path: active_checksum,
                    })
                }
                Err(e) => {
                    // The block is already visible; keep it and publish
                    // without a sidecar rather than failing a completed rename.
                    log::warn!(
                        "block {} published without checksum, sidecar publish failed: {}",
                        plan.final_meta.id(),
                        e
                    );
                    let _ = Self::remove_if_exists(&staging_checksum);
                    let _ = Self::remove_if_exists(&active_checksum);
                }
            }
        }
        Ok((plan.final_meta.clone(), sync))
    }

    fn block_file(dir: &VfsDir, meta: &BlockMeta) -> CommonResult<String> {
        Ok(Self::block_path(dir, meta)?.to_string_lossy().to_string())
    }

    fn open_device(path: &str, writable: bool) -> IOResult<LocalFile> {
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .create(writable)
            .open(path)?;
        LocalFile::from_file(path, file)
    }

    /// Opens isolated positional I/O for an exclusively owned, known clean
    /// staging block. The caller must keep ownership until the writer is
    /// dropped, and must not finalize an interval whose checkpoint failed.
    #[cfg(target_os = "linux")]
    pub fn open_staged_writer(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        backend: &FileIoBackend,
    ) -> IOResult<crate::StagedFileWriter> {
        if meta.state() != &BlockState::Writing
            || meta.storage_type() == curvine_model::StorageType::SpdkDisk
        {
            return err_box!("block {} is not a writable staging file", meta.id());
        }
        let mut writer = crate::StagedFileWriter::with_payload_writer(
            Self::block_path(dir, meta)?,
            backend.staged_write_at()?,
        )?;
        if let Some(submit) = backend.staged_write_behind() {
            writer.enable_write_behind(submit);
        }
        Ok(writer)
    }

    fn allocate_file(
        dir: &VfsDir,
        block: &ExtendedBlock,
        readable: bool,
    ) -> CommonResult<(BlockMeta, PathBuf, File)> {
        let meta = BlockMeta::with_tmp(block, dir);
        let path = Self::block_path(dir, &meta)?;
        #[cfg(target_os = "linux")]
        staged_write::require_resolved_checkpoint(&path)?;
        let file = OpenOptions::new()
            .read(readable)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok((meta, path, file))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn allocate_staged(
        dir: &VfsDir,
        block: &ExtendedBlock,
        backend: &FileIoBackend,
    ) -> CommonResult<(BlockMeta, crate::StagedFileWriter)> {
        use std::os::unix::fs::PermissionsExt;

        let write_at = backend.staged_write_at()?;
        let (meta, path, file) = Self::allocate_file(dir, block, true)?;
        let opened = file.metadata().and_then(|metadata| {
            if metadata.permissions().mode() & 0o600 == 0o600 {
                Ok(file)
            } else {
                // A create can return a writable handle even if the new mode
                // would deny reopen. Honor that check for restrictive modes.
                OpenOptions::new().read(true).write(true).open(&path)
            }
        });
        match opened {
            Ok(file) => {
                // Allocation verified the checkpoint fence before create_new.
                let mut writer = crate::StagedFileWriter::from_open_file(path, file, write_at);
                if let Some(submit) = backend.staged_write_behind() {
                    writer.enable_write_behind(submit);
                }
                Ok((meta, writer))
            }
            Err(error) => {
                if let Err(cleanup) = fs::remove_file(&path) {
                    log::warn!(
                        "failed to remove {} after {}: {}",
                        path.display(),
                        error,
                        cleanup
                    );
                }
                Err(error.into())
            }
        }
    }

    /// Before resuming a dropped ring checkpoint, detach the inode that an
    /// existing reader may still have pinned. Caller holds the writer stripe.
    #[cfg(target_os = "linux")]
    pub fn detach_staged_checkpoint(&self, dir: &VfsDir, meta: &BlockMeta) -> IOResult<()> {
        staged_write::detach_checkpoint(&Self::block_path(dir, meta)?)
    }

    #[cfg(test)]
    pub(crate) fn write_test_data(dir: &VfsDir, meta: &BlockMeta, size: &str) -> CommonResult<()> {
        let bytes = ByteUnit::from_str(size)?.as_byte();
        LocalFile::write_string(
            Self::block_path(dir, meta)?,
            &"A".repeat(bytes as usize),
            true,
        )?;
        Ok(())
    }
}

impl BlockLayout for FileLayout {
    fn preserves_committed_on_write(&self) -> bool {
        true
    }

    fn allocate(&self, dir: &VfsDir, block: &ExtendedBlock) -> CommonResult<BlockMeta> {
        let (meta, ..) = Self::allocate_file(dir, block, false)?;
        Ok(meta)
    }

    fn prepare_write(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        block: &ExtendedBlock,
    ) -> CommonResult<BlockMeta> {
        if block.len < 0 {
            return err_box!("Invalid file block size: {}", block.len);
        }
        let mut prepared = BlockMeta::new(meta.id(), block.len, dir);
        // A staging rewrite starts from the committed allocation and may grow, so charge the larger size.
        prepared.actual_len = meta.actual_len.max(block.len);

        if meta.is_final() {
            let committed_path = Self::block_path(dir, meta)?;
            let staging_path = Self::block_path(dir, &prepared)?;
            #[cfg(target_os = "linux")]
            staged_write::require_resolved_checkpoint(&staging_path)?;
            if staging_path.exists() {
                return err_box!(
                    "Cannot rewrite block {} because staging file {} already exists",
                    meta.id(),
                    staging_path.display()
                );
            }

            // BlockStore reserves this rewrite before the copy and serializes
            // same-block mutations. Existing readers keep using active while
            // the staging copy runs outside the dataset write lock.
            if let Err(e) = fs::copy(&committed_path, &staging_path) {
                let _ = fs::remove_file(&staging_path);
                return Err(e.into());
            }
        }

        Ok(prepared)
    }

    fn finalize(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        committed_len: i64,
        checksum: bool,
    ) -> CommonResult<BlockMeta> {
        let plan = Self::prepare_finalize(dir, meta, committed_len, checksum, None)?;
        let (meta, sync) = Self::publish_finalize(plan)?;
        if let Some(sync) = sync {
            sync.finish();
        }
        Ok(meta)
    }

    fn scan(&self, dir: &VfsDir) -> CommonResult<Vec<BlockMeta>> {
        Self::ensure_layout_dirs(dir)?;
        let active_dir = FileUtils::list_files(Self::active_dir(dir), true)?;
        let staging_dir = FileUtils::list_files(Self::staging_dir(dir), true)?;
        #[cfg(target_os = "linux")]
        let staging_dir = {
            // A rollback link may be the only name left for a staging block.
            // Resolve before listing blocks or applying their watermarks.
            let interrupted: HashSet<_> = staging_dir
                .iter()
                .filter_map(|file| staged_write::checkpoint_artifact_block(Path::new(file)))
                .collect();
            if interrupted.is_empty() {
                staging_dir
            } else {
                for path in interrupted {
                    staged_write::recover_checkpoint_at_startup(&path)?;
                }
                FileUtils::list_files(Self::staging_dir(dir), true)?
            }
        };

        let mut blocks = vec![];
        let mut active_ids = HashSet::new();
        let mut active_files = HashSet::new();
        let mut active_checksums = vec![];
        for file in active_dir {
            if Self::is_checksum_file(&file) {
                active_checksums.push(file);
            } else if let Ok(meta) = BlockMeta::from_file(&file, BlockState::Finalized, dir) {
                active_ids.insert(meta.id());
                active_files.insert(file);
                blocks.push(meta);
            }
        }
        // Remove sidecars whose block is gone (crash during deallocate).
        for file in active_checksums {
            let block = file.strip_suffix(CHECKSUM_FILE_SUFFIX).unwrap_or(&file);
            if !active_files.contains(block) {
                Self::remove_if_exists(Path::new(&file))?;
            }
        }

        let mut staging_files = Vec::new();
        let mut staging_watermarks = Vec::new();
        for file in staging_dir {
            // A ring's private file is never a recoverable block. Ignore it
            // even if the directory is unable to reclaim it at startup.
            #[cfg(target_os = "linux")]
            if staged_write::is_scratch_file(Path::new(&file)) {
                if let Err(e) = Self::remove_if_exists(Path::new(&file)) {
                    log::warn!(
                        "failed to remove abandoned io_uring scratch file {}: {}",
                        file,
                        e
                    );
                }
                continue;
            }
            // Staging blocks restart as Recovering with unknown content, so
            // any staging checksum sidecar is untrusted.
            if Self::is_checksum_file(&file) {
                Self::remove_if_exists(Path::new(&file))?;
                continue;
            }
            // A temporary watermark is only valid while its writer is alive, so
            // a leftover one is always from a crash during publish.
            if write_watermark::is_temp_sidecar(Path::new(&file)) {
                Self::remove_if_exists(Path::new(&file))?;
                continue;
            }
            if write_watermark::is_sidecar(Path::new(&file)) {
                staging_watermarks.push(file);
                continue;
            }
            staging_files.push(file);
        }
        // Drop watermarks whose staging block is gone (crash during finalize or
        // abort).
        let staging_paths: HashSet<PathBuf> = staging_files.iter().map(PathBuf::from).collect();
        for watermark in staging_watermarks {
            let Some(block) = write_watermark::block_path_of(Path::new(&watermark)) else {
                Self::remove_if_exists(Path::new(&watermark))?;
                continue;
            };
            if !staging_paths.contains(&block) {
                Self::remove_if_exists(Path::new(&watermark))?;
            }
        }

        for file in staging_files {
            // Only bytes that were flushed before the crash may survive. If the
            // truncation fails the durable length is unknown, so the block must
            // not be registered with its unchecked file size.
            if let Some(watermark) = write_watermark::apply(Path::new(&file))? {
                info!(
                    "Truncated staging block {} to its durable write watermark {}",
                    file, watermark
                );
            }
            if let Ok(meta) = BlockMeta::from_file(&file, BlockState::Recovering, dir) {
                // A crash during a rewrite can leave the committed active file
                // and an incomplete staging copy. Prefer the published active
                // generation and discard staging before capacity is reserved.
                if active_ids.contains(&meta.id()) {
                    fs::remove_file(file)?;
                    continue;
                }
                blocks.push(meta);
            }
        }

        Ok(blocks)
    }

    // Filesystem blocks own no under-lock state; offset/file teardown is in deallocate().
    fn release(&self, _dir: &VfsDir, _meta: &BlockMeta) {}

    fn deallocate(&self, dir: &VfsDir, meta: &BlockMeta) -> CommonResult<()> {
        let path = Self::block_path(dir, meta)?;
        #[cfg(target_os = "linux")]
        if !meta.is_final() {
            staged_write::discard_unresolved_checkpoint(&path)?;
        }
        FileUtils::delete_path(&path, false)?;
        // The block is already gone, so a leftover sidecar is harmless here and
        // is removed by the next scan.
        let checksum = Self::checksum_path_of(&path);
        if let Err(e) = Self::remove_if_exists(&checksum) {
            log::warn!("failed to remove checksum {}: {}", checksum.display(), e);
        }
        if let Err(e) = write_watermark::remove(&path) {
            log::warn!(
                "failed to remove write watermark {}: {}",
                write_watermark::path_of(&path).display(),
                e
            );
        }
        Ok(())
    }

    fn open_writer(&self, dir: &VfsDir, meta: &BlockMeta, off: i64) -> IOResult<BlockWriteContext> {
        validate_open_offset(meta, off)?;
        let file = Self::block_file(dir, meta)?;
        #[cfg(target_os = "linux")]
        if !meta.is_final() {
            // The exclusive handoff may repair and detach first. An ordinary
            // open must never write either an unresolved candidate or its backup.
            staged_write::require_resolved_checkpoint(Path::new(&file))?;
        }
        let device = Self::open_device(&file, true)?;
        BlockWriteContext::new(device, 0, meta.len, off)
    }

    fn open_writer_with_checksum(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        off: i64,
        checksum: bool,
    ) -> IOResult<BlockWriteContext> {
        let mut context = self.open_writer(dir, meta, off)?;
        if checksum {
            context.enable_checksum(DEFAULT_CHECKSUM_CHUNK_SIZE);
        }
        Ok(context)
    }

    fn open_reader(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        off: i64,
        logical_len: i64,
        verify: ChecksumVerify,
    ) -> IOResult<BlockReadContext> {
        self.open_reader_with_backend(
            dir,
            meta,
            off,
            logical_len,
            verify,
            &FileIoBackend::default(),
        )
    }

    fn short_circuit(&self, dir: &VfsDir, meta: &BlockMeta) -> CommonResult<Option<String>> {
        let file = Self::block_file(dir, meta)?;
        #[cfg(target_os = "linux")]
        if !meta.is_final() && staged_write::checkpoint_unresolved(Path::new(&file))? {
            return Ok(None);
        }
        Ok(Some(file))
    }
}

impl FileLayout {
    pub(super) fn open_reader_with_backend(
        &self,
        dir: &VfsDir,
        meta: &BlockMeta,
        off: i64,
        logical_len: i64,
        verify: ChecksumVerify,
        backend: &FileIoBackend,
    ) -> IOResult<BlockReadContext> {
        let file = Self::block_file(dir, meta)?;
        // The opened file is the source of truth for bytes that can be read
        // physically, bounded by the logical length below.
        #[cfg(not(target_os = "linux"))]
        let mut device = Self::open_device(&file, false)?;
        #[cfg(target_os = "linux")]
        let mut device = if meta.is_final() {
            Self::open_device(&file, false)?
        } else {
            LocalFile::from_file(
                &file,
                staged_write::open_checkpoint_reader(Path::new(&file))?,
            )?
        };
        if off < 0 || off > logical_len {
            return err_box!(
                "Invalid block offset: {}, block length: {}",
                off,
                logical_len
            );
        }
        // Only the logical range beyond the committed worker length may be a
        // sparse tail (master-side truncate up). Bytes the worker committed
        // must be present; a shorter file means the block was truncated or
        // damaged, and zero-filling it would return corrupted data as success.
        // A block that is still being written has no committed length yet:
        // its file holds the bytes written so far, which may be fewer than
        // the reserved block size.
        if let Some(committed_len) = meta.committed_len() {
            let committed_len = committed_len.min(logical_len);
            if device.len() < committed_len {
                return Err(IOError::create(BlockTruncated {
                    id: meta.id,
                    committed_len,
                    file_len: device.len(),
                }));
            }
        }
        let physical_len = device.len().min(logical_len);
        let file_len = device.len();
        // Only a finalized generation has a published sidecar. Determine the
        // actual verification mode before duplicating an FD for owned reads.
        let checksum = if meta.is_final() && verify.is_enabled() {
            let checksum = Self::read_checksum(meta.id, Path::new(&file), file_len)?;
            if checksum.is_none() && verify == ChecksumVerify::RequireSidecar {
                return err_box!("Block {} has no checksum sidecar", meta.id);
            }
            checksum
        } else {
            None
        };
        if meta.is_final() && logical_len > 0 && physical_len == logical_len && checksum.is_none() {
            backend.attach_reader(&mut device)?;
        }
        let reader = BlockReadContext::with_physical(device, 0, logical_len, physical_len, off)?;
        match checksum {
            Some(checksum) => reader.with_checksum(checksum),
            None => Ok(reader),
        }
    }
}
