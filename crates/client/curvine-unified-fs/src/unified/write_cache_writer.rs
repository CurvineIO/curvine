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

use crate::{UfsFileSystem, UfsWriter, UnifiedWriter};
use bytes::{Bytes, BytesMut};
use curvine_client_core::file::{CurvineFileSystem, FsWriter};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Writer};
use curvine_io::DataSlice;
use curvine_model::{CreateFileOpts, FileStatus, OpenFlags, SetAttrOpts};
use curvine_runtime::runtime::RpcRuntime;
use log::{debug, warn};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time;

const WRITE_CACHE_ENQUEUE_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_CACHE_COMPLETE_TIMEOUT: Duration = Duration::from_secs(5);

enum MirrorTask {
    Write {
        pos: i64,
        data: Bytes,
    },
    Flush,
    Complete {
        opts: Option<SetAttrOpts>,
        tx: oneshot::Sender<FsResult<()>>,
    },
}

struct MirrorState {
    tx: mpsc::Sender<MirrorTask>,
    handle: JoinHandle<()>,
}

pub struct WriteCacheWriter {
    primary: UfsWriter,
    ufs: UfsFileSystem,
    cv_path: Path,
    ufs_path: Path,
    path: Path,
    status: FileStatus,
    pos: i64,
    mirror_pos: i64,
    chunk: BytesMut,
    chunk_size: usize,
    cv: CurvineFileSystem,
    /// Create opts for the Curvine mirror target, taken on first use.
    mirror_opts: Option<CreateFileOpts>,
    /// Set when the mirror could not be created, so it is never retried for
    /// this handle.
    mirror_disabled: bool,
    mirror: Option<MirrorState>,
    /// True once a non-empty chunk was written through the primary writer.
    ///
    /// A handle that wrote nothing must not open a mirror at close: the empty
    /// mirror would be published as the valid cache copy and hide the complete
    /// object from every reader.
    wrote: bool,
    /// Whether the open flags may change the object without a write (`O_CREAT`
    /// can create an empty object, `O_TRUNC` empties one). An older cache entry
    /// is then stale and has to be dropped even though no mirror is opened.
    invalidate_unwritten: bool,
}

impl WriteCacheWriter {
    #[expect(
        clippy::result_large_err,
        reason = "returns UnifiedWriter on error so the caller can fall back to uncached write"
    )]
    pub async fn new(
        primary: UnifiedWriter,
        cv: CurvineFileSystem,
        ufs: UfsFileSystem,
        cv_path: Path,
        ufs_path: Path,
        opts: CreateFileOpts,
        flags: OpenFlags,
    ) -> Result<Self, (UnifiedWriter, FsError)> {
        let primary = match UfsWriter::try_from_unified(primary) {
            Ok(primary) => primary,
            Err(writer) => {
                return Err((
                    *writer,
                    FsError::common("write cache requires a UFS writer primary"),
                ))
            }
        };
        let chunk_size = primary.chunk_size();
        let pos = primary.pos();
        let path = primary.path().clone();
        let status = primary.status().clone();

        // The mirror is opened on first use, not here: this constructor runs
        // inside `->create`, where the kernel holds the parent directory's lock,
        // so a master round trip here serialises every create in that directory.
        Ok(Self {
            primary,
            ufs,
            cv_path,
            ufs_path,
            path,
            status,
            pos,
            mirror_pos: pos,
            chunk: BytesMut::with_capacity(chunk_size),
            chunk_size,
            cv,
            mirror_opts: Some(opts),
            mirror_disabled: false,
            mirror: None,
            wrote: false,
            invalidate_unwritten: flags.create() || flags.truncate(),
        })
    }

    /// Open the Curvine mirror on first use and drop a stale cache entry for the
    /// same path first.
    ///
    /// Runs from a write, a flush or `complete`, all of which happen outside the
    /// VFS create lock.
    async fn ensure_mirror(&mut self) {
        if self.mirror.is_some() || self.mirror_disabled {
            return;
        }
        let Some(opts) = self.mirror_opts.clone() else {
            return;
        };

        if let Err(e) = self.cv.delete_with_opts(&self.cv_path, false, true).await {
            if !matches!(e, FsError::FileNotFound(_)) {
                warn!("failed to delete cache for {}: {}", self.cv_path, e);
            }
        }

        let cv_flags = OpenFlags::new_write_only()
            .set_create(true)
            .set_overwrite(true);
        let cv_writer = match self
            .cv
            .open_with_opts(&self.cv_path, mirror_create_opts(opts), cv_flags)
            .await
        {
            Ok(writer) => writer,
            Err(e) => {
                warn!(
                    "disable write cache mirror for cv_path={}, ufs_path={}: {}",
                    self.cv_path, self.ufs_path, e
                );
                self.mirror_disabled = true;
                return;
            }
        };

        let (tx, rx) = mpsc::channel(self.cv.conf().client.write_chunk_num.max(1));
        let handle = self.cv.fs_context_ref().rt().spawn(mirror_worker(
            self.cv.clone(),
            self.cv_path.clone(),
            cv_writer,
            rx,
        ));
        self.mirror = Some(MirrorState { tx, handle });
    }

    fn mirror_active(&self) -> bool {
        self.mirror.is_some()
    }

    fn abandon_mirror(&mut self, reason: impl AsRef<str>) {
        self.mirror_disabled = true;
        if let Some(_mirror) = self.mirror.take() {
            warn!(
                "disable write cache mirror for cv_path={}, ufs_path={}: {}",
                self.cv_path,
                self.ufs_path,
                reason.as_ref()
            );
            // Drop the sender so the worker drains, cancels the Curvine writer,
            // and cleans up the partial mirror file before exiting. Aborting the
            // task would drop `FsWriter` without `cancel()` (its `Drop` only
            // logs), leaking server-side resources.
        }
    }

    fn mirror_attr(&self, opts: Option<SetAttrOpts>, ufs_mtime: i64) -> Option<SetAttrOpts> {
        let mut opts = opts.unwrap_or_default();
        opts.ufs_mtime = Some(ufs_mtime);
        Some(opts)
    }

    async fn complete_mirror(&mut self, opts: Option<SetAttrOpts>) {
        let Some(mirror) = self.mirror.take() else {
            return;
        };

        let (tx, rx) = oneshot::channel();
        match time::timeout(
            WRITE_CACHE_ENQUEUE_TIMEOUT,
            mirror.tx.send(MirrorTask::Complete { opts, tx }),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                warn!(
                    "failed to enqueue write cache complete for cv_path={}, ufs_path={}: {}",
                    self.cv_path, self.ufs_path, e
                );
                // Worker already exited and ran its cancel/cleanup path.
                return;
            }
            Err(_) => {
                warn!(
                    "write cache complete enqueue timed out for cv_path={}, ufs_path={}",
                    self.cv_path, self.ufs_path
                );
                // Cooperative shutdown: the worker finishes the current op,
                // then cancels the writer and cleans up.
                return;
            }
        }

        match time::timeout(WRITE_CACHE_COMPLETE_TIMEOUT, rx).await {
            Ok(Ok(Ok(()))) => {
                debug!(
                    "write cache mirror complete, cv_path={}, ufs_path={}",
                    self.cv_path, self.ufs_path
                );
                let _ = mirror.handle.await;
            }
            Ok(Ok(Err(e))) => {
                warn!(
                    "write cache complete failed for cv_path={}, ufs_path={}: {}",
                    self.cv_path, self.ufs_path, e
                );
            }
            Ok(Err(e)) => {
                warn!(
                    "write cache worker stopped before complete for cv_path={}, ufs_path={}: {}",
                    self.cv_path, self.ufs_path, e
                );
            }
            Err(_) => {
                warn!(
                    "write cache complete timeout after {:?}, cv_path={}, ufs_path={}",
                    WRITE_CACHE_COMPLETE_TIMEOUT, self.cv_path, self.ufs_path
                );
                // Cooperative: the worker keeps draining queued writes and
                // completes (or cancels + cleans up) on its own in the
                // background, so the Curvine writer is never dropped unclosed.
            }
        }
    }

    async fn enqueue_mirror_write(&mut self, pos: i64, data: Bytes) {
        let Some(mirror) = self.mirror.as_ref() else {
            return;
        };

        match time::timeout(
            WRITE_CACHE_ENQUEUE_TIMEOUT,
            mirror.tx.send(MirrorTask::Write { pos, data }),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => self.abandon_mirror(format!("mirror channel closed: {}", e)),
            Err(_) => self.abandon_mirror("mirror enqueue timed out"),
        }
    }

    async fn enqueue_mirror_flush(&mut self) {
        let Some(mirror) = self.mirror.as_ref() else {
            return;
        };

        match time::timeout(
            WRITE_CACHE_ENQUEUE_TIMEOUT,
            mirror.tx.send(MirrorTask::Flush),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => self.abandon_mirror(format!("mirror channel closed: {}", e)),
            Err(_) => self.abandon_mirror("mirror enqueue timed out"),
        }
    }
}

/// Build the create opts used to open the Curvine mirror target.
///
/// The in-flight mirror file must never look valid: until `complete_mirror`
/// publishes the final UFS mtime, force `storage_policy.ufs_mtime = 0` so
/// `cv_valid` rejects the partially mirrored file, regardless of what the
/// caller passed (e.g. sync-write opts that already carry a UFS mtime).
fn mirror_create_opts(mut opts: CreateFileOpts) -> CreateFileOpts {
    opts.storage_policy.ufs_mtime = 0;
    opts
}

async fn cleanup_write_cache_file(cv: CurvineFileSystem, cv_path: Path) {
    if let Err(e) = cv.delete_with_opts(&cv_path, false, true).await {
        if !matches!(e, FsError::FileNotFound(_)) {
            warn!("failed to cleanup write cache mirror {}: {}", cv_path, e);
        }
    }
}

async fn mirror_worker(
    cv: CurvineFileSystem,
    cv_path: Path,
    mut writer: FsWriter,
    mut rx: mpsc::Receiver<MirrorTask>,
) {
    let mut completed = false;

    while let Some(task) = rx.recv().await {
        match task {
            MirrorTask::Write { pos, data } => {
                if let Err(e) = writer.fuse_write(pos, DataSlice::Bytes(data)).await {
                    warn!("write cache mirror write failed for {}: {}", cv_path, e);
                    break;
                }
            }
            MirrorTask::Flush => {
                if let Err(e) = writer.flush().await {
                    warn!("write cache mirror flush failed for {}: {}", cv_path, e);
                    break;
                }
            }
            MirrorTask::Complete { opts, tx } => {
                let res = writer.complete_with_attr(opts).await;
                completed = res.is_ok();
                let _ = tx.send(res);
                break;
            }
        }
    }

    if !completed {
        let _ = writer.cancel().await;
        cleanup_write_cache_file(cv, cv_path).await;
    }
}

impl Writer for WriteCacheWriter {
    fn status(&self) -> &FileStatus {
        &self.status
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn pos(&self) -> i64 {
        self.pos
    }

    fn pos_mut(&mut self) -> &mut i64 {
        &mut self.pos
    }

    fn chunk_mut(&mut self) -> &mut BytesMut {
        &mut self.chunk
    }

    fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    async fn write_chunk(&mut self, chunk: DataSlice) -> FsResult<i64> {
        let data = chunk.to_bytes();
        if data.is_empty() {
            return Ok(0);
        }

        let len = data.len() as i64;
        let mirror_pos = self.mirror_pos;

        if let Err(e) = self
            .primary
            .async_write(DataSlice::Bytes(data.clone()))
            .await
        {
            self.abandon_mirror("ufs write failed");
            return Err(e);
        }

        self.wrote = true;
        self.ensure_mirror().await;
        if self.mirror_active() {
            self.enqueue_mirror_write(mirror_pos, data).await;
            self.mirror_pos += len;
        }

        Ok(len)
    }

    async fn flush(&mut self) -> FsResult<()> {
        self.flush_chunk().await?;
        if let Err(e) = self.primary.flush().await {
            self.abandon_mirror("ufs flush failed");
            return Err(e);
        }
        // A flush of an unwritten handle must not open a mirror either: only a
        // write creates one, so there is nothing to flush when none is active.
        if self.mirror_active() {
            self.enqueue_mirror_flush().await;
        }
        Ok(())
    }

    async fn complete(&mut self) -> FsResult<()> {
        self.complete_with_attr(None).await
    }

    async fn complete_with_attr(&mut self, opts: Option<SetAttrOpts>) -> FsResult<()> {
        self.flush_chunk().await?;

        if let Err(e) = self.primary.complete_with_attr(opts.clone()).await {
            self.abandon_mirror("ufs complete failed");
            return Err(e);
        }

        if !self.wrote {
            // Nothing was written, so the object is either untouched (plain
            // open, `O_CREAT` on an existing object) or was created/emptied by
            // the deferred plan. Never open an empty mirror here: publishing it
            // as a valid cache copy would replace a complete object with a
            // zero-length cache inode. Only drop an older cache entry when the
            // flags could have changed the object.
            if self.invalidate_unwritten {
                cleanup_write_cache_file(self.cv.clone(), self.cv_path.clone()).await;
            }
            return Ok(());
        }

        self.ensure_mirror().await;
        if self.mirror_active() {
            match self.ufs.get_status_hinted(&self.ufs_path, false).await {
                Ok(status) => {
                    let opts = self.mirror_attr(opts, status.mtime);
                    self.complete_mirror(opts).await;
                }
                Err(e) => {
                    self.abandon_mirror(format!("failed to get ufs status after complete: {}", e));
                }
            }
        }

        Ok(())
    }

    async fn cancel(&mut self) -> FsResult<()> {
        self.chunk.clear();
        let res = self.primary.cancel().await;
        self.abandon_mirror("ufs writer canceled");
        res
    }

    async fn seek(&mut self, pos: i64) -> FsResult<()> {
        self.flush_chunk().await?;
        if pos != self.pos {
            self.abandon_mirror(format!(
                "non-sequential write offset {}, expected {}",
                pos, self.pos
            ));
            self.mirror_pos = pos;
            self.primary.seek(pos).await?;
            self.pos = pos;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{mirror_create_opts, WriteCacheWriter};
    use crate::unified::{UfsFileSystem, UnifiedFileSystem, UnifiedWriter};
    use curvine_config::ClusterConf;
    use curvine_fs_api::local::{LocalFilesystem, LocalWriter};
    use curvine_fs_api::{Path, Writer};
    use curvine_io::DataSlice;
    use curvine_model::{CreateFileOptsBuilder, OpenFlags};
    use curvine_net::net::InetAddr;
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
    use std::sync::Arc;

    #[test]
    fn mirror_create_opts_forces_zero_ufs_mtime() {
        let opts = CreateFileOptsBuilder::new()
            .ufs_mtime_len(12_345, 678)
            .build();

        let mirror = mirror_create_opts(opts);

        assert_eq!(mirror.storage_policy.ufs_mtime, 0);
    }

    #[test]
    fn mirror_create_opts_preserves_other_fields() {
        let opts = CreateFileOptsBuilder::new()
            .ufs_mtime_len(12_345, 678)
            .build();

        let mirror = mirror_create_opts(opts.clone());

        assert_eq!(mirror.block_size, opts.block_size);
        assert_eq!(mirror.replicas, opts.replicas);
        assert_eq!(mirror.ufs_len, opts.ufs_len);
    }

    fn no_master_conf() -> ClusterConf {
        let mut conf = ClusterConf::default();
        conf.client.master_addrs = vec![InetAddr::new("127.0.0.1", 1)];
        conf.client.conn_timeout_ms = 100;
        conf.client.rpc_timeout_ms = 100;
        conf.client.conn_retry_max_duration_ms = 100;
        conf.client.rpc_retry_max_duration_ms = 100;
        conf
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// An open that writes nothing must not open a mirror at close: publishing an
    /// empty mirror for an existing object replaces its valid cache copy with a
    /// zero-length inode, hiding the intact object from every FUSE reader until
    /// the cache is freed.
    #[test]
    fn unwritten_open_does_not_create_a_mirror() {
        let rt = Arc::new(AsyncRuntime::single());
        let task_rt = rt.clone();
        rt.block_on(async move {
            for flags in [
                OpenFlags::new_write_only().set_create(true),
                OpenFlags::new_write_only(),
            ] {
                let dir = temp_dir("cv-write-cache-unwritten");
                let ufs_file = dir.join("existing.bin");
                std::fs::write(&ufs_file, b"abcdef").unwrap();
                let ufs_path =
                    Path::from_str(format!("file://{}", ufs_file.to_string_lossy())).unwrap();
                let cv_path = Path::from_str("/existing.bin").unwrap();

                let fs = UnifiedFileSystem::with_rt(no_master_conf(), task_rt.clone()).unwrap();
                let ufs = UfsFileSystem::Local(LocalFilesystem::new(1024));
                let primary =
                    UnifiedWriter::Local(LocalWriter::open_append(&ufs_path, 1024).unwrap());
                let opts = CreateFileOptsBuilder::new().build();
                let mut writer = WriteCacheWriter::new(
                    primary,
                    fs.cv().clone(),
                    ufs,
                    cv_path,
                    ufs_path,
                    opts,
                    flags,
                )
                .await
                .map_err(|(_, e)| e)
                .unwrap();

                writer.flush().await.unwrap();
                writer.complete_with_attr(None).await.unwrap();

                assert!(
                    writer.mirror.is_none(),
                    "an unwritten close must not keep a mirror ({flags:?})"
                );
                assert!(
                    !writer.mirror_disabled,
                    "an unwritten close must not even attempt to open a mirror ({flags:?})"
                );
                assert_eq!(std::fs::read(&ufs_file).unwrap(), b"abcdef");
                std::fs::remove_dir_all(&dir).ok();
            }
        });
    }

    /// Negative control for the unwritten case: a handle that writes still opens
    /// the mirror (and fails fast here because no master is running).
    #[test]
    fn written_open_still_attempts_the_mirror() {
        let rt = Arc::new(AsyncRuntime::single());
        let task_rt = rt.clone();
        rt.block_on(async move {
            let dir = temp_dir("cv-write-cache-written");
            let ufs_file = dir.join("existing.bin");
            std::fs::write(&ufs_file, b"abcdef").unwrap();
            let ufs_path =
                Path::from_str(format!("file://{}", ufs_file.to_string_lossy())).unwrap();
            let cv_path = Path::from_str("/existing.bin").unwrap();

            let fs = UnifiedFileSystem::with_rt(no_master_conf(), task_rt.clone()).unwrap();
            let ufs = UfsFileSystem::Local(LocalFilesystem::new(1024));
            let primary = UnifiedWriter::Local(LocalWriter::open_append(&ufs_path, 1024).unwrap());
            let opts = CreateFileOptsBuilder::new().build();
            let mut writer = WriteCacheWriter::new(
                primary,
                fs.cv().clone(),
                ufs,
                cv_path,
                ufs_path,
                opts,
                OpenFlags::new_write_only().set_create(true),
            )
            .await
            .map_err(|(_, e)| e)
            .unwrap();

            writer
                .write_chunk(DataSlice::Bytes(bytes::Bytes::from_static(b"x")))
                .await
                .unwrap();
            assert!(
                writer.mirror_disabled,
                "a write must try to open the mirror"
            );
            writer.complete_with_attr(None).await.unwrap();
            std::fs::remove_dir_all(&dir).ok();
        });
    }
}
