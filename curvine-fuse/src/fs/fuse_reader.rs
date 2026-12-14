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

use crate::fs::operator::Read;
use crate::fuse_metrics::{
    mono_now, FuseMetrics, ReadQueueGuard, ReadWaitMetrics, ReadWaitTimer, IO_TYPE_READ,
};
use crate::session::FuseResponse;
use curvine_client::unified::UnifiedReader;
use curvine_config::FuseConf;
use curvine_error::FsResult;
use curvine_error::{ErrorKind, FsError};
use curvine_fs_api::{Path, Reader};
use curvine_model::FileStatus;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::channel::{
    AsyncChannel, AsyncReceiver, AsyncSender, CallChannel, CallSender,
};
use curvine_runtime::sync::ErrorMonitor;
use log::debug;
use log::{error, warn};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

/// Monotonic milliseconds since this process started; the idle-reclaim clock.
/// Wall-clock time must not be used: the reaper compares stamps across threads.
pub(crate) fn mono_ms() -> u64 {
    static EPOCH: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);
    EPOCH.elapsed().as_millis() as u64
}

enum ReadTask {
    Read(i64, usize, FuseResponse, Option<ReadQueueGuard>),
    Complete(CallSender<FsResult<()>>, Option<FuseResponse>),
    Reclaim(CallSender<bool>, u64),
}

pub struct FuseReader {
    path: Path,
    len: i64,
    sender: AsyncSender<ReadTask>,
    err_monitor: Arc<ErrorMonitor<FsError>>,
    status: FileStatus,
    read_wait_metrics: Option<Arc<ReadWaitMetrics>>,
    /// `mono_ms()` of the last read this handle served; the idle TTL is
    /// measured from it. Written only by `read()`.
    last_read_ms: AtomicU64,
    /// Count of reads this handle served, starting at 1. A sweep compares it
    /// against `last_visit_seq` to tell whether anything happened since the
    /// last visit without depending on the clock's granularity (two reads in
    /// the same millisecond are still distinguishable). Shared with the reader
    /// task so a queued reclaim can tell that a read landed after the sweep
    /// decided to ask.
    read_seq: Arc<AtomicU64>,
    /// `read_seq` value the reaper last acted on (0: never visited). A sweep
    /// skips a handle whose sequence has not advanced since, so a handle that
    /// gave everything back costs one load per sweep and no queue round-trip.
    last_visit_seq: AtomicU64,
}

impl FuseReader {
    pub fn new(conf: &FuseConf, rt: Arc<Runtime>, reader: UnifiedReader) -> Self {
        let wait_metrics = conf
            .metrics_enabled
            .then(|| FuseMetrics::get().read_wait_metrics());
        Self::new_with_wait_metrics(conf, rt, reader, wait_metrics)
    }

    fn new_with_wait_metrics(
        conf: &FuseConf,
        rt: Arc<Runtime>,
        reader: UnifiedReader,
        read_wait_metrics: Option<Arc<ReadWaitMetrics>>,
    ) -> Self {
        let path = reader.path().clone();
        let len = reader.len();
        let err_monitor = Arc::new(ErrorMonitor::new());
        let (sender, receiver) = AsyncChannel::new(conf.stream_channel_size).split();
        let status = reader.status().clone();
        let path_type = reader.path_type();
        let metrics_enabled = conf.metrics_enabled;
        let limit_prefetch_on_seek = conf.limit_prefetch_on_seek;
        let last_read_ms = AtomicU64::new(mono_ms());
        // Starts at 1 so a handle is visited once even if it is never read
        // through this wrapper; that also covers a reader that was read before
        // the handle wrapped it.
        let read_seq = Arc::new(AtomicU64::new(1));

        let monitor = err_monitor.clone();
        let read_clock = read_seq.clone();
        rt.spawn(async move {
            let res = Self::read_future(
                reader,
                receiver,
                read_clock,
                path_type,
                metrics_enabled,
                limit_prefetch_on_seek,
            )
            .await;
            match res {
                Ok(_) => (),

                Err(e) => {
                    if matches!(e.kind(), ErrorKind::FileNotFound) {
                        debug!("fuse reader error: {}", e);
                    } else {
                        error!("fuse reader error: {}", e);
                    }
                    monitor.set_error(e);
                }
            }
        });

        Self {
            path,
            len,
            sender,
            err_monitor,
            status,
            read_wait_metrics,
            last_read_ms,
            read_seq,
            last_visit_seq: AtomicU64::new(0),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> i64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn status(&self) -> &FileStatus {
        &self.status
    }

    fn check_error(&self, e: FsError) -> FsError {
        self.err_monitor.take_error().unwrap_or(e)
    }

    pub async fn read(&self, op: Read<'_>, reply: FuseResponse) -> FsResult<()> {
        // Clock first, then the sequence: the reaper loads them in the opposite
        // order, so a racing read can only look newer than it is, never older.
        self.last_read_ms.store(mono_ms(), Ordering::Relaxed);
        self.read_seq.fetch_add(1, Ordering::Relaxed);
        Self::enqueue_read(
            &self.sender,
            op.arg.offset as i64,
            op.arg.size as usize,
            reply,
            self.read_wait_metrics.as_deref(),
        )
        .await
        .map_err(|e| self.check_error(e))
    }

    async fn enqueue_read(
        sender: &AsyncSender<ReadTask>,
        off: i64,
        len: usize,
        reply: FuseResponse,
        metrics: Option<&ReadWaitMetrics>,
    ) -> FsResult<()> {
        let Some(metrics) = metrics else {
            sender.send(ReadTask::Read(off, len, reply, None)).await?;
            return Ok(());
        };

        if sender.is_bounded() {
            let timer = ReadWaitTimer::start(&metrics.enqueue);
            let reserved = sender.reserve().await;
            timer.finish(reserved.is_ok());
            let permit = reserved?;
            // No suspension between creating the backlog guard and publishing the task.
            permit.send(ReadTask::Read(
                off,
                len,
                reply,
                Some(ReadQueueGuard::new(metrics)),
            ));
        } else {
            // No capacity wait on an unbounded channel; retain queue residence/depth only.
            let task = ReadTask::Read(off, len, reply, Some(ReadQueueGuard::new(metrics)));
            sender.send(task).await?;
        }
        Ok(())
    }

    /// The read sequence this handle should be asked to reclaim for, or `None`
    /// when there is nothing new: no read since the last visit, or a read
    /// younger than the TTL. One clock read plus two loads; the sweep uses it
    /// as a filter.
    fn idle_stamp(&self, now_ms: u64, ttl_ms: u64) -> Option<u64> {
        // Sequence first, then the clock. `read()` publishes the clock before
        // the sequence, so a read racing this pair makes the gate see a clock
        // at least as new as the sequence it acts on: the gate errs towards not
        // asking. A read that still lands after it is caught by the sequence
        // re-check in the reader task.
        let seq = self.read_seq.load(Ordering::Relaxed);
        let last = self.last_read_ms.load(Ordering::Relaxed);
        if seq <= self.last_visit_seq.load(Ordering::Relaxed) {
            return None;
        }
        (now_ms.saturating_sub(last) >= ttl_ms).then_some(seq)
    }

    /// Cheap sweep pre-filter: true when a read has landed since the last
    /// visit and the handle is past the idle TTL.
    pub(crate) fn needs_reclaim(&self, now_ms: u64, ttl_ms: u64) -> bool {
        self.idle_stamp(now_ms, ttl_ms).is_some()
    }

    /// Give back the prefetch memory an open-but-idle handle still holds.
    ///
    /// The kernel keeps open handles alive, so a reader that read once and is
    /// never touched again would hold its UFS window (several MiB) until close.
    /// The reclaim runs as a task on the reader's own queue, behind any reads
    /// already enqueued, so it can drop state without racing a read. A handle
    /// that has not been read since its last visit is not asked again, so an
    /// idle handle costs no queue traffic in steady state.
    /// Returns whether anything was released.
    pub async fn reclaim_idle(&self, now_ms: u64, ttl_ms: u64) -> bool {
        let Some(stamp) = self.idle_stamp(now_ms, ttl_ms) else {
            return false;
        };

        let (tx, rx) = CallChannel::channel();
        let ask = async {
            if self
                .sender
                .send(ReadTask::Reclaim(tx, stamp))
                .await
                .is_err()
            {
                return None;
            }
            // The task answers behind any reads already enqueued. A slow read
            // must not stall the whole sweep, so the control message gets a
            // short budget; the visit is only recorded once the reader answers,
            // so a timed-out ask is retried on a later sweep.
            rx.receive().await.ok()
        };
        match tokio::time::timeout(Duration::from_millis(100), ask).await {
            Ok(Some(reclaimed)) => {
                self.last_visit_seq.store(stamp, Ordering::Relaxed);
                reclaimed
            }
            _ => false,
        }
    }

    pub async fn complete(&self, reply: Option<FuseResponse>) -> FsResult<()> {
        let fun = async {
            let (rx, tx) = CallChannel::channel();
            self.sender.send(ReadTask::Complete(rx, reply)).await?;
            // Double `?`: unwrap the channel receive, then propagate the real
            // backend complete result.
            tx.receive().await??;
            Ok::<(), FsError>(())
        };
        fun.await.map_err(|e| self.check_error(e))
    }

    async fn read_future(
        mut reader: UnifiedReader,
        mut req_receiver: AsyncReceiver<ReadTask>,
        read_seq: Arc<AtomicU64>,
        path_type: &'static str,
        metrics_enabled: bool,
        limit_prefetch_on_seek: bool,
    ) -> FsResult<()> {
        let mut limited = false;
        while let Some(task) = req_receiver.recv().await {
            match task {
                ReadTask::Read(off, len, reply, queue) => {
                    if let Some(queue) = queue {
                        queue.dequeued();
                    }
                    let io_start = if metrics_enabled {
                        Some(mono_now())
                    } else {
                        None
                    };
                    let inflight = FuseMetrics::stream_io_guard(metrics_enabled, IO_TYPE_READ);
                    if limit_prefetch_on_seek {
                        // Scattered reads only need the requested range. Restore the file
                        // length once when streaming resumes so later reads skip this update.
                        if off != reader.pos() {
                            reader.set_read_end(off.saturating_add_unsigned(len as u64));
                            limited = true;
                        } else if limited {
                            reader.set_read_end(reader.len());
                            limited = false;
                        }
                    }
                    let data = reader.fuse_read(off, len).await;
                    drop(inflight);

                    if let Some(start) = io_start {
                        let ok = data.is_ok();
                        // Actual bytes read (short reads count actual); requested
                        // size is `len` (the request-size distribution).
                        let bytes = data
                            .as_ref()
                            .map(|v| v.iter().map(|s| s.len() as u64).sum())
                            .unwrap_or(0);
                        FuseMetrics::get().record_stream_io(
                            IO_TYPE_READ,
                            path_type,
                            ok,
                            bytes,
                            len as u64,
                            start.elapsed().as_micros() as u64,
                        );
                    }

                    if let Err(e) = reply.send_data(data.map_err(|x| x.into())).await {
                        // Losing this reply receiver must not kill the shared worker.
                        warn!("failed to send FUSE read reply: {}", e);
                    }
                }

                ReadTask::Reclaim(tx, stamp) => {
                    // A read may have landed between the sweep's gate and this
                    // task; it rebuilt the window, so dropping it now would only
                    // cost the next read a refetch. Decline: the newer sequence
                    // is past the recorded visit, so a later sweep retries once
                    // the handle has been idle for a full TTL again.
                    let reclaimed = if read_seq.load(Ordering::Relaxed) > stamp {
                        false
                    } else {
                        reader.reclaim_idle().await
                    };
                    let _ = tx.send(reclaimed);
                }

                ReadTask::Complete(tx, reply) => {
                    // Complete/release IO accounting lives at send_stream to avoid double-counting.
                    let res = reader.complete().await;
                    // Deliver the real backend result to the caller (tx) first,
                    // then the kernel reply.
                    crate::fs::deliver_stream_result(res, tx, reply).await?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::state::FileHandle;
    use crate::fuse_metrics::{
        ActiveGuard, FuseMetrics, FuseReqCtx, FuseReqKind, FuseReqLabels, IO_TYPE_READ,
        STAGE_STREAM_IO,
    };
    use crate::raw::fuse_abi::{fuse_in_header, fuse_read_in};
    use crate::session::{FuseResponse, FuseTask};
    use curvine_client::unified::{FallbackFsReader, UfsFileSystem, UnifiedReader};
    use curvine_fs_api::local::{LocalFilesystem, LocalReader};
    use curvine_metrics::Metrics as m;
    use curvine_runtime::runtime::AsyncRuntime;
    use curvine_runtime::sync::channel::AsyncChannel;
    use std::io::Write as _;

    fn metrics_reply(rt: &AsyncRuntime) -> FuseResponse {
        FuseMetrics::ensure_init().unwrap();
        let (tx, mut rx) = AsyncChannel::<FuseTask>::new(16).split();
        rt.spawn(async move { while rx.recv().await.is_some() {} });
        let gauge = m::new_gauge(
            format!("fr_it_active_{}", std::process::id()),
            "test".to_string(),
        )
        .unwrap();
        let labels = FuseReqLabels::new("Read", FuseReqKind::Stream, 64);
        let ctx = FuseReqCtx {
            labels,
            active: Some(ActiveGuard::new(gauge)),
        };
        FuseResponse::new_reply(1, tx, false, Some(ctx))
    }

    fn closed_reply(unique: u64) -> FuseResponse {
        let (tx, rx) = AsyncChannel::<FuseTask>::new(1).split();
        drop(rx);
        FuseResponse::new_reply(unique, tx, false, None)
    }

    fn read_op_arg(offset: u64, size: u32) -> fuse_read_in {
        fuse_read_in {
            fh: 0,
            offset,
            size,
            read_flags: 0,
            lock_owner: 0,
            flags: 0,
            padding: 0,
        }
    }

    async fn read_and_check_reply(reader: &FuseReader, offset: u64, size: u32) {
        let (replies, mut received) = AsyncChannel::new(1).split();
        let reply = FuseResponse::new_reply(offset + 1, replies, false, None);
        let header = fuse_in_header::default();
        let arg = read_op_arg(offset, size);
        reader
            .read(
                Read {
                    header: &header,
                    arg: &arg,
                },
                reply,
            )
            .await
            .unwrap();
        let Some(FuseTask::Reply(data)) = received.recv().await else {
            panic!("missing FUSE data reply");
        };
        assert_eq!(data.header().error, 0);
        assert_eq!(
            data.len() as usize,
            crate::FUSE_OUT_HEADER_LEN + size as usize
        );
    }

    /// Build a fallback reader over a temp file: the Curvine block has no
    /// replicas, so every Curvine read fails with `no available worker` and the
    /// handle serves from the local UFS — the shape of an uncached object on a
    /// cache-mode mount.
    fn fallback_reader_over_temp_file(
        rt: &Arc<AsyncRuntime>,
        file: &std::path::Path,
        len: i64,
    ) -> (UnifiedReader, Path) {
        use curvine_client_core::file::{FsContext, FsReader};
        use curvine_config::ClusterConf;
        use curvine_model::{ExtendedBlock, FileBlocks, FileType, LocatedBlock, StorageType};

        let ctx = Arc::new(FsContext::with_rt(ClusterConf::default(), rt.clone()).unwrap());
        let path = Path::from_str(file.to_string_lossy()).unwrap();
        let block = ExtendedBlock::with_alloc(1, len, StorageType::Disk, FileType::File, None);
        let status = FileStatus {
            len,
            block_size: len,
            ..Default::default()
        };
        let blocks = FileBlocks::new(status, vec![LocatedBlock::new(block, vec![])]);
        let cv = FsReader::new(path.clone(), ctx, blocks).unwrap();
        let ufs = UfsFileSystem::Local(LocalFilesystem::new(4096));
        let reader = FallbackFsReader::new(cv, path.clone(), ufs, false);
        (UnifiedReader::Fallback(reader), path)
    }

    fn flatten(chunks: &[curvine_io::DataSlice]) -> Vec<u8> {
        chunks
            .iter()
            .flat_map(|chunk| chunk.as_slice().iter().copied())
            .collect()
    }

    #[test]
    fn idle_reclaim_frees_the_fallback_window_and_keeps_payload() {
        use curvine_fs_api::Reader;

        const FILE_LEN: usize = 1024 * 1024;
        const READ_SIZE: usize = 1000;

        let dir = std::env::temp_dir().join(format!(
            "cv-fuse-reclaim-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("data.bin");
        let data: Vec<u8> = (0..FILE_LEN).map(|i| (i % 251) as u8).collect();
        std::fs::write(&file, &data).unwrap();

        let rt = Arc::new(AsyncRuntime::current_thread("reader-reclaim-test"));
        rt.block_on(async {
            let (mut reader, _path) = fallback_reader_over_temp_file(&rt, &file, FILE_LEN as i64);
            // Read less than one UFS chunk so the remainder stays buffered in the
            // reader — the state an idle handle would otherwise pin.
            let first = flatten(&reader.fuse_read(0, READ_SIZE).await.unwrap());
            assert_eq!(first, data[..READ_SIZE]);

            // Idle reclaim gives the buffered remainder back.
            assert!(reader.reclaim_idle().await);
            // Nothing left to reclaim on a clean handle.
            assert!(!reader.reclaim_idle().await);

            // The handle keeps its position and payload: the next read refetches
            // from UFS and returns the same bytes.
            let again = flatten(&reader.fuse_read(0, READ_SIZE).await.unwrap());
            assert_eq!(again, first);

            reader.complete().await.unwrap();
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn idle_reclaim_is_gated_by_the_last_read_and_works_through_a_handle() {
        const FILE_LEN: usize = 64 * 1024;
        let dir = std::env::temp_dir().join(format!(
            "cv-fuse-reclaim-gate-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("data.bin");
        std::fs::write(&file, vec![7u8; FILE_LEN]).unwrap();

        let rt = Arc::new(AsyncRuntime::current_thread("reader-reclaim-gate"));
        rt.block_on(async {
            let (reader, _path) = fallback_reader_over_temp_file(&rt, &file, FILE_LEN as i64);
            let conf = FuseConf {
                metrics_enabled: false,
                ..Default::default()
            };
            let reader = Arc::new(FuseReader::new(&conf, rt.clone(), reader));

            // A read without a Curvine replica falls back to the local UFS and
            // leaves the rest of its 4 KiB chunk buffered in the reader.
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                read_and_check_reply(&reader, 0, 1000),
            )
            .await
            .expect("read did not complete");

            // A recent read is not idle.
            assert!(!reader.reclaim_idle(mono_ms(), 60_000).await);
            // Past the TTL the fallback reader's window goes; retry with a later
            // stamp so a slow runner spending the 100 ms budget is not a failure.
            let mut reclaimed = false;
            for i in 1..=5 {
                if reader.reclaim_idle(mono_ms() + 60_001 * i, 60_000).await {
                    reclaimed = true;
                    break;
                }
            }
            assert!(reclaimed);

            // The open handle keeps working after the reclaim (and buffers the
            // remainder of the fresh read again).
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                read_and_check_reply(&reader, 0, 1000),
            )
            .await
            .expect("post-reclaim read did not complete");

            // The handle-level entry point applies the same idle gate.
            let handle = FileHandle::new_backend(
                1,
                1,
                Some(reader.clone()),
                None,
                FileStatus {
                    len: FILE_LEN as i64,
                    ..Default::default()
                },
            );
            assert!(!handle.reclaim_reader_idle(mono_ms(), 60_000).await);
            let mut reclaimed = false;
            for i in 1..=5 {
                if handle
                    .reclaim_reader_idle(mono_ms() + 60_001 * i, 60_000)
                    .await
                {
                    reclaimed = true;
                    break;
                }
            }
            assert!(reclaimed);

            reader.complete(None).await.unwrap();
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A handle that gave everything back must not cost a queue round-trip on
    /// every later sweep: the sweep asks once per read, not once per TTL.
    #[tokio::test]
    async fn idle_reclaim_asks_once_per_idle_period() {
        let (sender, mut rx) = AsyncChannel::<ReadTask>::new(16).split();
        let reader = FuseReader {
            path: Path::from_str("/reclaim-once").unwrap(),
            len: 0,
            sender,
            err_monitor: Arc::new(ErrorMonitor::new()),
            status: FileStatus::default(),
            read_wait_metrics: None,
            last_read_ms: AtomicU64::new(1),
            read_seq: Arc::new(AtomicU64::new(1)),
            last_visit_seq: AtomicU64::new(0),
        };
        let asked = Arc::new(AtomicU64::new(0));
        let answered = asked.clone();
        let worker = tokio::spawn(async move {
            while let Some(task) = rx.recv().await {
                if let ReadTask::Reclaim(tx, _) = task {
                    answered.fetch_add(1, Ordering::Relaxed);
                    let _ = tx.send(false);
                }
            }
        });

        // A recent read is not asked and does not count as a visit.
        assert!(!reader.reclaim_idle(50, 100).await);
        assert_eq!(asked.load(Ordering::Relaxed), 0);
        // Idle past the TTL: exactly one ask.
        assert!(!reader.reclaim_idle(1_000, 100).await);
        assert_eq!(asked.load(Ordering::Relaxed), 1);
        // No read since that visit: a later sweep costs no queue round-trip.
        assert!(!reader.reclaim_idle(1_000_000, 100).await);
        assert_eq!(asked.load(Ordering::Relaxed), 1);
        // A read in the same millisecond still re-arms the visit: the sequence,
        // not the clock, carries "this handle was read again".
        reader.read_seq.store(2, Ordering::Relaxed);
        assert!(!reader.reclaim_idle(1_000, 100).await);
        assert_eq!(asked.load(Ordering::Relaxed), 2);

        drop(reader);
        worker.await.unwrap();
    }

    /// A reclaim queued behind a read that arrived after the sweep's gate must
    /// not drop the window that read rebuilt; the retry for the newer stamp does.
    #[test]
    fn queued_reclaim_skips_a_window_rebuilt_by_a_later_read() {
        const FILE_LEN: usize = 8 * 1024;
        let dir = std::env::temp_dir().join(format!(
            "cv-fuse-reclaim-recheck-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("data.bin");
        std::fs::write(&file, vec![5u8; FILE_LEN]).unwrap();

        let rt = AsyncRuntime::current_thread("reclaim-recheck");
        rt.block_on(async {
            let path = Path::from_str(file.to_string_lossy()).unwrap();
            let mut reader = UnifiedReader::Local(LocalReader::new(&path, 4096).unwrap());
            // 1 KiB read leaves the rest of the 4 KiB chunk buffered.
            let _ = reader.fuse_read(0, 1000).await.unwrap();

            let (tasks, receiver) = AsyncChannel::<ReadTask>::new(4).split();
            let read_seq = Arc::new(AtomicU64::new(1));
            let driver = {
                let read_seq = read_seq.clone();
                async move {
                    // The sweep gated on sequence 1, then a read landed.
                    read_seq.store(2, Ordering::Relaxed);
                    let (reply, answer) = CallChannel::channel();
                    tasks.send(ReadTask::Reclaim(reply, 1)).await.unwrap();
                    assert!(
                        !answer.receive().await.unwrap(),
                        "a live read's window must survive the queued ask"
                    );
                    // The retry for the newer sequence releases the buffered chunk.
                    let (reply, answer) = CallChannel::channel();
                    tasks.send(ReadTask::Reclaim(reply, 2)).await.unwrap();
                    assert!(answer.receive().await.unwrap());
                }
            };
            let clock = read_seq.clone();
            let (res, ()) = tokio::join!(
                FuseReader::read_future(reader, receiver, clock, "local", false, false),
                driver
            );
            res.unwrap();
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn seek_prefetch_updates_for_curvine_and_fallback_read_tasks() {
        use curvine_client::unified::{FallbackFsReader, UfsFileSystem};
        use curvine_client_core::file::{FsContext, FsReader};
        use curvine_config::ClusterConf;
        use curvine_fs_api::local::LocalFilesystem;
        use curvine_model::{
            ExtendedBlock, FileAllocOpts, FileBlocks, FileType, LocatedBlock, StorageType,
        };
        use std::time::Duration;

        const FILE_LEN: i64 = 64 * 1024;
        const READ_SIZE: u32 = 4096;
        let rt = Arc::new(AsyncRuntime::current_thread("seek-prefetch-test"));
        rt.block_on(async {
            let mut conf = ClusterConf::default();
            conf.client.read_chunk_num = 1;
            conf.client.read_parallel = 1;
            conf.client.read_chunk_size = READ_SIZE as usize;
            let ctx = Arc::new(FsContext::with_rt(conf, rt.clone()).unwrap());
            let path = Path::from_str("/seek-prefetch").unwrap();
            // A sparse block exercises real Curvine reads without starting a worker.
            let block = ExtendedBlock::with_alloc(
                1,
                FILE_LEN,
                StorageType::Disk,
                FileType::File,
                Some(FileAllocOpts::with_truncate(FILE_LEN)),
            );
            let status = FileStatus {
                len: FILE_LEN,
                block_size: FILE_LEN,
                ..Default::default()
            };
            let blocks = FileBlocks::new(status, vec![LocatedBlock::new(block, vec![])]);

            for fallback in [false, true] {
                for enabled in [false, true] {
                    let mut cv = FsReader::new(path.clone(), ctx.clone(), blocks.clone()).unwrap();
                    let updates = cv.observe_read_end();
                    let reader = if fallback {
                        let ufs = UfsFileSystem::Local(LocalFilesystem::new(READ_SIZE as usize));
                        UnifiedReader::Fallback(FallbackFsReader::new(cv, path.clone(), ufs, false))
                    } else {
                        UnifiedReader::Cv(cv)
                    };
                    let conf = FuseConf {
                        metrics_enabled: false,
                        limit_prefetch_on_seek: enabled,
                        ..Default::default()
                    };
                    let reader = FuseReader::new(&conf, rt.clone(), reader);
                    // Start in sequence, seek twice, then resume a contiguous stream.
                    for (off, update) in [
                        (0, None),
                        (8192, Some(12288)),
                        (20480, Some(24576)),
                        (24576, Some(FILE_LEN)),
                        (28672, None),
                        (32768, None),
                    ] {
                        tokio::time::timeout(
                            Duration::from_secs(5),
                            read_and_check_reply(&reader, off, READ_SIZE),
                        )
                        .await
                        .expect("FUSE read did not complete");
                        let expected = update.filter(|_| enabled);
                        assert_eq!(
                            updates.try_iter().collect::<Vec<_>>(),
                            expected.as_slice(),
                            "fallback={fallback}, enabled={enabled}, offset={off}"
                        );
                    }
                    reader.complete(None).await.unwrap();
                }
            }
        });
    }

    #[tokio::test]
    async fn read_wait_bounded_backpressure_cancellation_and_dequeue() {
        let metrics = ReadWaitMetrics::for_test();
        let (tx, mut rx) = AsyncChannel::<ReadTask>::new(1).split();
        FuseReader::enqueue_read(&tx, 0, 1, closed_reply(101), Some(&metrics))
            .await
            .unwrap();
        assert_eq!(metrics.depth.get(), 1);
        {
            let blocked = FuseReader::enqueue_read(&tx, 1, 1, closed_reply(102), Some(&metrics));
            tokio::pin!(blocked);
            assert!(futures::poll!(&mut blocked).is_pending());
            assert_eq!(metrics.depth.get(), 1, "capacity waiters are not queued");
        }
        assert_eq!(metrics.enqueue.cancelled.get_sample_count(), 1);
        match rx.recv().await.unwrap() {
            ReadTask::Read(0, 1, _, Some(queue)) => queue.dequeued(),
            _ => panic!("expected only the first instrumented read"),
        }
        assert_eq!(metrics.depth.get(), 0);
        assert_eq!(metrics.queue.success.get_sample_count(), 1);
        assert!(rx.try_recv().unwrap().is_none());

        FuseReader::enqueue_read(&tx, 2, 1, closed_reply(103), Some(&metrics))
            .await
            .unwrap();
        let blocked = FuseReader::enqueue_read(&tx, 3, 1, closed_reply(104), Some(&metrics));
        tokio::pin!(blocked);
        assert!(futures::poll!(&mut blocked).is_pending());
        drop(rx.recv().await.unwrap());
        blocked.await.unwrap();
        assert_eq!(metrics.depth.get(), 1);
        assert!(matches!(
            rx.recv().await,
            Some(ReadTask::Read(3, 1, _, Some(_)))
        ));
        assert_eq!(metrics.depth.get(), 0);
        assert_eq!(metrics.enqueue.success.get_sample_count(), 3);
        assert_eq!(
            metrics.queue.success.get_sample_count(),
            1,
            "discard is not dequeue"
        );
    }

    #[tokio::test]
    async fn read_wait_unbounded_disabled_complete_and_closed_channels() {
        for capacity in [0, 1] {
            let metrics = ReadWaitMetrics::for_test();
            let (tx, mut rx) = AsyncChannel::<ReadTask>::new(capacity).split();
            FuseReader::enqueue_read(&tx, 0, 1, closed_reply(201), Some(&metrics))
                .await
                .unwrap();
            assert_eq!(metrics.depth.get(), 1);
            match rx.recv().await.unwrap() {
                ReadTask::Read(_, _, _, Some(queue)) => queue.dequeued(),
                _ => panic!("enabled Read must carry its backlog guard"),
            }
            assert_eq!(metrics.depth.get(), 0);
            assert_eq!(metrics.queue.success.get_sample_count(), 1);
            assert_eq!(metrics.enqueue.success.get_sample_count(), capacity as u64);
            FuseReader::enqueue_read(&tx, 0, 1, closed_reply(202), None)
                .await
                .unwrap();
            assert!(matches!(
                rx.recv().await,
                Some(ReadTask::Read(_, _, _, None))
            ));
            let (complete, _) = CallChannel::channel();
            tx.send(ReadTask::Complete(complete, None)).await.unwrap();
            assert!(matches!(rx.recv().await, Some(ReadTask::Complete(_, _))));
            assert_eq!(metrics.depth.get(), 0);
            assert_eq!(metrics.enqueue.success.get_sample_count(), capacity as u64);

            drop(rx);
            assert!(
                FuseReader::enqueue_read(&tx, 0, 1, closed_reply(203), Some(&metrics))
                    .await
                    .is_err()
            );
            assert_eq!(metrics.enqueue.error.get_sample_count(), capacity as u64);
            assert_eq!(metrics.enqueue.cancelled.get_sample_count(), 0);
            assert_eq!(metrics.queue.success.get_sample_count(), 1);
            assert_eq!(metrics.depth.get(), 0);
        }
    }

    #[test]
    fn reply_send_error_does_not_kill_reader_worker() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let path_buf = std::env::temp_dir().join(format!(
                "fr_reply_failure_{}_{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            {
                let mut file = std::fs::File::create(&path_buf).unwrap();
                file.write_all(b"reader-worker-survives").unwrap();
            }
            let path = curvine_fs_api::Path::from_str(path_buf.to_str().unwrap()).unwrap();

            let conf = FuseConf {
                metrics_enabled: false,
                ..Default::default()
            };
            let reader = UnifiedReader::Local(LocalReader::new(&path, 4096).unwrap());
            let rt2 = Arc::new(AsyncRuntime::single());
            let fuse_reader = FuseReader::new(&conf, rt2.clone(), reader);
            std::mem::forget(rt2);

            let header = fuse_in_header::default();
            let first_arg = read_op_arg(0, 6);
            fuse_reader
                .read(
                    Read {
                        header: &header,
                        arg: &first_arg,
                    },
                    closed_reply(1),
                )
                .await
                .unwrap();

            // Submit a normal second read. Receiving its response proves that the
            // worker survived the first request's closed reply channel.
            let (reply_tx, mut reply_rx) = AsyncChannel::<FuseTask>::new(1).split();
            let second_arg = read_op_arg(7, 6);
            fuse_reader
                .read(
                    Read {
                        header: &header,
                        arg: &second_arg,
                    },
                    FuseResponse::new_reply(2, reply_tx, false, None),
                )
                .await
                .unwrap();
            fuse_reader.complete(None).await.unwrap();

            assert!(matches!(reply_rx.recv().await, Some(FuseTask::Reply(_))));
            let _ = std::fs::remove_file(&path_buf);
        });
    }

    #[test]
    fn local_reader_task_body_observes_io_with_local_path_type() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            FuseMetrics::ensure_init().unwrap();
            let mx = FuseMetrics::get();
            let dur_before = mx
                .io_duration_us
                .with_label_values(&[IO_TYPE_READ, "local", "success"])
                .get_sample_count();
            let req_before = mx
                .io_requests_total
                .with_label_values(&[IO_TYPE_READ, "local", "success"])
                .get();
            let bytes_before = mx
                .io_bytes_total
                .with_label_values(&[IO_TYPE_READ, "local", "success"])
                .get();
            let size_before = mx
                .io_size_bytes
                .with_label_values(&[IO_TYPE_READ, "local"])
                .get_sample_count();
            let stage_before = mx
                .stage_duration_us
                .with_label_values(&[STAGE_STREAM_IO, "stream", "success"])
                .get_sample_count();

            // A temp file with 4096 bytes of content to read back.
            let path_buf = std::env::temp_dir().join(format!(
                "fr_it_read_{}_{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            {
                let mut f = std::fs::File::create(&path_buf).unwrap();
                f.write_all(&vec![7u8; 4096]).unwrap();
            }
            let path = curvine_fs_api::Path::from_str(path_buf.to_str().unwrap()).unwrap();

            let conf = FuseConf::default(); // metrics_enabled=true, unbounded channel
            let reader = UnifiedReader::Local(LocalReader::new(&path, 4096).unwrap());
            assert_eq!(reader.path_type(), "local");
            let rt2 = Arc::new(AsyncRuntime::single());
            let wait_metrics = ReadWaitMetrics::for_test();
            let fuse_reader = FuseReader::new_with_wait_metrics(
                &conf,
                rt2.clone(),
                reader,
                Some(wait_metrics.clone()),
            );
            // Leak our Arc so this runtime is never the-last-Arc-dropped inside the
            // outer async block (dropping a tokio runtime from an async context panics).
            std::mem::forget(rt2);

            // Request 8192 bytes; the file only has 4096 (a short read).
            let reply = metrics_reply(&rt);
            let header = fuse_in_header::default();
            let arg = read_op_arg(0, 8192);
            let op = Read {
                header: &header,
                arg: &arg,
            };
            fuse_reader.read(op, reply).await.unwrap();

            // Complete is ordered after Read in the actual worker. Await its
            // acknowledgement instead of polling process-global metrics.
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                fuse_reader.complete(None),
            )
            .await
            .expect("reader completed")
            .unwrap();
            assert_eq!(
                wait_metrics.queue.success.get_sample_count(),
                1,
                "production dequeue must record exactly one queue sample"
            );
            assert_eq!(wait_metrics.depth.get(), 0, "dequeue releases backlog");
            assert_eq!(
                wait_metrics.enqueue.success.get_sample_count(),
                0,
                "default unbounded reads do not record capacity waits"
            );

            assert_eq!(
                mx.io_duration_us
                    .with_label_values(&[IO_TYPE_READ, "local", "success"])
                    .get_sample_count(),
                dur_before + 1,
                "read task body observed io_duration_us{{read,local,success}} exactly once"
            );
            assert_eq!(
                mx.io_requests_total
                    .with_label_values(&[IO_TYPE_READ, "local", "success"])
                    .get(),
                req_before + 1,
                "io_requests_total{{read,local,success}} +1"
            );
            assert_eq!(
                mx.io_bytes_total
                    .with_label_values(&[IO_TYPE_READ, "local", "success"])
                    .get(),
                bytes_before + 4096,
                "io_bytes_total uses ACTUAL bytes read (4096, the short read), not requested 8192"
            );
            assert_eq!(
                mx.io_size_bytes
                    .with_label_values(&[IO_TYPE_READ, "local"])
                    .get_sample_count(),
                size_before + 1,
                "io_size_bytes observed once (the requested-size distribution)"
            );
            assert!(
                mx.stage_duration_us
                    .with_label_values(&[STAGE_STREAM_IO, "stream", "success"])
                    .get_sample_count()
                    > stage_before,
                "read backend call also emits stage=stream_io,kind=stream"
            );

            let _ = std::fs::remove_file(&path_buf);
        });
    }
}
