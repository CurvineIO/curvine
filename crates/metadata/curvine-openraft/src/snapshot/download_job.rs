// Copyright 2026 OPPO.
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

use std::path::Path;
use std::sync::{Arc, Mutex};

use curvine_core_error::err_box;
use curvine_io::DataSlice;
use curvine_runtime::common::{ByteUnit, FileUtils, TimeSpent};
use log::info;
use tokio::sync::Semaphore;
use tokio::task::{spawn_blocking, JoinSet};

use crate::codec::SnapshotDownloadResponseProto;
use crate::rpc::RaftClientFactory;
use crate::snapshot::{FileWriter, SnapshotClient, StagingCleanup, StagingDir};
use crate::types::{SnapshotFileInfo, SnapshotFileList};
use crate::{LabError, LabResult, RaftUtils};

/// Downloads every file of one snapshot in parallel into `snapshot_dir`.
///
/// Each file is pulled over its own connection in chunks; the last chunk
/// carries the sender's checksum, which the writer verifies against the bytes
/// it wrote. A failed transfer is not retried: the node restarts and downloads
/// the snapshot again.
pub struct DownloadJob {
    node_id: u64,
    chunk_size: usize,
    parallel: usize,
    snapshot_dir: String,
    files: SnapshotFileList,
    factory: RaftClientFactory,
    staging: Option<StagingDir>,
}

impl DownloadJob {
    pub fn new(
        node_id: u64,
        snapshot_dir: String,
        files: SnapshotFileList,
        chunk_size: usize,
        parallel: usize,
        factory: RaftClientFactory,
        cleanup: StagingCleanup,
    ) -> Self {
        Self {
            node_id,
            chunk_size,
            parallel,
            staging: Some(StagingDir::new(snapshot_dir.clone(), cleanup)),
            snapshot_dir,
            files,
            factory,
        }
    }

    /// The staging directory this job writes into.
    pub fn dir(&self) -> &str {
        &self.snapshot_dir
    }

    /// Takes ownership of the downloaded staging directory. Dropping the job
    /// without taking it removes the directory.
    pub fn take_staging(&mut self) -> Option<StagingDir> {
        self.staging.take()
    }

    /// Downloads the snapshot into its staging directory; a failed download
    /// removes the partial directory.
    pub async fn run(&mut self) -> LabResult<()> {
        match self.run0().await {
            Ok(()) => Ok(()),
            Err(e) => {
                if let Some(staging) = self.staging.take() {
                    staging.remove().await;
                }
                Err(e)
            }
        }
    }

    fn get_write_path(&self, file: &SnapshotFileInfo) -> LabResult<String> {
        let path = RaftUtils::snapshot_file_path(&self.snapshot_dir, &file.path)?;
        if let Some(parent) = Path::new(&path).parent() {
            if !parent.exists() {
                FileUtils::create_dir(parent, true)?;
            }
        }

        Ok(path)
    }

    fn effective_parallel(parallel: usize, total: usize) -> usize {
        parallel.max(1).min(total.max(1))
    }

    async fn run0(&mut self) -> LabResult<()> {
        FileUtils::create_dir(&self.snapshot_dir, true)?;

        let total = self.files.files.len();
        let total_bytes: u64 = self.files.files.iter().map(|file| file.len).sum();
        let parallel = Self::effective_parallel(self.parallel, total);
        let spend = TimeSpent::new();
        info!(
            "Snapshot {} download start, files {}, size {}, parallel {}, owner node {}",
            self.files.dir,
            total,
            ByteUnit::new(total_bytes),
            parallel,
            self.node_id
        );

        let semaphore = Arc::new(Semaphore::new(parallel));
        let mut tasks: JoinSet<LabResult<()>> = JoinSet::new();

        for file in self.files.files.iter().cloned() {
            let path = self.get_write_path(&file)?;

            let semaphore = semaphore.clone();
            let factory = self.factory.clone();
            let dir = self.files.dir.clone();
            let node_id = self.node_id;
            let chunk_size = self.chunk_size;
            // The task holds the staging ownership while it can still create
            // its file, so deleting the directory waits until it stops.
            let staging = self.staging.clone();

            tasks.spawn(async move {
                let _staging = staging;
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .map_err(|e| LabError::other(format!("Snapshot download cancelled: {}", e)))?;

                let client = factory
                    .snapshot_client(node_id, dir, file, chunk_size)
                    .await?;
                #[cfg(test)]
                file_create_gate::arrive(&path);
                let writer = FileWriter::from_file(&path, chunk_size)?;
                Self::download_file(client, writer).await
            });
        }

        let mut failure: Option<LabError> = None;
        while let Some(joined) = tasks.join_next().await {
            let err = match joined {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                Err(e) => LabError::from(e),
            };

            tasks.abort_all();
            if failure.is_none() {
                failure = Some(err);
            }
        }

        match failure {
            Some(e) => Err(e),
            None => {
                info!(
                    "Snapshot {} download complete, files {}, size {}, cost {} ms",
                    self.files.dir,
                    total,
                    ByteUnit::new(total_bytes),
                    spend.used_ms()
                );
                Ok(())
            }
        }
    }

    async fn download_file(client: SnapshotClient, writer: FileWriter) -> LabResult<()> {
        let mtime = client.file_mtime();
        let writer = Arc::new(Mutex::new(writer));
        let spend = TimeSpent::new();
        let mut seq_id = 0;

        client.open_file(seq_id).await?;
        seq_id += 1;
        loop {
            let msg = client.read_data(seq_id).await?;
            seq_id += 1;

            // Check whether the read is finished.
            if msg.header_len() > 0 {
                let header: SnapshotDownloadResponseProto = msg.parse_header()?;
                if !header.is_last {
                    return err_box!(
                        "snapshot file {} ended without the last chunk",
                        client.file_path()
                    );
                }

                let (written_len, receiver_checksum) = {
                    let writer = writer.lock().unwrap_or_else(|e| e.into_inner());
                    (writer.write_len(), writer.checksum())
                };
                let sender_checksum = header.checksum;
                if written_len != client.file_len() || sender_checksum != receiver_checksum {
                    return err_box!(
                        "Snapshot file {} verification failed, \
                        written_len: {}, expected_len: {}, \
                        receiver_checksum: {}, sender_checksum: {}",
                        client.file_path(),
                        written_len,
                        client.file_len(),
                        receiver_checksum,
                        sender_checksum
                    );
                }

                let completed = writer.clone();
                spawn_blocking(move || {
                    completed
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .complete(mtime)
                })
                .await
                .map_err(LabError::other)??;

                info!(
                    "Snapshot file {} from {} download complete, len {}, cost {} ms",
                    client.file_path(),
                    client.remote_addr(),
                    ByteUnit::new(client.file_len()),
                    spend.used_ms()
                );
                return Ok(());
            }

            match msg.data {
                DataSlice::Buffer(buf) => {
                    // Bound the staging file by the manifest length: a faulty
                    // sender must not grow it without bound.
                    let expected = client.file_len();
                    let writer = writer.clone();
                    let written = spawn_blocking(move || {
                        let mut writer = writer.lock().unwrap_or_else(|e| e.into_inner());
                        writer.write_chunk(&buf[..])
                    })
                    .await
                    .map_err(LabError::other)??;

                    if written > expected {
                        return err_box!(
                            "snapshot file {} exceeds the expected length {}, got {}",
                            client.file_path(),
                            expected,
                            written
                        );
                    }
                }
                _ => return err_box!("Unsupported data transfer method"),
            }
        }
    }
}

#[cfg(test)]
mod file_create_gate {
    use std::sync::{Condvar, Mutex};

    struct State {
        target: String,
        entered: bool,
    }

    static STATE: Mutex<Option<State>> = Mutex::new(None);
    static CHANGED: Condvar = Condvar::new();

    /// Pauses the file task in its synchronous file-creation section for the
    /// armed path so a test can cancel the job while the task is about to
    /// create its file. Releasing the gate or dropping it resumes the task.
    pub(super) struct Gate;

    impl Gate {
        pub(super) fn arm(target: &str) -> Self {
            *STATE.lock().unwrap_or_else(|e| e.into_inner()) = Some(State {
                target: target.to_string(),
                entered: false,
            });
            Self
        }

        pub(super) fn wait_entered(&self) {
            let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
            while !state.as_ref().is_some_and(|s| s.entered) {
                state = CHANGED.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        }

        pub(super) fn release(self) {}
    }

    impl Drop for Gate {
        fn drop(&mut self) {
            *STATE.lock().unwrap_or_else(|e| e.into_inner()) = None;
            CHANGED.notify_all();
        }
    }

    pub(super) fn arrive(path: &str) {
        let mut state = STATE.lock().unwrap_or_else(|e| e.into_inner());
        match state.as_mut() {
            Some(s) if s.target == path => s.entered = true,
            _ => return,
        }
        CHANGED.notify_all();
        while state.as_ref().is_some_and(|s| s.target == path) {
            state = CHANGED.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use curvine_config::{JournalConf, RaftPeer};
    use curvine_net::net::{ConnState, NetUtils};
    use curvine_rpc::handler::{HandlerService, MessageHandler};
    use curvine_rpc::message::{Builder, Message, RequestStatus};
    use curvine_rpc::server::{RpcServer, ServerConf};
    use curvine_runtime::common::{FileUtils, Utils};
    use curvine_runtime::runtime::Runtime;

    use crate::codec::SnapshotDownloadResponseProto;
    use crate::rpc::RaftClientFactory;
    use crate::snapshot::{SnapshotDownloadHandler, StagingCleanup};
    use crate::{LabError, LabGroup, LabNode, LabResult, SnapshotFileList};
    use curvine_runtime::common::FastHashMap;

    use super::DownloadJob;

    #[derive(Default)]
    struct DownloadStats {
        active: AtomicUsize,
        max_active: AtomicUsize,
    }

    impl DownloadStats {
        fn enter(&self) {
            let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(current, Ordering::SeqCst);
        }

        fn leave(&self) {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct DownloadTestService {
        chunk_size: usize,
        checkpoint_root: String,
        stats: Arc<DownloadStats>,
        open_delay: Duration,
        corrupt_checksum: bool,
    }

    struct DownloadTestHandler {
        inner: Mutex<SnapshotDownloadHandler>,
        stats: Arc<DownloadStats>,
        open_delay: Duration,
        corrupt_checksum: bool,
    }

    impl HandlerService for DownloadTestService {
        type Item = DownloadTestHandler;

        fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
            DownloadTestHandler {
                inner: Mutex::new(SnapshotDownloadHandler::new(
                    self.chunk_size,
                    self.checkpoint_root.clone(),
                )),
                stats: self.stats.clone(),
                open_delay: self.open_delay,
                corrupt_checksum: self.corrupt_checksum,
            }
        }
    }

    impl MessageHandler for DownloadTestHandler {
        type Error = LabError;

        fn handle(&self, msg: &Message) -> LabResult<Message> {
            if msg.request_status() == RequestStatus::Open {
                self.stats.enter();
                if !self.open_delay.is_zero() {
                    std::thread::sleep(self.open_delay);
                }
            }

            let result = {
                let mut handler = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                handler.handle(msg)
            };

            if msg.request_status() == RequestStatus::Open {
                self.stats.leave();
            }

            let rep = result?;
            if !self.corrupt_checksum || rep.header_len() == 0 {
                return Ok(rep);
            }
            let mut header: SnapshotDownloadResponseProto = rep.parse_header()?;
            if !header.is_last {
                return Ok(rep);
            }
            header.checksum = header.checksum.wrapping_add(1);
            Ok(Builder::success(msg).proto_header(header).build())
        }
    }

    fn client_factory(port: u16) -> RaftClientFactory {
        let conf = JournalConf {
            hostname: "127.0.0.1".to_string(),
            rpc_port: port,
            journal_addrs: vec![RaftPeer::new(1, "127.0.0.1", port)],
            ..Default::default()
        };

        let mut nodes = FastHashMap::default();
        nodes.insert(1, LabNode::new("127.0.0.1", port as u32));
        let group = LabGroup::new(nodes);

        let rt = Arc::new(Runtime::new("openraft-download-test", 2, 4));
        RaftClientFactory::new(rt, &conf, group).unwrap()
    }

    #[test]
    fn effective_parallel_is_bounded_by_the_file_count() {
        assert_eq!(DownloadJob::effective_parallel(8, 3), 3);
        assert_eq!(DownloadJob::effective_parallel(8, 100), 8);
    }

    #[test]
    fn effective_parallel_never_drops_to_zero() {
        // A zero would create an empty semaphore and block every transfer.
        assert_eq!(DownloadJob::effective_parallel(0, 4), 1);
        assert_eq!(DownloadJob::effective_parallel(8, 0), 1);
    }

    #[tokio::test]
    async fn download_job_copies_files_in_parallel_and_restores_metadata() {
        let source = Utils::test_sub_dir(format!("openraft-dl-src-{}", Utils::rand_id()));
        let data_a: Vec<u8> = (0..6000).map(|i| (i % 251) as u8).collect();
        let data_b: Vec<u8> = (0..3500).map(|i| (i % 241) as u8).collect();
        std::fs::write(Path::new(&source).join("000005.sst"), &data_a).unwrap();
        std::fs::write(Path::new(&source).join("000006.sst"), &data_b).unwrap();
        let files = SnapshotFileList::scan(&source).unwrap();
        assert_eq!(files.files.len(), 2);

        let target_root = Utils::test_sub_dir(format!("openraft-dl-dst-{}", Utils::rand_id()));
        let snapshot_dir = format!("{}/ck-1", target_root);
        let port = NetUtils::hold_available_port();
        let stats = Arc::new(DownloadStats::default());
        let service = DownloadTestService {
            chunk_size: 1024,
            checkpoint_root: Path::new(&source)
                .parent()
                .expect("source has a parent")
                .display()
                .to_string(),
            stats: stats.clone(),
            open_delay: Duration::from_millis(150),
            corrupt_checksum: false,
        };

        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 8;
        let server = RpcServer::new(server_conf, service);
        let stop = server.stop_handle();
        let mut listener = RpcServer::run_server(server);
        listener.wait_startup().await.unwrap();

        let factory = client_factory(port);
        let cleanup = StagingCleanup::new();
        let mut job = DownloadJob::new(
            1,
            snapshot_dir.clone(),
            files.clone(),
            1024,
            2,
            factory,
            cleanup,
        );
        let result = tokio::time::timeout(Duration::from_secs(15), job.run())
            .await
            .expect("parallel download must not hang");
        stop.notify_waiters();

        result.unwrap();
        job.take_staging()
            .expect("a successful download keeps its staging directory")
            .keep();
        let max_active = stats.max_active.load(Ordering::SeqCst);
        assert_eq!(
            max_active, 2,
            "parallel download must keep two files active at the same time"
        );
        for file in &files.files {
            let source_path = Path::new(&source).join(&file.path);
            let target_path = Path::new(&snapshot_dir).join(&file.path);
            assert_eq!(
                std::fs::read(&target_path).unwrap(),
                std::fs::read(&source_path).unwrap()
            );
            let meta = std::fs::metadata(&target_path).unwrap();
            assert_eq!(FileUtils::mtime(&meta).unwrap(), file.mtime);
        }

        let _ = FileUtils::delete_path(&source, true);
        let _ = FileUtils::delete_path(&target_root, true);
    }

    #[tokio::test]
    async fn checksum_mismatch_fails_and_removes_the_staging_directory() {
        let source = Utils::test_sub_dir(format!("openraft-dl-bad-src-{}", Utils::rand_id()));
        let data: Vec<u8> = (0..5000).map(|i| (i % 239) as u8).collect();
        std::fs::write(Path::new(&source).join("000007.sst"), &data).unwrap();
        let files = SnapshotFileList::scan(&source).unwrap();
        assert_eq!(files.files.len(), 1);

        let target_root = Utils::test_sub_dir(format!("openraft-dl-bad-dst-{}", Utils::rand_id()));
        let snapshot_dir = format!("{}/ck-1", target_root);
        let port = NetUtils::hold_available_port();
        let service = DownloadTestService {
            chunk_size: 1024,
            checkpoint_root: Path::new(&source)
                .parent()
                .expect("source has a parent")
                .display()
                .to_string(),
            stats: Arc::new(DownloadStats::default()),
            open_delay: Duration::ZERO,
            corrupt_checksum: true,
        };

        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 8;
        let server = RpcServer::new(server_conf, service);
        let stop = server.stop_handle();
        let mut listener = RpcServer::run_server(server);
        listener.wait_startup().await.unwrap();

        let factory = client_factory(port);
        let mut job = DownloadJob::new(
            1,
            snapshot_dir.clone(),
            files.clone(),
            1024,
            1,
            factory,
            StagingCleanup::new(),
        );
        let result = tokio::time::timeout(Duration::from_secs(15), job.run())
            .await
            .expect("checksum failure must return promptly");
        stop.notify_waiters();

        let err = result.expect_err("a corrupted checksum must fail the download");
        assert!(
            err.to_string().contains("verification failed"),
            "unexpected error: {}",
            err
        );
        assert!(
            !FileUtils::exists(&snapshot_dir),
            "failed download must remove its staging directory: {}",
            snapshot_dir
        );

        let _ = FileUtils::delete_path(&source, true);
        let _ = FileUtils::delete_path(&target_root, true);
    }

    #[tokio::test]
    async fn cancelling_a_download_removes_its_staging_directory() {
        let source = Utils::test_sub_dir(format!("openraft-dl-cancel-src-{}", Utils::rand_id()));
        let data: Vec<u8> = (0..5000).map(|i| (i % 233) as u8).collect();
        std::fs::write(Path::new(&source).join("000008.sst"), &data).unwrap();
        let files = SnapshotFileList::scan(&source).unwrap();
        assert_eq!(files.files.len(), 1);

        let target_root =
            Utils::test_sub_dir(format!("openraft-dl-cancel-dst-{}", Utils::rand_id()));
        let snapshot_dir = format!("{}/ck-1", target_root);
        let port = NetUtils::hold_available_port();
        let service = DownloadTestService {
            chunk_size: 1024,
            checkpoint_root: Path::new(&source)
                .parent()
                .expect("source has a parent")
                .display()
                .to_string(),
            stats: Arc::new(DownloadStats::default()),
            open_delay: Duration::from_millis(500),
            corrupt_checksum: false,
        };

        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 8;
        let server = RpcServer::new(server_conf, service);
        let stop = server.stop_handle();
        let mut listener = RpcServer::run_server(server);
        listener.wait_startup().await.unwrap();

        let factory = client_factory(port);
        let cleanup = StagingCleanup::new();
        let mut job = DownloadJob::new(
            1,
            snapshot_dir.clone(),
            files.clone(),
            1024,
            1,
            factory,
            cleanup.clone(),
        );
        // The open request is still pending when the task is cancelled, as it
        // is when the report RPC connection resets mid-download.
        let handle = tokio::spawn(async move { job.run().await });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !FileUtils::exists(&snapshot_dir) && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            FileUtils::exists(&snapshot_dir),
            "staging directory must exist before cancellation: {}",
            snapshot_dir
        );
        handle.abort();
        let err = handle
            .await
            .expect_err("an aborted download task must be cancelled");
        assert!(err.is_cancelled(), "unexpected join error: {}", err);
        stop.notify_waiters();

        // The removal runs on a blocking worker once the file task is gone.
        wait_for_staging_removal(&cleanup, &snapshot_dir).await;

        let _ = FileUtils::delete_path(&source, true);
        let _ = FileUtils::delete_path(&target_root, true);
    }

    async fn wait_for_staging_removal(cleanup: &StagingCleanup, snapshot_dir: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            cleanup.drain().await;
            if !FileUtils::exists(snapshot_dir) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a cancelled download must remove its staging directory: {}",
                snapshot_dir
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelling_during_file_creation_removes_staging_after_the_file_task_stops() {
        let source = Utils::test_sub_dir(format!("openraft-dl-create-src-{}", Utils::rand_id()));
        let data: Vec<u8> = (0..5000).map(|i| (i % 233) as u8).collect();
        std::fs::write(Path::new(&source).join("000009.sst"), &data).unwrap();
        let files = SnapshotFileList::scan(&source).unwrap();
        assert_eq!(files.files.len(), 1);

        let target_root =
            Utils::test_sub_dir(format!("openraft-dl-create-dst-{}", Utils::rand_id()));
        let snapshot_dir = format!("{}/ck-1", target_root);
        let port = NetUtils::hold_available_port();
        let service = DownloadTestService {
            chunk_size: 1024,
            checkpoint_root: Path::new(&source)
                .parent()
                .expect("source has a parent")
                .display()
                .to_string(),
            stats: Arc::new(DownloadStats::default()),
            open_delay: Duration::ZERO,
            corrupt_checksum: false,
        };

        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 8;
        let server = RpcServer::new(server_conf, service);
        let stop = server.stop_handle();
        let mut listener = RpcServer::run_server(server);
        listener.wait_startup().await.unwrap();

        let factory = client_factory(port);
        let cleanup = StagingCleanup::new();
        let mut job = DownloadJob::new(
            1,
            snapshot_dir.clone(),
            files.clone(),
            1024,
            1,
            factory,
            cleanup.clone(),
        );
        let target_file =
            crate::RaftUtils::snapshot_file_path(&snapshot_dir, &files.files[0].path).unwrap();
        let gate = super::file_create_gate::Gate::arm(&target_file);

        // The file task is paused inside its synchronous file creation when the
        // job future is dropped, as it is when a report connection resets.
        let handle = tokio::spawn(async move { job.run().await });
        gate.wait_entered();
        handle.abort();
        let err = handle
            .await
            .expect_err("an aborted download task must be cancelled");
        assert!(err.is_cancelled(), "unexpected join error: {}", err);
        stop.notify_waiters();

        // The file task still owns the staging directory, so nothing may be
        // removed while it can still create its file.
        cleanup.drain().await;
        assert!(
            FileUtils::exists(&snapshot_dir),
            "staging must survive while the file task is creating a file: {}",
            snapshot_dir
        );

        gate.release();
        wait_for_staging_removal(&cleanup, &snapshot_dir).await;

        let _ = FileUtils::delete_path(&source, true);
        let _ = FileUtils::delete_path(&target_root, true);
    }
}
