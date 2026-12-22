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
use log::{info, warn};
use tokio::sync::Semaphore;
use tokio::task::{spawn_blocking, JoinSet};

use crate::codec::SnapshotDownloadResponseProto;
use crate::rpc::RaftClientFactory;
use crate::snapshot::{FileWriter, SnapshotClient};
use crate::types::{SnapshotFileInfo, SnapshotFileList};
use crate::{LabError, LabResult, RaftUtils};

struct StagingGuard {
    dir: String,
    keep: bool,
}

impl StagingGuard {
    fn new(dir: impl Into<String>) -> Self {
        Self {
            dir: dir.into(),
            keep: false,
        }
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if self.keep {
            return;
        }
        if let Err(e) = FileUtils::delete_path(&self.dir, true) {
            warn!(
                "failed to clean up snapshot staging directory {}: {}",
                self.dir, e
            );
        }
    }
}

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
}

impl DownloadJob {
    pub fn new(
        node_id: u64,
        snapshot_dir: String,
        files: SnapshotFileList,
        chunk_size: usize,
        parallel: usize,
        factory: RaftClientFactory,
    ) -> Self {
        Self {
            node_id,
            chunk_size,
            parallel,
            snapshot_dir,
            files,
            factory,
        }
    }

    pub async fn run(&mut self) -> LabResult<String> {
        let dir = self.snapshot_dir.clone();
        let mut guard = StagingGuard::new(dir.as_str());
        self.run0().await?;
        guard.keep = true;
        Ok(dir)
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

            tasks.spawn(async move {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .map_err(|e| LabError::other(format!("Snapshot download cancelled: {}", e)))?;

                let writer = FileWriter::from_file(&path, chunk_size)?;
                Self::download_file(&factory, node_id, &dir, file, writer).await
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

    async fn download_file(
        factory: &RaftClientFactory,
        node_id: u64,
        dir: &str,
        file: SnapshotFileInfo,
        writer: FileWriter,
    ) -> LabResult<()> {
        let client = factory.create_client(node_id).await?;
        let mtime = file.mtime;
        let client = SnapshotClient::new(dir.to_string(), file, client);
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
                    let writer = writer.clone();
                    spawn_blocking(move || {
                        writer
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .write_chunk(&buf[..])
                    })
                    .await
                    .map_err(LabError::other)??;
                }
                _ => return err_box!("Unsupported data transfer method"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DownloadJob;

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
}
