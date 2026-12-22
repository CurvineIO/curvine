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

use curvine_core_error::{err_box, try_option_mut};
use curvine_io::DataSlice;
use curvine_rpc::message::{Builder, Message, RequestStatus};
use log::{debug, error};

use crate::codec::{SnapshotDownloadRequestProto, SnapshotDownloadResponseProto};
use crate::snapshot::{FileReader, SnapshotDirGuard, SnapshotDirManager};
use crate::{LabResult, ProtoUtils, RaftUtils};

pub struct SnapshotDownloadHandler {
    reader: Option<FileReader>,
    dir_guard: Option<SnapshotDirGuard>,
    dirs: SnapshotDirManager,
    chunk_size: usize,
    next_seq: i32,
}

impl SnapshotDownloadHandler {
    /// One handler serves one connection, so it also tracks the chunk
    /// sequence: a retried or duplicated read would desynchronize the
    /// additive checksum silently.
    pub fn new(chunk_size: usize, dirs: SnapshotDirManager) -> Self {
        Self {
            reader: None,
            dir_guard: None,
            dirs,
            chunk_size,
            next_seq: 0,
        }
    }

    pub fn open(&mut self, msg: &Message) -> LabResult<Message> {
        if self.reader.is_some() {
            return err_box!("The reader has been initialized");
        }
        Self::expect_seq(msg, 0)?;

        let req = msg.parse_header::<SnapshotDownloadRequestProto>()?;
        let Some(file) = req.snapshot_file.as_ref() else {
            return err_box!("snapshot download request has no file");
        };
        let file = ProtoUtils::snapshot_file_info_from_proto(file.clone());
        let path = RaftUtils::snapshot_file_path(&req.dir, &file.path)?;
        let Some(guard) = self.dirs.pin(req.dir.as_str()) else {
            return err_box!("snapshot directory is being deleted: {}", req.dir);
        };
        let opened = file.check_file(&req.dir).and_then(|_| {
            let reader = FileReader::from_file(&path, req.offset, self.chunk_size)?;
            Ok((reader, path))
        });
        let (reader, path) = opened?;
        self.dir_guard = Some(guard);

        debug!(
            "sender opening snapshot file for transfer: {}, len: {}, offset: {}",
            path,
            reader.len(),
            req.offset
        );

        self.reader = Some(reader);
        self.next_seq = 1;
        let rep = Builder::success(msg)
            .proto_header(SnapshotDownloadResponseProto::default())
            .build();
        Ok(rep)
    }

    pub fn read_chunk(&mut self, req: &Message) -> LabResult<Message> {
        Self::expect_seq(req, self.next_seq)?;
        self.next_seq += 1;

        let reader = try_option_mut!(self.reader);
        let builder = if !reader.has_remaining() {
            let checksum = reader.checksum();
            debug!(
                "sender snapshot file transfer complete, checksum: {}, len: {}",
                checksum,
                reader.len()
            );
            let header = SnapshotDownloadResponseProto {
                is_last: true,
                checksum,
            };
            let _ = self.reader.take();
            let _ = self.dir_guard.take();
            Builder::success(req).proto_header(header)
        } else {
            let chunk = reader.read_chunk()?;
            Builder::success(req).data(DataSlice::Buffer(chunk))
        };

        Ok(builder.build())
    }

    pub fn handle(&mut self, msg: &Message) -> LabResult<Message> {
        let res = match msg.request_status() {
            RequestStatus::Open => self.open(msg),

            RequestStatus::Running => self.read_chunk(msg),

            _ => err_box!("Unsupported request type"),
        };

        match res {
            Ok(rep) => Ok(rep),
            Err(e) => {
                let _ = self.reader.take();
                let _ = self.dir_guard.take();
                error!("handler error: {}", e);
                Ok(msg.error_ext(&e))
            }
        }
    }

    fn expect_seq(msg: &Message, expected: i32) -> LabResult<()> {
        if msg.seq_id() != expected {
            return err_box!(
                "out-of-order snapshot request: seq {}, expected {}",
                msg.seq_id(),
                expected
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use curvine_runtime::common::{FileUtils, Utils};

    use crate::{ProtoUtils, SnapshotFileList};

    use super::*;

    #[tokio::test]
    async fn a_failed_chunk_releases_the_directory_pin() {
        let dir = Utils::test_sub_dir(format!("openraft-dl-pin-{}", Utils::rand_id()));
        FileUtils::create_dir(&dir, true).unwrap();
        std::fs::write(format!("{}/000005.sst", dir), b"data").unwrap();
        let mut files = SnapshotFileList::scan(&dir).unwrap();
        let file = files.files.remove(0);

        let dirs = SnapshotDirManager::new();
        let mut handler = SnapshotDownloadHandler::new(4, dirs.clone());
        let open_req = SnapshotDownloadRequestProto {
            dir: dir.clone(),
            snapshot_file: Some(ProtoUtils::snapshot_file_info_to_proto(&file)),
            offset: 0,
        };
        let open = Builder::new()
            .request(RequestStatus::Open)
            .seq_id(0)
            .proto_header(open_req)
            .build();
        handler.handle(&open).unwrap();

        dirs.retire(dir.as_str());
        dirs.sweep().await;
        assert!(
            FileUtils::exists(&dir),
            "an open download must pin the directory"
        );

        let failed = Builder::new()
            .request(RequestStatus::Running)
            .seq_id(99)
            .build();
        handler.handle(&failed).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while FileUtils::exists(&dir) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a failed transfer must release the pin");
    }
}
