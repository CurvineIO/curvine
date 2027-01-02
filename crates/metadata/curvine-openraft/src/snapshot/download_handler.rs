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
use crate::snapshot::FileReader;
use crate::{LabResult, ProtoUtils, RaftUtils};

pub struct SnapshotDownloadHandler {
    reader: Option<FileReader>,
    chunk_size: usize,
    next_seq: i32,
    checkpoint_root: String,
}

impl SnapshotDownloadHandler {
    /// One handler serves one connection, so it also tracks the chunk
    /// sequence: a retried or duplicated read would desynchronize the
    /// additive checksum silently.
    ///
    /// `checkpoint_root` confines served directories.
    pub fn new(chunk_size: usize, checkpoint_root: impl Into<String>) -> Self {
        Self {
            reader: None,
            chunk_size,
            next_seq: 0,
            checkpoint_root: checkpoint_root.into(),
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

        // Confine to the checkpoint root so a forged request cannot read arbitrary paths.
        let dir = RaftUtils::confined_dir(&self.checkpoint_root, &req.dir)?;
        let path = RaftUtils::confined_file(&dir, &file.path)?;

        file.check_file(&dir)?;
        let reader = FileReader::from_file(&path, req.offset, self.effective_chunk_size(&req))?;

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
            Builder::success(req).proto_header(header)
        } else {
            let chunk = reader.read_chunk()?;
            Builder::success(req).data(DataSlice::Buffer(chunk))
        };

        Ok(builder.build())
    }

    /// Caps the read chunk at the receiver's advertised decompression limit.
    fn effective_chunk_size(&self, req: &SnapshotDownloadRequestProto) -> usize {
        let advertised = req.chunk_size as usize;
        if advertised > 0 {
            self.chunk_size.min(advertised)
        } else {
            self.chunk_size
        }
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
    use std::path::Path;

    use curvine_rpc::message::{Builder, Message, RequestStatus};
    use curvine_runtime::common::{FileUtils, Utils};

    use crate::codec::SnapshotDownloadRequestProto;
    use crate::snapshot::FileWriter;
    use crate::{LabError, ProtoUtils, SnapshotFileInfo, SnapshotFileList};

    use super::*;

    /// A test directory's parent is its checkpoint root.
    fn root_of(dir: &str) -> String {
        Path::new(dir)
            .parent()
            .expect("test dir has a parent")
            .display()
            .to_string()
    }

    fn new_handler(chunk_size: usize, dir: &str) -> SnapshotDownloadHandler {
        SnapshotDownloadHandler::new(chunk_size, root_of(dir))
    }

    fn temp_snapshot(name: &str, file_name: &str, data: &[u8]) -> (String, SnapshotFileInfo) {
        let dir = Utils::test_sub_dir(format!("openraft-dl-{name}-{}", Utils::rand_id()));
        FileUtils::create_dir(&dir, true).unwrap();
        std::fs::write(Path::new(&dir).join(file_name), data).unwrap();
        let mut files = SnapshotFileList::scan(&dir).unwrap();
        assert_eq!(files.files.len(), 1);
        (dir, files.files.remove(0))
    }

    fn open_request(dir: &str, file: &SnapshotFileInfo, offset: u64) -> Message {
        let req = SnapshotDownloadRequestProto {
            dir: dir.to_string(),
            snapshot_file: Some(ProtoUtils::snapshot_file_info_to_proto(file)),
            offset,
            chunk_size: 0,
        };
        Builder::new()
            .request(RequestStatus::Open)
            .seq_id(0)
            .proto_header(req)
            .build()
    }

    fn chunk_request(seq_id: i32) -> Message {
        Builder::new()
            .request(RequestStatus::Running)
            .seq_id(seq_id)
            .build()
    }

    #[tokio::test]
    async fn complete_transfer_streams_chunks_and_verifies_checksum() {
        let data: Vec<u8> = (0..5000).map(|i| (i % 251) as u8).collect();
        let (dir, file) = temp_snapshot("stream", "000005.sst", &data);
        let expected_mtime = file.mtime;

        let mut handler = new_handler(1024, &dir);
        let open = handler.handle(&open_request(&dir, &file, 0)).unwrap();
        assert!(open.is_success());
        let header: SnapshotDownloadResponseProto = open.parse_header().unwrap();
        assert!(!header.is_last);

        let dst = Utils::test_file();
        let mut writer = FileWriter::from_file(&dst, 1024).unwrap();
        let mut seq = 1;
        let mut chunks = 0;
        loop {
            let rep = handler.handle(&chunk_request(seq)).unwrap();
            assert!(
                rep.is_success(),
                "chunk {seq} failed: {}",
                rep.data_string()
            );
            if rep.header_len() > 0 {
                let header: SnapshotDownloadResponseProto = rep.parse_header().unwrap();
                assert!(header.is_last);
                assert_eq!(rep.data_len(), 0);
                assert_eq!(header.checksum, writer.checksum());
                assert_eq!(writer.write_len(), file.len);
                writer.complete(expected_mtime).unwrap();
                break;
            }

            let compressed = rep.data_bytes().expect("a data chunk must carry bytes");
            writer.write_chunk(compressed).unwrap();
            chunks += 1;
            seq += 1;
            assert!(seq < 32, "download did not terminate");
        }

        assert_eq!(chunks, 5);
        assert_eq!(std::fs::read(&dst).unwrap(), data);
        let meta = std::fs::metadata(&dst).unwrap();
        assert_eq!(FileUtils::mtime(&meta).unwrap(), expected_mtime);

        let _ = std::fs::remove_file(&dst);
        let _ = FileUtils::delete_path(&dir, true);
    }

    #[tokio::test]
    async fn protocol_errors_reject_out_of_order_duplicate_and_stale_requests() {
        let (dir, file) = temp_snapshot("order", "000001.sst", b"payload");
        let mut handler = new_handler(4, &dir);
        assert!(handler
            .handle(&open_request(&dir, &file, 0))
            .unwrap()
            .is_success());

        let out_of_order = handler.handle(&chunk_request(2)).unwrap();
        assert!(!out_of_order.is_success());
        let err = out_of_order
            .check_error_ext::<LabError>()
            .expect_err("out-of-order chunk must fail");
        assert!(
            err.to_string().contains("out-of-order"),
            "unexpected error: {}",
            err
        );
        let _ = FileUtils::delete_path(&dir, true);

        let (dir, file) = temp_snapshot("duplicate", "000001.sst", b"payload");
        let mut handler = new_handler(4, &dir);
        assert!(handler
            .handle(&open_request(&dir, &file, 0))
            .unwrap()
            .is_success());
        let duplicate = handler.handle(&open_request(&dir, &file, 0)).unwrap();
        assert!(!duplicate.is_success());
        let err = duplicate
            .check_error_ext::<LabError>()
            .expect_err("a second open must fail");
        assert!(
            err.to_string()
                .to_lowercase()
                .contains("reader has been initialized"),
            "unexpected error: {}",
            err
        );
        let _ = FileUtils::delete_path(&dir, true);

        let (dir, file) = temp_snapshot("stale", "000001.sst", b"payload");
        {
            let mut file_handle = std::fs::OpenOptions::new()
                .append(true)
                .open(Path::new(&dir).join(&file.path))
                .unwrap();
            use std::io::Write;
            file_handle.write_all(b"!").unwrap();
        }
        let mut handler = new_handler(4, &dir);
        let stale = handler.handle(&open_request(&dir, &file, 0)).unwrap();
        assert!(!stale.is_success());
        let err = stale
            .check_error_ext::<LabError>()
            .expect_err("a modified file must fail the manifest check");
        assert!(
            err.to_string().contains("length changed"),
            "unexpected error: {}",
            err
        );
        let _ = FileUtils::delete_path(&dir, true);
    }

    #[tokio::test]
    async fn a_missing_snapshot_directory_is_refused() {
        let (dir, file) = temp_snapshot("missing", "000001.sst", b"payload");
        let missing = format!("{dir}-missing");

        let mut handler = new_handler(4, &dir);
        let failed = handler.handle(&open_request(&missing, &file, 0)).unwrap();
        assert!(!failed.is_success());
        let err = failed
            .check_error_ext::<LabError>()
            .expect_err("a missing snapshot directory must be refused");
        assert!(
            err.to_string().contains("invalid snapshot directory"),
            "unexpected error: {}",
            err
        );

        let _ = FileUtils::delete_path(&dir, true);
    }

    #[tokio::test]
    async fn a_directory_outside_the_checkpoint_root_is_refused() {
        let (dir, file) = temp_snapshot("escape", "000001.sst", b"payload");
        // Root is a sibling of the served directory, so it cannot contain it.
        let root = Utils::test_sub_dir(format!("openraft-dl-root-{}", Utils::rand_id()));

        let mut handler = SnapshotDownloadHandler::new(4, &root);
        let escaped = handler.handle(&open_request(&dir, &file, 0)).unwrap();
        assert!(!escaped.is_success());
        let err = escaped
            .check_error_ext::<LabError>()
            .expect_err("a directory outside the root must be refused");
        assert!(
            err.to_string().contains("escapes the checkpoint root"),
            "unexpected error: {}",
            err
        );

        let _ = FileUtils::delete_path(&dir, true);
        let _ = FileUtils::delete_path(&root, true);
    }

    #[tokio::test]
    async fn an_advertised_chunk_limit_caps_the_source_read() {
        let data: Vec<u8> = (0..5000).map(|i| (i % 251) as u8).collect();
        let (dir, file) = temp_snapshot("cap", "000005.sst", &data);

        let mut handler = new_handler(1024, &dir);
        // The receiver advertises a smaller limit than the sender's own chunk size.
        let open = Builder::new()
            .request(RequestStatus::Open)
            .seq_id(0)
            .proto_header(SnapshotDownloadRequestProto {
                dir: dir.clone(),
                snapshot_file: Some(ProtoUtils::snapshot_file_info_to_proto(&file)),
                offset: 0,
                chunk_size: 512,
            })
            .build();
        assert!(handler.handle(&open).unwrap().is_success());

        let dst = Utils::test_file();
        let mut writer = FileWriter::from_file(&dst, 512).unwrap();
        let mut seq = 1;
        let mut chunks = 0;
        loop {
            let rep = handler.handle(&chunk_request(seq)).unwrap();
            assert!(
                rep.is_success(),
                "chunk {seq} failed: {}",
                rep.data_string()
            );
            if rep.header_len() > 0 {
                writer.complete(file.mtime).unwrap();
                break;
            }
            writer.write_chunk(rep.data_bytes().expect("data")).unwrap();
            chunks += 1;
            seq += 1;
            assert!(seq < 64, "download did not terminate");
        }

        // 5000 bytes at the advertised 512 needs 10 chunks, not the 5 a 1024 read gives.
        assert_eq!(
            chunks, 10,
            "the source read must follow the advertised limit"
        );
        assert_eq!(std::fs::read(&dst).unwrap(), data);

        let _ = std::fs::remove_file(&dst);
        let _ = FileUtils::delete_path(&dir, true);
    }

    #[test]
    fn download_protos_tolerate_a_missing_advertised_size() {
        use prost::Message as _;

        assert!(SnapshotDownloadRequestProto::default()
            .encode_to_vec()
            .is_empty());
        let decoded = SnapshotDownloadRequestProto::decode(&[][..]).unwrap();
        assert_eq!(
            decoded.chunk_size, 0,
            "an omitted chunk size must decode as unadvertised"
        );
        // A response without `is_last` decodes the same in an old reader.
        assert!(!SnapshotDownloadResponseProto::default().is_last);
    }
}
