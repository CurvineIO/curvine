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

use crate::proto::raft::{
    FsmState, SnapshotData, SnapshotDownloadRequest, SnapshotFileInfo, SnapshotFileList,
};
use crate::raft::RaftResult;
use crate::rocksdb::DBEngine;
use bytes::BytesMut;
use curvine_core_error::err_box;
use curvine_runtime::common::{FileUtils, LocalTime};
use prost::Message;
use raft::eraftpb::Entry;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

/// Snapshot payload file carrying the journal entries a snapshot covers but the
/// UFS replayer still owes (`(ufs_applied, applied]`).
///
/// A snapshot that only references its checkpoint would leave a member that
/// receives it over the wire without that range: `apply_snapshot` keeps local
/// entries, but a remote receiver never had them. UFS replay then cannot
/// advance and compaction stays pinned at `ufs_applied` forever.
pub const OWED_ENTRIES_FILE: &str = "journal-owed-entries";

/// Entries buffered in memory per write/read page of [`OWED_ENTRIES_FILE`].
pub const OWED_ENTRIES_PAGE: usize = 2048;

/// Upper bound for one encoded entry in [`OWED_ENTRIES_FILE`]. Entries are
/// appended in journal batches and stay well below the raft message size; the
/// bound keeps a corrupted length prefix from allocating gigabytes.
pub const OWED_ENTRY_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Streams journal entries into [`OWED_ENTRIES_FILE`].
///
/// Format: repeated `[u32 little-endian length][prost-encoded Entry]` frames.
/// It is written page by page so a large UFS backlog never has to be held in
/// memory, and the receiver restores it through the same paging.
pub struct OwedEntriesWriter {
    path: PathBuf,
    file: BufWriter<std::fs::File>,
    bytes: u64,
}

impl OwedEntriesWriter {
    pub fn create(dir: impl AsRef<Path>) -> RaftResult<Self> {
        let dir = dir.as_ref();
        let path = dir.join(OWED_ENTRIES_FILE);
        let file = std::fs::File::create(&path)?;
        Ok(Self {
            path,
            file: BufWriter::new(file),
            bytes: 0,
        })
    }

    pub fn append(&mut self, entries: &[Entry]) -> RaftResult<()> {
        for entry in entries {
            let buf = entry.encode_to_vec();
            if buf.len() > OWED_ENTRY_MAX_BYTES {
                return Err(format!(
                    "journal entry is too large for the snapshot payload: {} bytes (limit {})",
                    buf.len(),
                    OWED_ENTRY_MAX_BYTES
                )
                .into());
            }
            let len = u32::try_from(buf.len())
                .map_err(|_| format!("journal entry is too large: {} bytes", buf.len()))?;
            self.file.write_all(&len.to_le_bytes())?;
            self.file.write_all(&buf)?;
            self.bytes += 4 + buf.len() as u64;
        }
        Ok(())
    }

    /// Flushes and syncs the file, returning its length.
    pub fn finish(mut self) -> RaftResult<u64> {
        self.file.flush()?;
        let file = self
            .file
            .into_inner()
            .map_err(|e| format!("flush {}: {}", self.path.display(), e))?;
        file.sync_all()?;
        if let Some(parent) = self.path.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(self.bytes)
    }
}

// Some tools and methods of raft.
pub struct RaftUtils;

impl RaftUtils {
    pub fn owed_entries_path(dir: impl AsRef<Path>) -> PathBuf {
        dir.as_ref().join(OWED_ENTRIES_FILE)
    }

    /// Whether the payload file exists, propagating any lookup failure other
    /// than `NotFound`. `Path::is_file()` folds errors like EACCES or EIO
    /// into "absent", which would let an adoption register a still-present
    /// payload without validation and an install drop the evidence that
    /// rejects it.
    pub fn owed_entries_file_exists(dir: impl AsRef<Path>) -> RaftResult<bool> {
        let path = Self::owed_entries_path(dir);
        match std::fs::metadata(&path) {
            Ok(meta) => Ok(meta.is_file()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(format!("inspect {}: {}", path.display(), e).into()),
        }
    }

    /// Replays [`OWED_ENTRIES_FILE`] in pages, returning the number of entries.
    pub fn read_owed_entries<F>(dir: impl AsRef<Path>, mut apply: F) -> RaftResult<u64>
    where
        F: FnMut(&[Entry]) -> RaftResult<()>,
    {
        let path = Self::owed_entries_path(dir);
        let mut reader = BufReader::new(std::fs::File::open(&path)?);
        let mut page: Vec<Entry> = Vec::with_capacity(OWED_ENTRIES_PAGE);
        let mut frame = Vec::new();
        let mut total = 0u64;

        loop {
            let mut len = [0u8; 4];
            match reader.read_exact(&mut len) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
                Err(e) => {
                    return Err(format!("read {}: {}", path.display(), e).into());
                }
            }

            let len = u32::from_le_bytes(len) as usize;
            if len == 0 || len > OWED_ENTRY_MAX_BYTES {
                return Err(format!(
                    "invalid owed entry length {} in {} (limit {})",
                    len,
                    path.display(),
                    OWED_ENTRY_MAX_BYTES
                )
                .into());
            }

            // Reuse the frame buffer across entries: a multi-million entry
            // payload must not allocate once per entry.
            frame.resize(len, 0);
            reader
                .read_exact(&mut frame)
                .map_err(|e| format!("read {}: {}", path.display(), e))?;
            page.push(Entry::decode(&frame[..])?);
            total += 1;

            if page.len() >= OWED_ENTRIES_PAGE {
                apply(&page)?;
                page.clear();
            }
        }

        if !page.is_empty() {
            apply(&page)?;
        }
        Ok(total)
    }

    // Create a snapshot based on the file directory.
    pub fn create_file_snapshot(
        dir: impl AsRef<str>,
        node_id: u64,
        fsm_state: FsmState,
    ) -> RaftResult<SnapshotData> {
        let dir = dir.as_ref();
        let files = FileUtils::list_files(dir, false)?;
        let mut list = SnapshotFileList {
            dir: dir.to_string(),
            files: vec![],
        };

        for path in files {
            let join_path = PathBuf::from(dir).join(&path);
            let meta = FileUtils::metadata(&join_path)?;
            list.files.push(SnapshotFileInfo {
                path,
                mtime: FileUtils::mtime(&meta).unwrap_or(0),
                ctime: FileUtils::ctime(&meta).unwrap_or(0),
                len: meta.len(),
            })
        }

        let data = SnapshotData {
            snapshot_id: fsm_state.applied.index,
            node_id,
            create_time: LocalTime::mills(),
            bytes_data: None,
            files_data: Some(list),
            fsm_state,
        };

        Ok(data)
    }

    pub fn apply_rocks_snapshot(db: &mut DBEngine, files: &SnapshotFileList) -> RaftResult<()> {
        // The owed journal entries are part of the snapshot envelope, not of
        // the RocksDB checkpoint, and must not be copied into the database
        // directory that `restore` rebuilds.
        db.restore_skipping(&files.dir, &[OWED_ENTRIES_FILE])?;
        Ok(())
    }

    pub fn snapshot_file_path(req: &SnapshotDownloadRequest) -> String {
        let mut path = PathBuf::from(&req.dir);
        path.push(&req.snapshot_file.path);
        format!("{}", path.display())
    }

    /// Upper bound on zlib output for `len` bytes of input (`compressBound`).
    pub(crate) fn zlib_compress_bound(len: usize) -> usize {
        len.saturating_add(len >> 12)
            .saturating_add(len >> 14)
            .saturating_add(len >> 25)
            .saturating_add(13)
    }

    /// Read a zlib stream until EOF, rejecting output longer than `max_len`.
    ///
    /// A fixed buffer that is merely "usually big enough" cannot be used.
    /// `Read::read` on a full slice returns `Ok(0)`, which is indistinguishable
    /// from EOF, so the rest of the stream is dropped. The reader stops after
    /// `max_len` bytes and checks one more byte so a hostile or oversized
    /// stream fails before it is buffered.
    pub(crate) fn zlib_read_limited<R: std::io::Read>(
        reader: &mut R,
        max_len: usize,
    ) -> RaftResult<BytesMut> {
        let mut out = BytesMut::with_capacity(max_len.min(64 * 1024));
        let mut tmp = [0u8; 64 * 1024];
        loop {
            if out.len() >= max_len {
                let extra = reader.read(&mut tmp[..1])?;
                if extra == 0 {
                    break;
                }
                return err_box!("zlib output exceeds limit {}", max_len);
            }
            let room = max_len - out.len();
            let take = room.min(tmp.len());
            let n = reader.read(&mut tmp[..take])?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&tmp[..n]);
        }
        Ok(out)
    }
}
