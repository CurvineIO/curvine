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

use std::fmt;
use std::path::Path;

use crate::{LabError, LabResult, LogId, RaftUtils};
use curvine_core_error::err_ext;
use curvine_runtime::common::{ByteUnit, FileUtils};
use openraft_core::type_config::alias::SnapshotMetaOf;
use openraft_core::type_config::alias::SnapshotOf;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabNode {
    pub hostname: String,
    pub port: u32,
}

impl LabNode {
    pub fn new(hostname: impl Into<String>, port: u32) -> Self {
        Self {
            hostname: hostname.into(),
            port,
        }
    }
}

impl fmt::Display for LabNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.hostname, self.port)
    }
}

/// Opaque replicated payload.
///
/// The journal envelope does not interpret the bytes: the state machine
/// decodes them, the same way `curvine-raft` only sees a `data` byte slice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabCommand(Vec<u8>);

impl LabCommand {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for LabCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

/// Outcome of applying one replicated payload.
///
/// Mirrors the only thing the journal path reports back: success, or an error
/// the business layer wants the client to see.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum LabResponse {
    #[default]
    Applied,
    Rejected(String),
}

/// One linearizable read authorized by a leader, shaped to travel to a
/// follower through an application RPC.
///
/// A follower rebuilds an openraft `Linearizer` from these fields and waits
/// until its own state machine applies `max(noop_log_id, committed)`.
/// `applied` belongs to `node_id`; a follower does not reuse it as its own
/// progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAuthorization {
    pub node_id: u64,
    pub noop_log_id: LogId,
    pub committed: Option<LogId>,
    pub applied: Option<LogId>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotFileInfo {
    pub path: String,
    pub mtime: u64,
    pub len: u64,
}

impl SnapshotFileInfo {
    /// Verifies `dir/path` still has the recorded length and mtime; the error
    /// names the file and the attribute that changed.
    pub fn check_file(&self, dir: &str) -> LabResult<()> {
        if self.path.is_empty() {
            return err_ext!(LabError::invalid(
                "snapshot manifest contains an empty file path"
            ));
        }
        let path = RaftUtils::snapshot_file_path(dir, &self.path)?;
        let meta = FileUtils::metadata(&path).map_err(|e| {
            LabError::other(format!("snapshot file {} is not readable: {}", path, e))
        })?;
        if meta.len() != self.len {
            return err_ext!(LabError::invalid(format!(
                "snapshot file {} length changed: recorded {}, actual {}",
                path,
                self.len,
                meta.len()
            )));
        }
        let mtime = FileUtils::mtime(&meta).map_err(|e| {
            LabError::other(format!(
                "snapshot file {} mtime is not readable: {}",
                path, e
            ))
        })?;
        if mtime != self.mtime {
            return err_ext!(LabError::invalid(format!(
                "snapshot file {} mtime changed: recorded {}, actual {}",
                path, self.mtime, mtime
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotFileList {
    pub dir: String,
    pub files: Vec<SnapshotFileInfo>,
}

impl SnapshotFileList {
    /// Enumerates a checkpoint directory.
    ///
    /// The recorded length and mtime are what `check_ready` verifies: a file
    /// whose mtime no longer matches was rewritten after the manifest was taken
    /// and does not belong to this generation.
    pub fn scan(dir: impl AsRef<str>) -> LabResult<Self> {
        let dir = dir.as_ref();
        let mut files = Vec::new();
        for path in FileUtils::list_files(dir, false)? {
            let meta = FileUtils::metadata(Path::new(dir).join(&path))?;
            files.push(SnapshotFileInfo {
                path,
                mtime: FileUtils::mtime(&meta)?,
                len: meta.len(),
            });
        }

        Ok(Self {
            dir: dir.to_string(),
            files,
        })
    }

    /// Verifies the checkpoint root is a directory and every recorded file
    /// still matches its length and mtime.
    pub fn check_ready(&self) -> LabResult<()> {
        if self.dir.is_empty() {
            return err_ext!(LabError::invalid(
                "snapshot checkpoint directory is not recorded"
            ));
        }
        let meta = FileUtils::metadata(&self.dir).map_err(|e| {
            LabError::other(format!("snapshot checkpoint directory {}: {e}", self.dir))
        })?;
        if !meta.is_dir() {
            return err_ext!(LabError::invalid(format!(
                "snapshot checkpoint directory {} is not a directory",
                self.dir
            )));
        }

        for file in &self.files {
            file.check_file(&self.dir)?;
        }
        Ok(())
    }

    pub fn file_count(&self) -> u64 {
        self.files.len() as u64
    }

    pub fn file_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.len).sum()
    }

    pub fn file_bytes_str(&self) -> String {
        ByteUnit::byte_to_string(self.file_bytes())
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SnapshotData {
    pub node_id: u64,
    pub files_data: SnapshotFileList,
    pub ufs_applied: Option<LogId>,
    pub op_id: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StoredSnapshot {
    pub meta: SnapshotMetaOf<LabTypeConfig>,
    pub data: SnapshotData,
}

impl StoredSnapshot {
    pub fn index(&self) -> u64 {
        self.meta.last_log_id.map(|x| x.index).unwrap_or(0)
    }

    pub fn data_dir(&self) -> &str {
        &self.data.files_data.dir
    }
}

impl From<StoredSnapshot> for SnapshotOf<LabTypeConfig, SnapshotData> {
    fn from(stored: StoredSnapshot) -> Self {
        Self {
            meta: stored.meta,
            snapshot: stored.data,
        }
    }
}

openraft_core::declare_raft_types!(
    pub LabTypeConfig:
        D = LabCommand,
        R = LabResponse,
        Node = LabNode,
);

#[cfg(test)]
mod tests {
    use super::*;
    use openraft_core::RaftTypeConfig;

    fn assert_lab_config<C>()
    where
        C: RaftTypeConfig<D = LabCommand, R = LabResponse, Node = LabNode>,
    {
    }

    #[test]
    fn type_config_uses_lab_types() {
        assert_lab_config::<LabTypeConfig>();
    }

    #[test]
    fn command_round_trip_preserves_bytes() {
        let command = LabCommand::new(vec![1, 2, 3]);

        let encoded = bincode::serialize(&command).unwrap();
        let decoded: LabCommand = bincode::deserialize(&encoded).unwrap();

        assert_eq!(decoded, command);
        assert_eq!(decoded.as_bytes(), &[1, 2, 3]);
    }

    #[test]
    fn response_round_trip() {
        let responses = [
            LabResponse::Applied,
            LabResponse::Rejected("bad payload".to_string()),
        ];

        for response in responses {
            let encoded = bincode::serialize(&response).unwrap();
            let decoded: LabResponse = bincode::deserialize(&encoded).unwrap();

            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn node_display_is_address() {
        let node = LabNode::new("127.0.0.1", 9000);

        assert_eq!(node.to_string(), "127.0.0.1:9000");
    }

    #[test]
    fn scan_records_every_checkpoint_file() {
        let dir = curvine_runtime::common::Utils::test_sub_dir(format!(
            "openraft-scan-{}",
            curvine_runtime::common::Utils::rand_id()
        ));
        std::fs::write(Path::new(&dir).join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        std::fs::write(Path::new(&dir).join("000005.sst"), b"sst").unwrap();

        let list = SnapshotFileList::scan(&dir).unwrap();

        assert_eq!(list.dir, dir);
        let mut files = list.files;
        files.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].path, "000005.sst");
        assert_eq!(files[0].len, 3);
        assert_eq!(files[1].path, "CURRENT");
        assert_eq!(files[1].len, 16);

        let meta = FileUtils::metadata(Path::new(&dir).join("000005.sst")).unwrap();
        assert_eq!(files[0].mtime, FileUtils::mtime(&meta).unwrap());
    }

    #[test]
    fn check_ready_verifies_the_directory_and_every_file() {
        let dir = curvine_runtime::common::Utils::test_sub_dir(format!(
            "openraft-ready-{}",
            curvine_runtime::common::Utils::rand_id()
        ));
        std::fs::write(Path::new(&dir).join("CURRENT"), b"MANIFEST-000001\n").unwrap();

        let list = SnapshotFileList::scan(&dir).unwrap();
        list.check_ready().unwrap();

        let mut rewritten = list.clone();
        rewritten.files[0].mtime += 1;
        let err = rewritten.check_ready().unwrap_err().to_string();
        assert!(
            err.contains("CURRENT"),
            "the error must name the file: {err}"
        );
        assert!(
            err.contains("mtime"),
            "the error must name the attribute: {err}"
        );

        let mut truncated = list.clone();
        truncated.files[0].len += 1;
        let err = truncated.check_ready().unwrap_err().to_string();
        assert!(
            err.contains("length"),
            "the error must name the attribute: {err}"
        );

        std::fs::remove_file(Path::new(&dir).join("CURRENT")).unwrap();
        let err = list.check_ready().unwrap_err().to_string();
        assert!(
            err.contains("not readable"),
            "the error must name the file: {err}"
        );

        let missing_dir = format!("{dir}-missing");
        let missing = SnapshotFileList {
            dir: missing_dir.clone(),
            files: vec![],
        };
        let err = missing.check_ready().unwrap_err().to_string();
        assert!(
            err.contains(&missing_dir),
            "the error must name the path: {err}"
        );
    }

    #[test]
    fn check_ready_rejects_a_file_in_place_of_the_directory() {
        let dir = curvine_runtime::common::Utils::test_sub_dir(format!(
            "openraft-ready-file-{}",
            curvine_runtime::common::Utils::rand_id()
        ));
        let list = SnapshotFileList::scan(&dir).unwrap();

        std::fs::remove_dir(&dir).unwrap();
        std::fs::write(&dir, b"not a directory").unwrap();

        let err = list.check_ready().unwrap_err().to_string();
        assert!(
            err.contains("not a directory"),
            "the error must name the cause: {err}"
        );
    }

    #[test]
    fn check_ready_rejects_snapshot_paths_outside_the_checkpoint_directory() {
        let dir = curvine_runtime::common::Utils::test_sub_dir(format!(
            "openraft-ready-path-{}",
            curvine_runtime::common::Utils::rand_id()
        ));
        let outside_name = format!(
            "openraft-outside-{}.bin",
            curvine_runtime::common::Utils::rand_id()
        );
        let outside = Path::new(&dir).join("..").join(&outside_name);
        std::fs::write(&outside, b"outside").unwrap();
        let meta = FileUtils::metadata(&outside).unwrap();
        let mtime = FileUtils::mtime(&meta).unwrap();
        let len = meta.len();

        let relative = format!("../{outside_name}");
        let absolute = std::fs::canonicalize(&outside)
            .unwrap()
            .display()
            .to_string();
        for path in [relative, absolute] {
            let list = SnapshotFileList {
                dir: dir.clone(),
                files: vec![SnapshotFileInfo {
                    path: path.clone(),
                    mtime,
                    len,
                }],
            };
            let err = list
                .check_ready()
                .expect_err("manifest paths must stay under the checkpoint directory");
            assert_eq!(
                err.io_kind(),
                std::io::ErrorKind::InvalidData,
                "invalid manifest paths must be rejected as InvalidData: {err}"
            );
            let msg = err.to_string();
            assert!(msg.contains("must be relative"), "{msg}");
            assert!(
                msg.contains(&path),
                "the error must name the rejected path: {msg}"
            );
        }
    }
}
