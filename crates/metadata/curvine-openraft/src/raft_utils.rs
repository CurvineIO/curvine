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

use std::path::{Component, Path};

use bytes::BytesMut;
use curvine_core_error::{err_box, err_ext};

use crate::{LabError, LabResult};

/// Helpers that do not belong to any single raft component.
pub struct RaftUtils;

impl RaftUtils {
    /// Resolves `dir` under the canonical `root`, rejecting escapes (including symlinks).
    pub fn confined_dir(root: &str, dir: &str) -> LabResult<String> {
        if dir.is_empty() {
            return err_box!("snapshot directory is empty");
        }
        let root = std::fs::canonicalize(root)
            .map_err(|e| LabError::other(format!("invalid checkpoint root {root}: {e}")))?;
        let dir = std::fs::canonicalize(dir)
            .map_err(|e| LabError::other(format!("invalid snapshot directory {dir}: {e}")))?;
        if !dir.starts_with(&root) {
            return err_box!(
                "snapshot directory {} escapes the checkpoint root {}",
                dir.display(),
                root.display()
            );
        }
        if dir == root {
            return err_box!(
                "snapshot directory {} is the checkpoint root",
                dir.display()
            );
        }
        Ok(dir.display().to_string())
    }

    /// Whether two paths name the same directory, resolving them when possible.
    pub fn same_directory(a: &str, b: &str) -> bool {
        let resolve = |path: &str| {
            std::fs::canonicalize(path)
                .map(|path| path.display().to_string())
                .unwrap_or_else(|_| path.to_string())
        };
        resolve(a) == resolve(b)
    }

    pub fn snapshot_file_path(dir: &str, path: &str) -> LabResult<String> {
        let relative = Path::new(path);
        if relative.as_os_str().is_empty()
            || relative.is_absolute()
            || relative
                .components()
                .any(|component| !matches!(component, Component::Normal(_)))
        {
            return err_ext!(LabError::invalid(format!(
                "snapshot file path must be relative: {path}"
            )));
        }
        Ok(Path::new(dir).join(relative).display().to_string())
    }

    /// Resolves a file under the canonical `dir`, rejecting symlinks that escape it.
    ///
    /// `snapshot_file_path` only checks the relative components; opening the
    /// joined path still follows symlinks, so a link inside the checkpoint could
    /// read a file outside it. `dir` must already be canonical (see
    /// [`RaftUtils::confined_dir`]).
    pub fn confined_file(dir: &str, path: &str) -> LabResult<String> {
        let dir = std::fs::canonicalize(dir)
            .map_err(|e| LabError::other(format!("invalid snapshot directory {dir}: {e}")))?;
        let joined = Self::snapshot_file_path(&dir.display().to_string(), path)?;
        let target = std::fs::canonicalize(&joined)
            .map_err(|e| LabError::other(format!("invalid snapshot file {joined}: {e}")))?;
        if !target.starts_with(&dir) {
            return err_box!(
                "snapshot file {} escapes the directory {}",
                target.display(),
                dir.display()
            );
        }
        Ok(target.display().to_string())
    }

    /// Upper bound on zlib output for `len` bytes of input (`compressBound`).
    pub fn compress_bound(len: usize) -> usize {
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
    pub fn read_limited<R: std::io::Read>(reader: &mut R, max_len: usize) -> LabResult<BytesMut> {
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

#[cfg(test)]
mod tests {
    use super::RaftUtils;
    use std::path::Path;

    #[test]
    fn snapshot_file_paths_stay_under_the_directory() {
        let path = RaftUtils::snapshot_file_path("/ck-1", "sub/000005.sst").unwrap();
        assert_eq!(Path::new(&path), Path::new("/ck-1").join("sub/000005.sst"));

        assert!(RaftUtils::snapshot_file_path("/ck-1", "").is_err());
        assert!(RaftUtils::snapshot_file_path("/ck-1", "/etc/passwd").is_err());
        assert!(RaftUtils::snapshot_file_path("/ck-1", "../escape").is_err());
    }

    #[test]
    fn confined_dir_keeps_the_served_directory_under_the_root() {
        use curvine_runtime::common::{FileUtils, Utils};

        let root = Utils::test_sub_dir(format!("openraft-confine-{}", Utils::rand_id()));
        let inside = format!("{root}/ck-1");
        FileUtils::create_dir(&inside, true).unwrap();

        let resolved = RaftUtils::confined_dir(&root, &inside).unwrap();
        let root_abs = std::fs::canonicalize(&root).unwrap();
        assert!(Path::new(&resolved).starts_with(&root_abs));

        assert!(RaftUtils::confined_dir(&root, "").is_err());
        assert!(
            RaftUtils::confined_dir(&root, &root).is_err(),
            "the checkpoint root itself must be rejected"
        );
        assert!(
            RaftUtils::confined_dir(&root, "/etc/passwd").is_err(),
            "a directory outside the root must be rejected"
        );

        let _ = FileUtils::delete_path(&root, true);
    }

    #[cfg(unix)]
    #[test]
    fn confined_file_rejects_a_symlink_escaping_the_directory() {
        use curvine_runtime::common::{FileUtils, Utils};
        use std::os::unix::fs::symlink;

        let root = Utils::test_sub_dir(format!("openraft-confine-file-{}", Utils::rand_id()));
        let dir = format!("{root}/ck-1");
        FileUtils::create_dir(&dir, true).unwrap();
        std::fs::write(format!("{dir}/000005.sst"), b"sst").unwrap();
        let outside = Utils::test_file();
        std::fs::write(&outside, b"secret").unwrap();
        symlink(&outside, format!("{dir}/link.sst")).unwrap();

        assert!(RaftUtils::confined_file(&dir, "000005.sst").is_ok());
        assert!(
            RaftUtils::confined_file(&dir, "link.sst").is_err(),
            "a symlink escaping the directory must be rejected"
        );
        assert!(RaftUtils::confined_file(&dir, "../escape").is_err());

        let _ = FileUtils::delete_path(&root, true);
        let _ = std::fs::remove_file(&outside);
    }
}
