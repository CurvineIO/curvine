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
}
