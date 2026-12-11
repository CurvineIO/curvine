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

//! Durable publish marker of a checksum sidecar.
//!
//! `publish_finalize` renames the block first and the sidecar second, each
//! with a directory sync. A reboot between those syncs used to leave the
//! block published without its sidecar: recovery deleted the staging sidecar
//! and the block passed as a legacy block whose data is never verified
//! (#1813, #1958).
//!
//! `prepare_finalize` writes this marker next to the staging sidecar, before
//! the block rename. It records the staging file's identity, and the
//! directory sync that publishes the marker also makes the sidecar's own
//! directory entry durable, so after the block rename is durable the staging
//! sidecar is always still there for recovery. Recovery promotes the staging
//! sidecar only when the active block file still is the file the marker
//! describes: rename preserves the inode, so a marker that names a different
//! generation of the block id never pairs its sidecar with the published
//! block.
//!
//! A torn or unreadable marker decodes as absent, and recovery then keeps the
//! pre-marker behavior: the staging sidecar is removed and the block reads
//! unverified. The marker is written directly, without a temporary file,
//! because there is no previous record to protect.
//!
//! Encoded layout (little endian):
//!
//! | Field    | Size | Notes                        |
//! | -------- | ---- | ---------------------------- |
//! | magic    | 4    | `MARKER_MAGIC`               |
//! | version  | 2    | `MARKER_VERSION`             |
//! | reserved | 2    | must be 0                    |
//! | inode    | 8    | inode of the covered file    |
//! | len      | 8    | length of the covered file   |
//! | crc      | 4    | CRC32C of the 24 bytes above |

use curvine_io::IOResult;
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// Suffix appended to the sidecar path for its publish marker.
pub const MARKER_FILE_SUFFIX: &str = ".pub";

const MARKER_MAGIC: [u8; 4] = *b"CVPM";
const MARKER_VERSION: u16 = 1;
const MARKER_LEN: usize = 4 + 2 + 2 + 8 + 8 + 4;

/// Identity of the file a sidecar covers, as recorded by [`write`].
///
/// The inode is the generation: a rewrite publishes a different file, and
/// `rename` carries the inode from staging to active, so a match proves the
/// sidecar and the active block are the same generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishMarker {
    pub inode: u64,
    pub len: u64,
}

/// Whether `path` is a publish marker rather than a block or sidecar file.
pub fn is_marker(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(MARKER_FILE_SUFFIX))
}

/// Marker path of `sidecar_path`.
pub fn path_of(sidecar_path: &Path) -> PathBuf {
    let mut name = sidecar_path.as_os_str().to_os_string();
    name.push(MARKER_FILE_SUFFIX);
    PathBuf::from(name)
}

pub fn encode(marker: PublishMarker) -> [u8; MARKER_LEN] {
    let mut buf = [0u8; MARKER_LEN];
    buf[0..4].copy_from_slice(&MARKER_MAGIC);
    buf[4..6].copy_from_slice(&MARKER_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&marker.inode.to_le_bytes());
    buf[16..24].copy_from_slice(&marker.len.to_le_bytes());
    let crc = crc32c::crc32c(&buf[..24]);
    buf[24..28].copy_from_slice(&crc.to_le_bytes());
    buf
}

/// Marker stored in `buf`, `None` when it is truncated, corrupted or from
/// another format version.
pub fn decode(buf: &[u8]) -> Option<PublishMarker> {
    if buf.len() != MARKER_LEN || buf[0..4] != MARKER_MAGIC {
        return None;
    }
    if u16::from_le_bytes(buf[4..6].try_into().ok()?) != MARKER_VERSION {
        return None;
    }
    if buf[6..8] != [0, 0] {
        return None;
    }
    let crc = u32::from_le_bytes(buf[24..28].try_into().ok()?);
    if crc32c::crc32c(&buf[..24]) != crc {
        return None;
    }
    Some(PublishMarker {
        inode: u64::from_le_bytes(buf[8..16].try_into().ok()?),
        len: u64::from_le_bytes(buf[16..24].try_into().ok()?),
    })
}

/// Marker recorded for `sidecar_path`, `None` when there is no usable marker.
pub fn read(sidecar_path: &Path) -> Option<PublishMarker> {
    decode(&fs::read(path_of(sidecar_path)).ok()?)
}

/// Record the identity of `block_path` as the publish marker of its sidecar.
///
/// The marker content and the parent directory are synced, so both the marker
/// and the sidecar's directory entry are durable once this returns; callers
/// must run it before the block rename. On failure the marker file is removed
/// and the error is returned.
pub fn write(sidecar_path: &Path, block_path: &Path) -> IOResult<()> {
    let path = path_of(sidecar_path);
    let metadata = fs::metadata(block_path)?;
    let marker = PublishMarker {
        inode: metadata.ino(),
        len: metadata.len(),
    };
    let written = (|| -> IOResult<()> {
        let mut file = File::create(&path)?;
        file.write_all(&encode(marker))?;
        file.sync_all()?;
        drop(file);
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    })();
    if written.is_err() {
        let _ = fs::remove_file(&path);
    }
    written
}

/// Remove the marker of `sidecar_path`, ignoring a missing file.
pub fn remove(sidecar_path: &Path) -> IOResult<()> {
    match fs::remove_file(path_of(sidecar_path)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    fn temp_paths(name: &str) -> (PathBuf, PathBuf) {
        let dir = env::temp_dir().join("curvine-publish-marker-tests");
        fs::create_dir_all(&dir).unwrap();
        let block = dir.join(name);
        let sidecar = {
            let mut s = block.as_os_str().to_os_string();
            s.push(".crc");
            PathBuf::from(s)
        };
        let _ = fs::remove_file(&block);
        let _ = fs::remove_file(&sidecar);
        // Self-heal against a killed earlier run: the create-failure test can
        // leave either a marker file or a directory at the marker path.
        let _ = fs::remove_file(path_of(&sidecar));
        let _ = fs::remove_dir_all(path_of(&sidecar));
        (block, sidecar)
    }

    #[test]
    fn encode_decode_round_trip() {
        for (inode, len) in [(0, 0), (1, 4096), (u64::MAX, u64::MAX)] {
            let marker = PublishMarker { inode, len };
            assert_eq!(decode(&encode(marker)), Some(marker));
        }
    }

    #[test]
    fn decode_rejects_torn_and_foreign_data() {
        let good = encode(PublishMarker {
            inode: 7,
            len: 1024,
        });
        for i in 0..good.len() {
            let mut bad = good;
            bad[i] ^= 0x01;
            assert_eq!(decode(&bad), None, "flip at {}", i);
        }
        assert_eq!(decode(&[]), None);
        assert_eq!(decode(&good[..good.len() - 1]), None);
        assert_eq!(decode(&[0u8; MARKER_LEN]), None);
    }

    #[test]
    fn marker_naming_round_trips() {
        let block = Path::new("/data/staging/blk_42");
        let sidecar = {
            let mut name = block.as_os_str().to_os_string();
            name.push(crate::CHECKSUM_FILE_SUFFIX);
            PathBuf::from(name)
        };
        let marker = path_of(&sidecar);
        assert_eq!(sidecar, PathBuf::from("/data/staging/blk_42.crc"));
        assert_eq!(marker, PathBuf::from("/data/staging/blk_42.crc.pub"));
        assert!(is_marker(&marker));
        assert!(!is_marker(&sidecar));
        assert!(!is_marker(block));
        // The marker name must not read as a checksum file, or recovery would
        // route it to the sidecar branch instead of the marker branch.
        assert!(!marker
            .to_string_lossy()
            .ends_with(crate::CHECKSUM_FILE_SUFFIX));
    }

    #[test]
    fn write_read_and_remove() -> IOResult<()> {
        let (block, sidecar) = temp_paths("blk_1");
        fs::write(&block, [7u8; 128])?;
        assert_eq!(read(&sidecar), None);

        write(&sidecar, &block)?;
        let metadata = fs::metadata(&block)?;
        assert_eq!(
            read(&sidecar),
            Some(PublishMarker {
                inode: metadata.ino(),
                len: 128,
            })
        );

        remove(&sidecar)?;
        assert_eq!(read(&sidecar), None);
        // Removing twice is not an error.
        remove(&sidecar)?;

        let _ = fs::remove_file(&block);
        Ok(())
    }

    #[test]
    fn write_fails_and_cleans_up_without_the_block() {
        let (block, sidecar) = temp_paths("blk_2");
        assert!(write(&sidecar, &block).is_err());
        assert!(!path_of(&sidecar).exists());
    }

    #[test]
    fn write_failure_after_the_create_cleans_up() -> IOResult<()> {
        let (block, sidecar) = temp_paths("blk_3");
        fs::write(&block, [1u8; 8])?;
        // A directory at the marker path fails the create, so the cleanup
        // branch runs; it must not delete the obstacle itself.
        let marker = path_of(&sidecar);
        fs::create_dir(&marker)?;
        assert!(write(&sidecar, &block).is_err());
        assert!(marker.is_dir());

        // With the obstacle gone a retry succeeds and leaves a marker that
        // decodes, so the failed attempt cannot have left a torn record.
        fs::remove_dir(&marker)?;
        write(&sidecar, &block)?;
        let metadata = fs::metadata(&block)?;
        assert_eq!(
            read(&sidecar),
            Some(PublishMarker {
                inode: metadata.ino(),
                len: 8,
            })
        );

        remove(&sidecar)?;
        let _ = fs::remove_file(&block);
        Ok(())
    }
}
