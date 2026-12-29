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

use byteorder::{BigEndian, ByteOrder};
use curvine_core_error::{err_box, CommonResult};
use curvine_io::IOResult;
use prost::bytes::BufMut;
use std::fs;

// A utility class that converts some types to bytes.
pub struct RocksUtils;

impl RocksUtils {
    // Returns i64 type big-endian (network) byte order
    pub fn i64_to_bytes(val: i64) -> [u8; 8] {
        let mut key = [0; 8];
        BigEndian::write_i64(&mut key, val);
        key
    }

    // Returns the byte order of u32 type big endian (network)
    pub fn u32_to_bytes(val: u32) -> [u8; 4] {
        let mut key = [0; 4];
        BigEndian::write_u32(&mut key, val);
        key
    }

    pub fn i64_from_bytes(bytes: &[u8]) -> CommonResult<i64> {
        if bytes.len() < 8 {
            err_box!("Byte array has less than 8 bytes")
        } else {
            Ok(BigEndian::read_i64(bytes))
        }
    }

    pub fn u64_to_bytes(val: u64) -> [u8; 8] {
        let mut key = [0; 8];
        BigEndian::write_u64(&mut key, val);
        key
    }

    pub fn u64_from_bytes(bytes: &[u8]) -> CommonResult<u64> {
        if bytes.len() < 8 {
            err_box!("Byte array has less than 8 bytes")
        } else {
            Ok(BigEndian::read_u64(bytes))
        }
    }

    pub fn i32_to_bytes(val: i32) -> [u8; 4] {
        let mut key = [0; 4];
        BigEndian::write_i32(&mut key, val);
        key
    }

    pub fn i32_from_bytes(bytes: &[u8]) -> CommonResult<i32> {
        if bytes.len() < 4 {
            err_box!("Byte array has less than 4 bytes")
        } else {
            Ok(BigEndian::read_i32(bytes))
        }
    }

    pub fn prefix_to_bytes<P, K>(prefix: P, key: K) -> Vec<u8>
    where
        P: AsRef<[u8]>,
        K: AsRef<[u8]>,
    {
        let prefix = prefix.as_ref();
        let key = key.as_ref();

        let mut bytes = Vec::with_capacity(prefix.len() + key.len());
        bytes.extend_from_slice(prefix);
        bytes.extend_from_slice(key);
        bytes
    }

    pub fn i64_str_to_bytes(prefix: i64, key: &str) -> Vec<u8> {
        let key_bytes = key.as_bytes();
        let mut v = Vec::with_capacity(8 + key_bytes.len());
        v.extend_from_slice(&Self::i64_to_bytes(prefix));
        v.extend_from_slice(key_bytes);
        v
    }

    pub fn i64_str_from_bytes(bytes: &[u8]) -> CommonResult<(i64, String)> {
        if bytes.len() < 8 {
            err_box!("Byte array has less than 4 bytes")
        } else {
            let id = BigEndian::read_i64(&bytes[0..8]);
            let str = String::from_utf8_lossy(&bytes[8..]).to_string();
            Ok((id, str))
        }
    }

    pub fn u32_i64_to_bytes(prefix: u32, key: i64) -> [u8; 12] {
        let mut v = [0; 12];
        BigEndian::write_u32(&mut v[..4], prefix);
        BigEndian::write_i64(&mut v[4..12], key);
        v
    }

    pub fn i64_u32_to_bytes(prefix: i64, key: u32) -> [u8; 12] {
        let mut v = [0; 12];
        BigEndian::write_i64(&mut v[..8], prefix);
        BigEndian::write_u32(&mut v[8..12], key);
        v
    }

    pub fn i64_u32_from_bytes(bytes: &[u8]) -> CommonResult<(i64, u32)> {
        if bytes.len() < 12 {
            err_box!("Byte array has less than 4 bytes")
        } else {
            let id1 = BigEndian::read_i64(&bytes[0..8]);
            let id2 = BigEndian::read_u32(&bytes[8..12]);
            Ok((id1, id2))
        }
    }

    pub fn u64_u64_to_bytes(id1: u64, id2: u64) -> [u8; 16] {
        let mut v = [0; 16];
        BigEndian::write_u64(&mut v[..8], id1);
        BigEndian::write_u64(&mut v[8..16], id2);
        v
    }

    pub fn u8_i64_to_bytes(id1: u8, id2: i64) -> [u8; 9] {
        let mut v = [0; 9];
        v[0] = id1;
        BigEndian::write_i64(&mut v[1..9], id2);
        v
    }

    pub fn u8_u32_to_bytes(id1: u8, id2: u32) -> [u8; 5] {
        let mut v = [0; 5];
        v[0] = id1;
        BigEndian::write_u32(&mut v[1..5], id2);
        v
    }

    pub fn u64_u64_from_bytes(bytes: &[u8]) -> CommonResult<(u64, u64)> {
        if bytes.len() < 16 {
            err_box!("Byte array has less than 16 bytes")
        } else {
            let id1 = BigEndian::read_u64(&bytes[0..8]);
            let id2 = BigEndian::read_u64(&bytes[8..16]);
            Ok((id1, id2))
        }
    }

    // Calculate the key of the end position prefixed with start.
    pub fn calculate_end_bytes(start: &[u8]) -> Vec<u8> {
        let mut offset = start.len();
        while offset > 0 {
            if start[offset - 1] != 0xff {
                break;
            }
            offset -= 1;
        }

        // prefix is 0xff in every position.
        if offset == 0 {
            return vec![];
        }

        let mut end: Vec<u8> = Vec::with_capacity(offset);
        end.put_slice(&start[0..offset]);

        let last_pos = end.len() - 1;
        end[last_pos] += 1;

        end
    }

    pub fn link_dir<P: AsRef<std::path::Path>>(src: P, dst: P) -> IOResult<()> {
        Self::link_dir_skipping(src, dst, &[])
    }

    /// Same as [`link_dir`], but files whose name is listed in `skip` are left
    /// out. A snapshot directory may carry payload files next to the RocksDB
    /// checkpoint that are not part of the database and must not be restored
    /// into it.
    pub fn link_dir_skipping<P: AsRef<std::path::Path>>(
        src: P,
        dst: P,
        skip: &[&str],
    ) -> IOResult<()> {
        let src = src.as_ref();
        let dst = dst.as_ref();
        if !dst.exists() {
            fs::create_dir_all(dst)?;
        }

        for entry in fs::read_dir(src)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_str().is_some_and(|name| skip.contains(&name)) {
                continue;
            }

            let src_path = entry.path();
            let dst_path = dst.join(&name);
            if src_path.is_dir() {
                Self::link_dir_skipping(&src_path, &dst_path, skip)?;
            } else if Self::is_sst_file(&src_path) {
                fs::hard_link(&src_path, &dst_path)?;
            } else {
                fs::copy(&src_path, &dst_path)?;
            }
        }
        Ok(())
    }

    fn is_sst_file(path: &std::path::Path) -> bool {
        matches!(
            path.extension().and_then(|e: &std::ffi::OsStr| e.to_str()),
            Some("sst") | Some("ldb")
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::rocksdb::RocksUtils;

    const CHECK: [u8; 8] = [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x27, 0x12];

    #[test]
    fn test_i64() {
        let val = 10002;
        let bytes = RocksUtils::i64_to_bytes(val);
        let de_val = RocksUtils::i64_from_bytes(&bytes).unwrap();

        assert_eq!(CHECK, bytes);
        assert_eq!(val, de_val)
    }

    #[test]
    fn test_u64() {
        let val = 10002;
        let bytes = RocksUtils::u64_to_bytes(val);
        let de_val = RocksUtils::u64_from_bytes(&bytes).unwrap();

        assert_eq!(CHECK, bytes);
        assert_eq!(val, de_val)
    }

    #[test]
    fn test_i32() {
        let val = 10002;
        let bytes = RocksUtils::i32_to_bytes(val);
        let de_val = RocksUtils::i32_from_bytes(&bytes).unwrap();

        assert_eq!(CHECK[4..8], bytes);
        assert_eq!(val, de_val)
    }

    #[test]
    fn test_prefix() {
        let id1 = 1001;
        let id2 = 1002;
        let bytes = RocksUtils::i64_u32_to_bytes(id1, id2);
        let (c_id1, c_id2) = RocksUtils::i64_u32_from_bytes(&bytes).unwrap();
        assert_eq!(id1, c_id1);
        assert_eq!(id2, c_id2);

        let id = 1003;
        let name = "rust";
        let bytes = RocksUtils::i64_str_to_bytes(id, name);
        let (c_id, c_name) = RocksUtils::i64_str_from_bytes(&bytes).unwrap();
        assert_eq!(id, c_id);
        assert_eq!(name, c_name);
    }

    mod tests_link_dir {
        use super::*;
        use std::fs;
        use std::io::Write;
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        use std::path::{Path, PathBuf};
        fn unique_test_dir(name: &str) -> PathBuf {
            let mut dir = std::env::temp_dir();
            // Use high-resolution time and thread id to avoid collisions without extra deps.
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let tid = format!("{:?}", std::thread::current().id());
            dir.push(format!("rocks_utils_{}_{}_{}", name, nanos, tid));
            dir
        }
        fn write_file(path: &Path, contents: &str) {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            let mut file = fs::File::create(path).unwrap();
            file.write_all(contents.as_bytes()).unwrap();
        }
        #[test]
        fn link_dir_hardlinks_sst_and_ldb_and_copies_other_files() {
            let src_root = unique_test_dir("src");
            let dst_root = unique_test_dir("dst");
            // Build source directory structure.
            let sst_file = src_root.join("file1.sst");
            let ldb_file = src_root.join("file2.ldb");
            let txt_file = src_root.join("other.txt");
            let nested_dir = src_root.join("nested");
            let nested_sst = nested_dir.join("nested.sst");
            let nested_txt = nested_dir.join("nested.txt");
            write_file(&sst_file, "sst data");
            write_file(&ldb_file, "ldb data");
            write_file(&txt_file, "text data");
            write_file(&nested_sst, "nested sst");
            write_file(&nested_txt, "nested text");
            fs::create_dir_all(&dst_root).unwrap();
            // Exercise link_dir.
            RocksUtils::link_dir(&src_root, &dst_root).unwrap();
            // Destination paths.
            let dst_sst = dst_root.join("file1.sst");
            let dst_ldb = dst_root.join("file2.ldb");
            let dst_txt = dst_root.join("other.txt");
            let dst_nested_dir = dst_root.join("nested");
            let dst_nested_sst = dst_nested_dir.join("nested.sst");
            let dst_nested_txt = dst_nested_dir.join("nested.txt");
            // Ensure all files and dirs exist.
            assert!(dst_root.is_dir());
            assert!(dst_sst.is_file());
            assert!(dst_ldb.is_file());
            assert!(dst_txt.is_file());
            assert!(dst_nested_dir.is_dir());
            assert!(dst_nested_sst.is_file());
            assert!(dst_nested_txt.is_file());
            // Helper to read all bytes and compare contents.
            fn assert_same_contents(a: &Path, b: &Path) {
                let ca = fs::read(a).unwrap();
                let cb = fs::read(b).unwrap();
                assert_eq!(ca, cb, "file contents differ for {:?} and {:?}", a, b);
            }
            assert_same_contents(&sst_file, &dst_sst);
            assert_same_contents(&ldb_file, &dst_ldb);
            assert_same_contents(&txt_file, &dst_txt);
            assert_same_contents(&nested_sst, &dst_nested_sst);
            assert_same_contents(&nested_txt, &dst_nested_txt);
            // On Unix, verify hard links for .sst/.ldb and copies for others using inode/link count.
            #[cfg(unix)]
            {
                fn assert_hard_link(src: &Path, dst: &Path) {
                    let m_src = fs::metadata(src).unwrap();
                    let m_dst = fs::metadata(dst).unwrap();
                    assert_eq!(
                        m_src.ino(),
                        m_dst.ino(),
                        "expected hard link between {:?} and {:?}",
                        src,
                        dst
                    );
                    assert!(
                        m_src.nlink() >= 2,
                        "expected src link count >= 2 for {:?}",
                        src
                    );
                    assert!(
                        m_dst.nlink() >= 2,
                        "expected dst link count >= 2 for {:?}",
                        dst
                    );
                }
                fn assert_copied(src: &Path, dst: &Path) {
                    let m_src = fs::metadata(src).unwrap();
                    let m_dst = fs::metadata(dst).unwrap();
                    // Same size but different inode indicates copy (not hard link).
                    assert_eq!(
                        m_src.len(),
                        m_dst.len(),
                        "expected same length for copied files"
                    );
                    assert_ne!(
                        m_src.ino(),
                        m_dst.ino(),
                        "expected different inodes for copied files"
                    );
                }
                assert_hard_link(&sst_file, &dst_sst);
                assert_hard_link(&ldb_file, &dst_ldb);
                assert_hard_link(&nested_sst, &dst_nested_sst);
                assert_copied(&txt_file, &dst_txt);
                assert_copied(&nested_txt, &dst_nested_txt);
            }
            // Cleanup.
            let _ = fs::remove_dir_all(&src_root);
            let _ = fs::remove_dir_all(&dst_root);
        }

        #[test]
        fn link_dir_skipping_leaves_snapshot_payload_files_out_of_the_database() {
            let src_root = unique_test_dir("src_skip");
            let dst_root = unique_test_dir("dst_skip");
            write_file(&src_root.join("000001.sst"), "sst data");
            write_file(&src_root.join("MANIFEST-000001"), "manifest");
            // Payload file carried by a snapshot directory but not part of the
            // RocksDB checkpoint.
            write_file(&src_root.join("journal-owed-entries"), "entries");
            write_file(
                &src_root.join("nested").join("journal-owed-entries"),
                "nested entries",
            );

            RocksUtils::link_dir_skipping(&src_root, &dst_root, &["journal-owed-entries"]).unwrap();

            assert!(dst_root.join("000001.sst").is_file());
            assert!(dst_root.join("MANIFEST-000001").is_file());
            assert!(!dst_root.join("journal-owed-entries").exists());
            assert!(!dst_root
                .join("nested")
                .join("journal-owed-entries")
                .exists());

            let _ = fs::remove_dir_all(&src_root);
            let _ = fs::remove_dir_all(&dst_root);
        }
    }
}
