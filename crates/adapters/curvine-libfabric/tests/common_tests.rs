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

#[path = "../examples/common/mod.rs"]
mod common;

use common::{hex_decode, hex_encode, ControlReader, Pattern, RootDir};
use std::ffi::CString;
use std::fs;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "curvine-libfabric-common-{}-{}",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn pattern_crosses_block_boundaries_and_detects_corruption() {
    let pattern = Pattern::new();
    let block = 1024 * 1024usize;
    let offset = (block - 7) as u64;
    let mut buf = vec![0u8; 32];
    pattern.fill(&mut buf, offset);
    pattern.verify(&buf, offset).unwrap();
    buf[7] ^= 0x5a;
    assert!(pattern.verify(&buf, offset).is_err());

    let mut tail = vec![0u8; 16];
    pattern.fill(&mut tail, 0);
    pattern.verify(&tail, 0).unwrap();
}

#[test]
fn hex_round_trip_and_validation() {
    let data = [0x00, 0x0f, 0xa5, 0xff];
    let encoded = hex_encode(&data);
    assert_eq!(encoded, "000fa5ff");
    assert_eq!(hex_decode(&encoded).unwrap(), data);
    assert_eq!(hex_decode("000FA5FF").unwrap(), data);
    assert!(hex_decode("abc").is_err());
    assert!(hex_decode("zz").is_err());
}

#[test]
fn control_reader_bounds_lines_and_preserves_binary_tail() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let first = b"HEAD\npayload".to_vec();
        let mut reader = ControlReader::new(first.as_slice());
        assert_eq!(reader.read_line().await.unwrap(), "HEAD");
        let mut tail = [0u8; 7];
        reader.read_exact(&mut tail).await.unwrap();
        assert_eq!(&tail, b"payload");

        let mut max_input = vec![b'a'; 64 * 1024];
        max_input.push(b'\n');
        let mut reader = ControlReader::new(max_input.as_slice());
        assert_eq!(reader.read_line().await.unwrap().len(), 64 * 1024);

        let mut too_long = vec![b'a'; 64 * 1024 + 1];
        too_long.push(b'\n');
        let mut reader = ControlReader::new(too_long.as_slice());
        assert!(reader.read_line().await.is_err());

        let mut empty = ControlReader::new(&b""[..]);
        assert!(empty.read_line_opt().await.unwrap().is_none());
        assert!(empty.read_line().await.is_err());
    });
}

#[test]
fn root_dir_confines_paths_and_stages_atomically() {
    let root = TempDir::new();
    let outside = TempDir::new();
    fs::write(outside.path().join("secret"), b"secret").unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("escape")).unwrap();

    let dir = RootDir::open(root.path()).unwrap();
    assert!(dir.open_read("../outside").is_err());
    assert!(dir.open_read("/etc/passwd").is_err());
    assert!(dir.open_read("escape/secret").is_err());
    assert!(dir.prepare_put(".curvine-upload-1.tmp").is_err());
    assert!(dir.prepare_put("nested/../file").is_err());

    let mut staged = dir.prepare_put("nested/file.bin").unwrap();
    staged.write_all(b"first").unwrap();
    drop(staged);
    assert!(!root.path().join("nested/file.bin").exists());
    assert_eq!(fs::read_dir(root.path().join("nested")).unwrap().count(), 0);

    let mut staged = dir.prepare_put("nested/file.bin").unwrap();
    staged.write_all(b"content").unwrap();
    staged.commit().unwrap();
    drop(staged);
    assert_eq!(
        fs::read(root.path().join("nested/file.bin")).unwrap(),
        b"content"
    );
    assert_eq!(fs::read_dir(root.path().join("nested")).unwrap().count(), 1);

    let link_root = root.path().join("root-link");
    std::os::unix::fs::symlink(root.path(), &link_root).unwrap();
    assert!(RootDir::open(&link_root).is_err());
}

#[test]
fn root_dir_rejects_fifo_and_directory_reads() {
    let root = TempDir::new();
    let dir = RootDir::open(root.path()).unwrap();
    let pipe = root.path().join("pipe");
    let c_path = CString::new(pipe.as_os_str().as_bytes()).unwrap();
    let ret = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(ret, 0, "mkfifo failed: {}", std::io::Error::last_os_error());

    let started = Instant::now();
    assert!(dir.open_read("pipe").is_err());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "open_read blocked on a fifo"
    );

    fs::create_dir(root.path().join("nested")).unwrap();
    assert!(dir.open_read("nested").is_err());
}
