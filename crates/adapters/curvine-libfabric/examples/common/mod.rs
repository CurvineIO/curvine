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

//! Shared helpers for the file server examples.

#![allow(dead_code)]

use std::ffi::{CString, OsStr};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt};

pub const CHUNK_SIZE: usize = 4 * 1024 * 1024;
pub const RDMA_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub const RDMA_RING_SLOTS: usize = 16;
const BLOCK_SIZE: usize = 1024 * 1024;
const HEADER_SIZE: usize = 16;
const MAX_CONTROL_LINE: usize = 64 * 1024;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Deterministic byte pattern that embeds the 1 MiB block index in each block.
///
/// The block index header detects misordered or misplaced chunks, while the
/// pseudo-random payload detects truncation and corruption across a large file.
pub struct Pattern {
    base: Vec<u8>,
}

impl Pattern {
    pub fn new() -> Self {
        let mut base = vec![0u8; BLOCK_SIZE];
        let mut state = 0x1234_5678_9ABC_DEF0u64;
        for (i, chunk) in base.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            state = splitmix64(state ^ i as u64);
            chunk.copy_from_slice(&state.to_le_bytes());
        }
        Self { base }
    }

    fn block_header(block: u64) -> [u8; HEADER_SIZE] {
        let mut header = [0u8; HEADER_SIZE];
        header[..8].copy_from_slice(&block.to_le_bytes());
        header[8..].copy_from_slice(&(!block).to_le_bytes());
        header
    }

    pub fn fill(&self, buf: &mut [u8], stream_offset: u64) {
        if buf.is_empty() {
            return;
        }
        let first_block = stream_offset / BLOCK_SIZE as u64;
        let last_block = (stream_offset + buf.len() as u64 - 1) / BLOCK_SIZE as u64;
        for block in first_block..=last_block {
            let block_start = block * BLOCK_SIZE as u64;
            let seg_start = block_start.max(stream_offset);
            let seg_end = (block_start + BLOCK_SIZE as u64).min(stream_offset + buf.len() as u64);
            let dst_start = (seg_start - stream_offset) as usize;
            let src_start = (seg_start - block_start) as usize;
            let len = (seg_end - seg_start) as usize;
            buf[dst_start..dst_start + len].copy_from_slice(&self.base[src_start..src_start + len]);

            let header = Self::block_header(block);
            let h_start = src_start.min(HEADER_SIZE);
            let h_end = (src_start + len).min(HEADER_SIZE);
            if h_start < h_end {
                let count = h_end - h_start;
                let dst = dst_start + (h_start - src_start);
                buf[dst..dst + count].copy_from_slice(&header[h_start..h_end]);
            }
        }
    }

    pub fn verify(&self, buf: &[u8], stream_offset: u64) -> Result<(), String> {
        if buf.is_empty() {
            return Ok(());
        }
        let first_block = stream_offset / BLOCK_SIZE as u64;
        let last_block = (stream_offset + buf.len() as u64 - 1) / BLOCK_SIZE as u64;
        for block in first_block..=last_block {
            let block_start = block * BLOCK_SIZE as u64;
            let seg_start = block_start.max(stream_offset);
            let seg_end = (block_start + BLOCK_SIZE as u64).min(stream_offset + buf.len() as u64);
            let got_start = (seg_start - stream_offset) as usize;
            let src_start = (seg_start - block_start) as usize;
            let len = (seg_end - seg_start) as usize;

            let header = Self::block_header(block);
            let h_start = src_start.min(HEADER_SIZE);
            let h_end = (src_start + len).min(HEADER_SIZE);
            if h_start < h_end {
                let count = h_end - h_start;
                let got = got_start + (h_start - src_start);
                if buf[got..got + count] != header[h_start..h_end] {
                    return Err(format!(
                        "block header mismatch at offset {}",
                        block_start + h_start as u64
                    ));
                }
            }

            let data_start = src_start.max(HEADER_SIZE);
            if data_start < src_start + len {
                let data_len = src_start + len - data_start;
                let got = got_start + (data_start - src_start);
                if buf[got..got + data_len] != self.base[data_start..data_start + data_len] {
                    return Err(format!(
                        "payload mismatch at offset {}",
                        block_start + data_start as u64
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Default for Pattern {
    fn default() -> Self {
        Self::new()
    }
}

pub fn chunk_len(file_size: u64, chunk_seq: u64, chunk_size: usize) -> usize {
    let offset = chunk_seq * chunk_size as u64;
    if offset >= file_size {
        return 0;
    }
    ((file_size - offset).min(chunk_size as u64)) as usize
}

pub fn total_chunks(file_size: u64, chunk_size: usize) -> u64 {
    file_size.div_ceil(chunk_size as u64)
}

fn path_components(rel: &str) -> Result<Vec<CString>, String> {
    if rel.is_empty() {
        return Err("empty file path".to_string());
    }
    let path = Path::new(rel);
    if path.is_absolute() {
        return Err("absolute file path is not allowed".to_string());
    }
    let mut components = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(name) => {
                let c_name = CString::new(OsStr::new(name).as_bytes())
                    .map_err(|_| "file path contains NUL".to_string())?;
                components.push(c_name);
            }
            _ => return Err("path traversal is not allowed".to_string()),
        }
    }
    if components.is_empty() {
        return Err("empty file path".to_string());
    }
    Ok(components)
}

fn open_dir_component(parent: &File, name: &CString, create: bool) -> Result<File, String> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    let mut fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) };
    if fd < 0 && create && io::Error::last_os_error().raw_os_error() == Some(libc::ENOENT) {
        let ret = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o755) };
        if ret != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EEXIST) {
                return Err(format!("create directory failed: {err}"));
            }
        }
        fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) };
    }
    if fd < 0 {
        let err = io::Error::last_os_error();
        return Err(format!(
            "open directory failed: {err} (symlinks and path escapes are rejected)"
        ));
    }
    // SAFETY: `fd` is a newly opened owned descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}

/// Trusted root directory handle; all file operations are resolved relative to
/// this descriptor without following symlinks.
pub struct RootDir {
    dir: File,
}

impl RootDir {
    pub fn open(root: &Path) -> Result<Self, String> {
        let dir = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
            .open(root)
            .map_err(|err| format!("open root {} failed: {err}", root.display()))?;
        Ok(Self { dir })
    }

    fn open_parent(&self, components: &[CString], create: bool) -> Result<File, String> {
        let mut dir = self.dir.try_clone().map_err(|err| err.to_string())?;
        for name in components {
            dir = open_dir_component(&dir, name, create)?;
        }
        Ok(dir)
    }

    pub fn open_read(&self, rel: &str) -> Result<File, String> {
        let components = path_components(rel)?;
        let (file_name, parents) = components
            .split_last()
            .ok_or_else(|| "empty file path".to_string())?;
        let parent = self.open_parent(parents, false)?;
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                file_name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(format!(
                "open file failed: {} (symlinks and path escapes are rejected)",
                io::Error::last_os_error()
            ));
        }
        // SAFETY: `fd` is a newly opened owned descriptor.
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    pub fn prepare_put(&self, rel: &str) -> Result<StagedFile, String> {
        static NEXT_TEMP: AtomicU64 = AtomicU64::new(1);

        let components = path_components(rel)?;
        let (dest_name, parents) = components
            .split_last()
            .ok_or_else(|| "empty file path".to_string())?;
        let parent = self.open_parent(parents, true)?;
        let dir_flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        loop {
            let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
            let temp_name =
                CString::new(format!(".curvine-upload-{}-{seq}.tmp", std::process::id()))
                    .expect("temp name contains no NUL");
            let fd =
                unsafe { libc::openat(parent.as_raw_fd(), temp_name.as_ptr(), dir_flags, 0o644) };
            if fd >= 0 {
                // SAFETY: `fd` is a newly opened owned descriptor.
                let file = unsafe { File::from_raw_fd(fd) };
                return Ok(StagedFile {
                    file,
                    parent,
                    temp_name,
                    dest_name: dest_name.clone(),
                    committed: false,
                });
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(format!("create staging file failed: {err}"));
        }
    }
}

/// Temporary upload file that is atomically renamed over the destination only
/// after validation; uncommitted staging files are removed on drop.
pub struct StagedFile {
    file: File,
    parent: File,
    temp_name: CString,
    dest_name: CString,
    committed: bool,
}

impl StagedFile {
    pub fn file_mut(&mut self) -> &mut File {
        &mut self.file
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn commit(&mut self) -> Result<(), String> {
        if self.committed {
            return Ok(());
        }
        self.file.flush().map_err(|err| err.to_string())?;
        let ret = unsafe {
            libc::renameat(
                self.parent.as_raw_fd(),
                self.temp_name.as_ptr(),
                self.parent.as_raw_fd(),
                self.dest_name.as_ptr(),
            )
        };
        if ret != 0 {
            return Err(format!(
                "commit staging file failed: {}",
                io::Error::last_os_error()
            ));
        }
        self.committed = true;
        Ok(())
    }
}

impl Write for StagedFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.committed {
            unsafe {
                libc::unlinkat(self.parent.as_raw_fd(), self.temp_name.as_ptr(), 0);
            }
        }
    }
}

pub fn sanitize_message(msg: &str) -> String {
    msg.replace(['\r', '\n'], " ")
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode(text: &str) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) {
        return Err("hex string has odd length".to_string());
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_digit(pair[0])?;
        let lo = hex_digit(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_digit(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("invalid hex character".to_string()),
    }
}

pub fn parse_u64(text: &str, name: &str) -> Result<u64, String> {
    text.parse::<u64>()
        .map_err(|_| format!("invalid {name}: {text}"))
}

pub struct TransferReport {
    pub bytes: u64,
    pub elapsed: std::time::Duration,
}

impl TransferReport {
    pub fn new(bytes: u64, started: Instant) -> Self {
        Self {
            bytes,
            elapsed: started.elapsed(),
        }
    }

    pub fn mib_per_sec(&self) -> f64 {
        let seconds = self.elapsed.as_secs_f64();
        if seconds <= 0.0 {
            return 0.0;
        }
        self.bytes as f64 / (1024.0 * 1024.0) / seconds
    }
}

/// Sendable raw base pointer for a registered buffer.
#[derive(Clone, Copy)]
pub struct BufferPtr(*mut u8);

// SAFETY: the pointer refers to the registered allocation, which outlives the
// handler/task using it; slot ownership is enforced by the protocol state.
unsafe impl Send for BufferPtr {}
unsafe impl Sync for BufferPtr {}

impl BufferPtr {
    pub fn new(ptr: *mut u8) -> Self {
        Self(ptr)
    }

    pub fn slot(self, offset: usize, len: usize) -> SlotPtr {
        // SAFETY: callers pass an in-bounds slot offset for the registered buffer.
        unsafe { SlotPtr::new(self.0.add(offset), len) }
    }
}

/// Raw pointer to one slot in the registered buffer.
///
/// The protocol guarantees that each slot is owned by at most one blocking task
/// at a time, and all tasks are awaited before the backing buffer is released.
#[derive(Clone, Copy)]
pub struct SlotPtr {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: SlotPtr only moves the raw address; exclusive slot ownership is
// enforced by the caller's state machine.
unsafe impl Send for SlotPtr {}

impl SlotPtr {
    /// # Safety
    /// `ptr` must point to `len` bytes that stay valid until all tasks using
    /// this handle have completed.
    pub unsafe fn new(ptr: *mut u8, len: usize) -> Self {
        Self { ptr, len }
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the constructor contract guarantees the range is valid.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: the caller owns this slot exclusively while the task runs.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }
}

/// Line reader for the TCP control plane that preserves partial reads across
/// cancellations.
pub struct ControlReader<R> {
    reader: R,
    pending: Vec<u8>,
}

impl<R: AsyncRead + Unpin> ControlReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            pending: Vec::new(),
        }
    }

    pub async fn read_line(&mut self) -> Result<String, String> {
        loop {
            if let Some(pos) = self.pending.iter().position(|&byte| byte == b'\n') {
                let raw: Vec<u8> = self.pending.drain(..=pos).collect();
                let text = String::from_utf8(raw[..pos].to_vec())
                    .map_err(|_| "invalid utf-8 in control line".to_string())?;
                return Ok(text.trim().to_string());
            }
            if self.pending.len() > MAX_CONTROL_LINE {
                return Err("control line too long".to_string());
            }
            let mut chunk = [0u8; 4096];
            let n = self
                .reader
                .read(&mut chunk)
                .await
                .map_err(|err| sanitize_message(&err.to_string()))?;
            if n == 0 {
                return Err("unexpected EOF".to_string());
            }
            self.pending.extend_from_slice(&chunk[..n]);
        }
    }
}
