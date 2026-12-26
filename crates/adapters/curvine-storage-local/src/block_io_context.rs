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

use crate::{BlockChecksum, ChecksumBuilder};
use bytes::{Bytes, BytesMut};
use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_io::DataSlice;
use curvine_io::{BlockIO, IOError, IOResult, LocalFile};
use std::ops::{Deref, DerefMut};

fn absolute_offset(device_base: i64, block_off: i64) -> IOResult<i64> {
    device_base
        .checked_add(block_off)
        .ok_or_else(|| IOError::from("absolute block offset overflow"))
}

/// Incremental checksum of the bytes written by one write session.
///
/// `valid` is cleared as soon as the session stops being a plain sequential
/// append from block offset 0 (seek, rewrite, resize). Finalize then falls back
/// to re-reading the published file, so a sidecar is never built from a partial
/// view of the block.
struct IncrementalChecksum {
    builder: ChecksumBuilder,
    valid: bool,
}

/// A block device that owns its staging generation and is the only caller
/// allowed to finalize or abort it. `sync_data` includes its durable checkpoint.
pub trait OwnedBlockWrite: BlockIO {
    fn finish(
        &mut self,
        len: i64,
        commit: bool,
        checksum: Option<BlockChecksum>,
    ) -> CommonResult<()>;
}

enum WriteDevice {
    Legacy(Box<dyn BlockIO>),
    Owned(Box<dyn OwnedBlockWrite>),
}

impl Deref for WriteDevice {
    type Target = dyn BlockIO;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Legacy(device) => device.as_ref(),
            Self::Owned(device) => device.as_ref(),
        }
    }
}

impl DerefMut for WriteDevice {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Legacy(device) => device.as_mut(),
            Self::Owned(device) => device.as_mut(),
        }
    }
}

/// Block-relative write session produced by layout.
pub struct BlockWriteContext {
    device: WriteDevice,
    /// Base offset of the block on the backing device (0 for file-backed blocks).
    device_base: i64,
    block_size: i64,
    block_pos: i64,
    checksum: Option<IncrementalChecksum>,
}

impl BlockWriteContext {
    /// Establish the invariant `device.pos() == device_base + block_pos` by
    /// unconditionally seeking the underlying device. Callers must not rely on
    /// the layout having pre-positioned the device.
    pub fn new<D: BlockIO + 'static>(
        device: D,
        device_base: i64,
        block_size: i64,
        initial_off: i64,
    ) -> IOResult<Self> {
        Self::with_device(
            WriteDevice::Legacy(Box::new(device)),
            device_base,
            block_size,
            initial_off,
        )
    }

    pub fn new_owned(
        device: impl OwnedBlockWrite + 'static,
        block_size: i64,
        initial_off: i64,
    ) -> IOResult<Self> {
        Self::with_device(
            WriteDevice::Owned(Box::new(device)),
            0,
            block_size,
            initial_off,
        )
    }

    fn with_device(
        mut device: WriteDevice,
        device_base: i64,
        block_size: i64,
        initial_off: i64,
    ) -> IOResult<Self> {
        if initial_off < 0 || initial_off > block_size {
            return err_box!(
                "Invalid initial offset: {}, block length: {}",
                initial_off,
                block_size
            );
        }
        let absolute = absolute_offset(device_base, initial_off)?;
        try_err!(device.seek(absolute));
        Ok(Self {
            device,
            device_base,
            block_size,
            block_pos: initial_off,
            checksum: None,
        })
    }

    pub fn is_owned(&self) -> bool {
        matches!(self.device, WriteDevice::Owned(_))
    }

    pub fn finish_owned(&mut self, len: i64, commit: bool) -> Option<CommonResult<()>> {
        if !self.is_owned() {
            return None;
        }
        let checksum = if commit { self.take_checksum() } else { None };
        match &mut self.device {
            WriteDevice::Owned(device) => Some(device.finish(len, commit, checksum)),
            WriteDevice::Legacy(_) => unreachable!(),
        }
    }

    /// Start tracking a per-chunk checksum of the written bytes.
    ///
    /// Only a session that starts at offset 0 can ever cover the whole block,
    /// so a later offset leaves the context without a checksum and finalize
    /// keeps re-reading the file.
    pub fn enable_checksum(&mut self, chunk_size: u32) {
        if self.block_pos != 0 || self.checksum.is_some() {
            return;
        }
        match ChecksumBuilder::new(chunk_size) {
            Ok(builder) => {
                self.checksum = Some(IncrementalChecksum {
                    builder,
                    valid: true,
                })
            }
            Err(e) => log::warn!("disable incremental block checksum: {}", e),
        }
    }

    /// Hand over the checksum of the written bytes, or `None` when the session
    /// was not a sequential append from offset 0.
    pub fn take_checksum(&mut self) -> Option<BlockChecksum> {
        let state = self.checksum.take()?;
        state.valid.then(|| state.builder.finish())
    }

    fn invalidate_checksum(&mut self) {
        if let Some(state) = self.checksum.as_mut() {
            state.valid = false;
        }
    }

    pub fn path(&self) -> &str {
        self.device.path()
    }

    pub fn block_pos(&self) -> i64 {
        self.block_pos
    }

    pub fn supports_resize(&self) -> bool {
        self.device.supports_resize()
    }

    pub fn seek_to(&mut self, block_off: i64) -> IOResult<()> {
        if block_off < 0 || block_off > self.block_size {
            return err_box!(
                "Invalid seek offset: {}, block length: {}",
                block_off,
                self.block_size
            );
        }
        if block_off != self.block_pos {
            let absolute = absolute_offset(self.device_base, block_off)?;
            try_err!(self.device.seek(absolute));
            self.block_pos = block_off;
            // The session no longer describes the bytes before `block_off`.
            self.invalidate_checksum();
        }
        Ok(())
    }

    pub fn write_region(&mut self, region: &DataSlice) -> IOResult<()> {
        let data_len = region.len() as i64;
        let start = self.block_pos;
        let Some(write_end) = self.block_pos.checked_add(data_len) else {
            return err_box!(
                "Write range overflow: offset={}, length={}",
                self.block_pos,
                data_len
            );
        };
        if write_end > self.block_size {
            return err_box!(
                "Write range [{}, {}) exceeds block size {}",
                self.block_pos,
                write_end,
                self.block_size
            );
        }
        try_err!(self.device.write_region(region));
        self.block_pos = write_end;
        if let Some(state) = self.checksum.as_mut() {
            match region {
                // `enable_splice` delivers write payloads as a non-materialised
                // IOSlice; hashing it would copy the bytes and defeat zero-copy,
                // so drop the hint and let finalize re-read the file.
                DataSlice::IOSlice(_) => state.valid = false,
                _ if state.valid && start == state.builder.data_len() as i64 => {
                    state.builder.update(region.as_slice())
                }
                _ => state.valid = false,
            }
        }
        Ok(())
    }

    pub fn flush(&mut self) -> IOResult<()> {
        self.device.flush()
    }

    /// Make the bytes written through this session durable on the device.
    pub fn sync_data(&mut self) -> IOResult<()> {
        self.device.sync_data()
    }

    /// Bytes of the block that are on stable storage after a successful flush.
    ///
    /// This is the file extent, not [`Self::block_pos`]: a client may seek
    /// backwards, so the cursor can be behind bytes that were already flushed.
    pub fn durable_len(&self) -> IOResult<i64> {
        if self.is_owned() {
            // A successful owned sync has checkpointed the entire extent.
            return Ok(self.device.len());
        }
        match self.device.as_local() {
            Some(file) => Ok(file.metadata()?.len() as i64 - self.device_base),
            None => Ok(self.block_pos),
        }
    }

    /// Whether the underlying device has an uncertain write/flush outcome.
    pub fn has_uncertain_writes(&self) -> bool {
        self.device.has_uncertain_writes()
    }

    /// Callers must gate on `supports_resize()`; see `WriteHandler::resize`.
    pub fn resize(&mut self, truncate: bool, block_off: i64, len: i64, mode: i32) -> IOResult<()> {
        if block_off < 0 || len < 0 {
            return err_box!("Invalid resize range: offset={}, length={}", block_off, len);
        }
        let resize_end = block_off.checked_add(len).ok_or_else(|| {
            IOError::from(format!(
                "Resize range overflow: offset={}, length={}",
                block_off, len
            ))
        })?;
        if resize_end > self.block_size {
            return err_box!(
                "Resize range [{}, {}) exceeds block size {}",
                block_off,
                resize_end,
                self.block_size
            );
        }
        let absolute = absolute_offset(self.device_base, block_off)?;
        try_err!(self.device.resize(truncate, absolute, len, mode));
        // Resize changes the published bytes (truncation, preallocation or a
        // rewritten tail), so the written range is no longer authoritative.
        self.invalidate_checksum();
        Ok(())
    }

    pub fn device_len(&self) -> i64 {
        self.device.len()
    }
}

struct VerifiedReadCache {
    start: u64,
    data: Bytes,
}

/// Block-relative read session produced by layout.
pub struct BlockReadContext {
    device: Box<dyn BlockIO>,
    /// Base offset of the block on the backing device (0 for file-backed blocks).
    device_base: i64,
    /// Client-visible / master logical length for this open.
    block_size: i64,
    /// Bytes physically present on the worker. When smaller than `block_size`,
    /// reads past this offset return sparse zeros (post-resize master inflate).
    physical_len: i64,
    block_pos: i64,
    /// When set, every physical read is widened to whole chunks and verified.
    checksum: Option<BlockChecksum>,
    /// Verified checksum chunks retained between small sequential reads. A
    /// throttled replication read can request less than one checksum chunk;
    /// reusing this buffer avoids rereading and rechecking the same chunk.
    verified_cache: Option<VerifiedReadCache>,
    /// Set once a chunk's data failed its CRC. Other read errors leave it
    /// unset, so callers can tell corrupt data from IO or policy failures.
    checksum_mismatch: bool,
}

impl BlockReadContext {
    /// Establish the invariant `device.pos() == device_base + block_pos` by
    /// unconditionally seeking the underlying device. Callers must not rely on
    /// the layout having pre-positioned the device.
    pub fn new<D>(device: D, device_base: i64, block_size: i64, initial_off: i64) -> IOResult<Self>
    where
        D: BlockIO + 'static,
    {
        Self::with_physical(device, device_base, block_size, block_size, initial_off)
    }

    /// Open a reader whose logical length may exceed the physical worker bytes.
    pub fn with_physical<D>(
        mut device: D,
        device_base: i64,
        logical_len: i64,
        physical_len: i64,
        initial_off: i64,
    ) -> IOResult<Self>
    where
        D: BlockIO + 'static,
    {
        if logical_len < 0 || physical_len < 0 {
            return err_box!(
                "Invalid block lengths: logical={}, physical={}",
                logical_len,
                physical_len
            );
        }
        if physical_len > logical_len {
            return err_box!(
                "physical_len {} cannot exceed logical_len {}",
                physical_len,
                logical_len
            );
        }
        if initial_off < 0 || initial_off > logical_len {
            return err_box!(
                "Invalid initial offset: {}, block length: {}",
                initial_off,
                logical_len
            );
        }
        // Device seeks are clamped to the physical range; the sparse logical
        // tail is synthesized as zeros in `read_region`.
        let device_off = initial_off.min(physical_len);
        let absolute = absolute_offset(device_base, device_off)?;
        try_err!(device.seek(absolute));
        Ok(Self {
            device: Box::new(device),
            device_base,
            block_size: logical_len,
            physical_len,
            block_pos: initial_off,
            checksum: None,
            verified_cache: None,
            checksum_mismatch: false,
        })
    }

    /// Verify physical reads against `checksum`. It must cover at least the
    /// physical bytes, because reads are widened to its chunk boundaries.
    pub fn with_checksum(mut self, checksum: BlockChecksum) -> IOResult<Self> {
        if (checksum.data_len() as i64) < self.physical_len {
            return err_box!(
                "checksum covers {} bytes, block {} has {} physical bytes",
                checksum.data_len(),
                self.device.path(),
                self.physical_len
            );
        }
        self.checksum = Some(checksum);
        Ok(self)
    }

    pub fn is_verified(&self) -> bool {
        self.checksum.is_some()
    }

    /// True when a read failed because chunk data did not match its CRC.
    pub fn checksum_mismatch(&self) -> bool {
        self.checksum_mismatch
    }

    pub fn path(&self) -> &str {
        self.device.path()
    }

    pub fn block_pos(&self) -> i64 {
        self.block_pos
    }

    #[cfg(test)]
    fn device_pos(&self) -> i64 {
        self.device.pos()
    }

    pub fn seek_to(&mut self, block_off: i64) -> IOResult<()> {
        if block_off < 0 || block_off > self.block_size {
            return err_box!(
                "Invalid seek offset: {}, block length: {}",
                block_off,
                self.block_size
            );
        }
        if block_off != self.block_pos {
            let device_off = block_off.min(self.physical_len);
            let absolute = absolute_offset(self.device_base, device_off)?;
            self.device.seek(absolute)?;
            self.block_pos = block_off;
            self.verified_cache = None;
        }
        Ok(())
    }

    fn into_buffer(region: DataSlice) -> IOResult<BytesMut> {
        match region {
            DataSlice::Buffer(b) => Ok(b),
            DataSlice::Bytes(b) => {
                let mut buf = BytesMut::with_capacity(b.len());
                buf.extend_from_slice(&b);
                Ok(buf)
            }
            DataSlice::MemSlice(b) => {
                let mut buf = BytesMut::with_capacity(b.len());
                buf.extend_from_slice(b.as_slice());
                Ok(buf)
            }
            DataSlice::Empty => Ok(BytesMut::new()),
            DataSlice::IOSlice(_) => err_box!("Cannot materialize IOSlice for sparse pad"),
        }
    }

    #[cfg(target_os = "linux")]
    pub fn fits_owned_chunk(len: i32) -> bool {
        (1..=crate::uring::CHUNK_BYTES as i32).contains(&len)
    }

    /// A single fully physical buffered chunk on an attached ring reader.
    /// Verified and sparse sessions always use the existing read path.
    #[cfg(target_os = "linux")]
    pub fn supports_owned_read(&self, len: i32) -> bool {
        Self::fits_owned_chunk(len)
            && self.checksum.is_none()
            && self.physical_len == self.block_size
            && self.device_base >= 0
            && self.device.as_local().is_some_and(|file| {
                file.has_owned_positional_reader()
                    && self
                        .device_base
                        .checked_add(self.physical_len)
                        .is_some_and(|end| end <= file.len())
            })
    }

    /// Read from the current cursor. The caller must have ruled out sendfile
    /// and read-ahead. Only successful complete reads advance either cursor.
    #[cfg(target_os = "linux")]
    pub async fn read_owned_region(&mut self, len: i32) -> IOResult<DataSlice> {
        if !self.supports_owned_read(len) {
            return err_box!("block {} does not support this owned read", self.path());
        }
        let len = self.checked_read_len(len)?;
        let file = self
            .device
            .as_local_mut()
            .ok_or_else(|| IOError::from("owned reads require a local file"))?;
        let data = file.read_owned_region(len as usize).await?;
        self.block_pos += len;
        Ok(DataSlice::Bytes(data))
    }

    fn checked_read_len(&self, len: i32) -> IOResult<i64> {
        let remaining = self.block_size - self.block_pos;
        let read_len = (len as i64).min(remaining);
        if read_len <= 0 {
            return err_box!(
                "offset exceeds block length, length={}, offset={}",
                self.block_size,
                self.block_pos
            );
        }
        Ok(read_len)
    }

    pub fn read_region(&mut self, enable_send_file: bool, len: i32) -> IOResult<DataSlice> {
        let read_len = self.checked_read_len(len)?;

        // Entirely past physical bytes: synthesize sparse zeros.
        if self.block_pos >= self.physical_len {
            self.block_pos += read_len;
            return Ok(DataSlice::buffer(BytesMut::zeroed(read_len as usize)));
        }

        let physical_chunk = (self.physical_len - self.block_pos).min(read_len);
        let region = if self.checksum.is_some() {
            self.read_verified(physical_chunk)?
        } else {
            // send_file/IOSlice cannot be padded; force a buffered read when
            // the logical request extends into the sparse tail.
            let enable_send_file = enable_send_file && physical_chunk == read_len;
            self.device
                .read_region(enable_send_file, physical_chunk as i32)?
        };
        let got = region.len() as i64;
        if got != physical_chunk {
            let live_len = self
                .device
                .as_local()
                .and_then(|file| file.metadata().ok())
                .map(|meta| meta.len() as i64);
            return err_box!(
                "short physical read: expected {}, got {}, block_pos {}, device_pos {}, physical_len {}, device_len {}, live_len {:?}",
                physical_chunk,
                got,
                self.block_pos,
                self.device.pos(),
                self.physical_len,
                self.device.len(),
                live_len
            );
        }
        self.block_pos += got;

        let sparse_pad = read_len - physical_chunk;
        if sparse_pad == 0 {
            return Ok(region);
        }

        let mut buf = Self::into_buffer(region)?;
        buf.resize(read_len as usize, 0);
        self.block_pos += sparse_pad;
        Ok(DataSlice::buffer(buf))
    }

    /// Read `len` physical bytes at `block_pos`, verified chunk by chunk.
    ///
    /// The read is widened to the enclosing chunk boundaries, every chunk is
    /// checked, and only then is the requested range sliced out. Bytes mutated
    /// after a chunk was verified are not re-read while that chunk stays
    /// cached, so the guarantee is scoped to the lifetime of verified chunks in
    /// this session. The device is left at `block_pos + len` on every path,
    /// including cache hits.
    fn read_verified(&mut self, len: i64) -> IOResult<DataSlice> {
        let Some(checksum) = self.checksum.as_ref() else {
            return err_box!("block {} has no checksum attached", self.device.path());
        };
        let start = self.block_pos as u64;
        let end = start + len as u64;
        if let Some(hit) = self.verified_cache.as_ref().and_then(|cache| {
            let cache_end = cache.start + cache.data.len() as u64;
            (start >= cache.start && end <= cache_end).then(|| {
                cache
                    .data
                    .slice((start - cache.start) as usize..(end - cache.start) as usize)
            })
        }) {
            // The cached bytes satisfied the read, but the cursor must still
            // describe the next logical byte: read_ahead and the seek-free
            // path rely on `device.pos() == device_base + block_pos`.
            self.device
                .seek(absolute_offset(self.device_base, end as i64)?)?;
            return Ok(DataSlice::Bytes(hit));
        }
        let chunks = checksum.chunks_for_range(start, len as u64);
        let (Some(first), Some(last)) = (
            checksum.chunk_range(chunks.start),
            checksum.chunk_range(chunks.end.saturating_sub(1)),
        ) else {
            return err_box!(
                "checksum of block {} does not cover [{}, {})",
                self.device.path(),
                start,
                end
            );
        };
        let aligned_len = i32::try_from(last.end - first.start).map_err(|_| {
            IOError::from(format!(
                "checksum chunk size {} too large for a single read",
                checksum.chunk_size()
            ))
        })?;

        self.device
            .seek(absolute_offset(self.device_base, first.start as i64)?)?;
        let read = self.device.read_region(false, aligned_len);
        // Restore `device.pos() == device_base + block_pos + len` whether or
        // not the read succeeded, so a later seek-free read stays aligned.
        self.device
            .seek(absolute_offset(self.device_base, end as i64)?)?;
        let buf = Self::into_buffer(read?)?;
        if buf.len() != aligned_len as usize {
            return err_box!(
                "short physical read: expected {}, got {}, block {} range [{}, {})",
                aligned_len,
                buf.len(),
                self.device.path(),
                first.start,
                last.end
            );
        }

        for index in chunks {
            let range = checksum.chunk_range(index).unwrap_or(0..0);
            let lo = (range.start - first.start) as usize;
            let hi = (range.end - first.start) as usize;
            if let Err(e) = checksum.verify_chunk(index, &buf[lo..hi]) {
                // Index and length are valid by construction, so the only
                // failure left is a CRC mismatch.
                self.checksum_mismatch = true;
                return err_box!("block {} {}", self.device.path(), e);
            }
        }

        let head = (start - first.start) as usize;
        let cached = buf.freeze();
        let wanted = cached.slice(head..head + len as usize);
        let tail = (end - first.start) as usize;
        self.verified_cache = (tail < cached.len()).then(|| VerifiedReadCache {
            start: end,
            data: Bytes::copy_from_slice(&cached[tail..]),
        });
        Ok(DataSlice::Bytes(wanted))
    }

    pub fn supports_send_file(&self) -> bool {
        // Keep sparse sessions buffered even when the requested region is
        // currently inside physical bytes. A deferred sendfile can otherwise
        // race with block-generation replacement and expose pre-truncate data.
        // Verified sessions must read bytes into memory to check them.
        self.checksum.is_none()
            && self.physical_len == self.block_size
            && self.device.supports_send_file()
    }

    pub fn as_local_mut(&mut self) -> Option<&mut LocalFile> {
        self.device.as_local_mut()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_runtime::common::Utils;
    use std::fs::remove_file;

    /// Open the underlying LocalFile at position 0 (no pre-positioning) so
    /// `BlockWriteContext::new` / `BlockReadContext::new` are solely responsible
    /// for establishing the `device.pos() == device_base + block_pos` invariant.
    /// This mirrors the shared-device scenario (bdev/pool) that the abstraction
    /// targets.
    fn shared_write_device(path: &str) -> IOResult<LocalFile> {
        LocalFile::with_write(path, false)
    }

    fn shared_read_device(path: &str) -> IOResult<LocalFile> {
        LocalFile::with_read(path, 0)
    }

    fn ensure_parent(path: &str) -> std::io::Result<()> {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires a real io_uring executor; fallback must not pass"]
    fn real_owned_read_keeps_device_and_block_cursors_in_sync() -> IOResult<()> {
        use futures::executor::block_on;

        let backend = crate::FileIoBackend::start_uring()?;
        let backing = tempfile::NamedTempFile::new()?;
        let data = b"--abcdefghijkl";
        std::fs::write(backing.path(), data)?;
        let open = || -> IOResult<LocalFile> {
            let mut file = LocalFile::from_file("owned-read-test", backing.reopen()?)?;
            backend.attach_reader(&mut file)?;
            Ok(file)
        };
        let sparse = BlockReadContext::with_physical(open()?, 2, 13, 12, 0)?;
        assert!(!sparse.supports_owned_read(3));
        let verified = BlockReadContext::new(open()?, 2, 12, 0)?
            .with_checksum(BlockChecksum::compute(4, &data[2..])?)?;
        assert!(!verified.supports_owned_read(3));

        let mut ctx = BlockReadContext::new(open()?, 2, 12, 1)?;
        assert!(ctx.supports_owned_read(3));
        assert!(!ctx.supports_owned_read(crate::uring::CHUNK_BYTES as i32 + 1));
        let region = block_on(ctx.read_owned_region(3))?;
        assert!(matches!(region, DataSlice::Bytes(_)));
        assert_eq!(region.as_slice(), b"bcd");
        assert_eq!(ctx.block_pos(), 4);
        assert_eq!(ctx.read_region(false, 2)?.as_slice(), b"ef");
        ctx.seek_to(9)?;
        assert_eq!(block_on(ctx.read_owned_region(5))?.as_slice(), b"jkl");
        assert_eq!(ctx.block_pos(), 12);
        assert_eq!(ctx.as_local_mut().unwrap().pos(), 14);

        ctx.seek_to(0)?;
        backing.as_file().set_len(3)?;
        let err = block_on(ctx.read_owned_region(3)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(ctx.block_pos(), 0);
        assert_eq!(ctx.as_local_mut().unwrap().pos(), 2);
        Ok(())
    }

    #[test]
    fn incremental_checksum_covers_sequential_writes() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        let device = shared_write_device(&path)?;
        let mut ctx = BlockWriteContext::new(device, 0, 1024, 0)?;
        ctx.enable_checksum(64);
        ctx.write_region(&DataSlice::from_str("ABCD"))?;
        ctx.write_region(&DataSlice::from_str("E".repeat(100)))?;

        let sum = ctx
            .take_checksum()
            .expect("a sequential session has a checksum");
        let written = std::fs::read(&path)?;
        assert_eq!(sum, BlockChecksum::compute(64, &written)?);
        // The session hands its checksum over once; a second take is empty.
        assert!(ctx.take_checksum().is_none());

        let _ = remove_file(&path);
        Ok(())
    }

    /// Device that accepts every write without backing storage, so tests can
    /// feed variants the local file device rejects.
    struct SinkDevice {
        pos: i64,
        len: i64,
    }

    impl SinkDevice {
        fn new() -> Self {
            Self { pos: 0, len: 0 }
        }
    }

    impl BlockIO for SinkDevice {
        fn read_region(&mut self, _enable_send_file: bool, _len: i32) -> IOResult<DataSlice> {
            Err(IOError::from("read not supported"))
        }

        fn write_region(&mut self, region: &DataSlice) -> IOResult<()> {
            self.pos += region.len() as i64;
            self.len = self.len.max(self.pos);
            Ok(())
        }

        fn write_all(&mut self, buf: &[u8]) -> IOResult<()> {
            self.pos += buf.len() as i64;
            self.len = self.len.max(self.pos);
            Ok(())
        }

        fn read_all(&mut self, _buf: &mut [u8]) -> IOResult<()> {
            Err(IOError::from("read not supported"))
        }

        fn flush(&mut self) -> IOResult<()> {
            Ok(())
        }

        fn seek(&mut self, pos: i64) -> IOResult<i64> {
            self.pos = pos;
            Ok(pos)
        }

        fn pos(&self) -> i64 {
            self.pos
        }

        fn len(&self) -> i64 {
            self.len
        }

        fn path(&self) -> &str {
            "sink"
        }

        fn resize(&mut self, _truncate: bool, _off: i64, _len: i64, _mode: i32) -> IOResult<()> {
            Ok(())
        }
    }

    /// `worker.enable_splice` delivers write payloads as a non-materialised
    /// `DataSlice::IOSlice` (`rpc_frame::read_data`), which `as_slice` cannot
    /// materialise. The session must drop its hint instead of panicking.
    #[test]
    fn incremental_checksum_invalidates_on_ioslice() -> Result<(), Box<dyn std::error::Error>> {
        let mut ctx = BlockWriteContext::new(SinkDevice::new(), 0, 1024, 0)?;
        ctx.enable_checksum(64);
        ctx.write_region(&DataSlice::from_str("ABCD"))?;
        // The sink never dereferences the fd, so any raw value is fine.
        ctx.write_region(&DataSlice::io_slice(-1, None, 4))?;
        assert!(ctx.take_checksum().is_none());
        Ok(())
    }

    #[test]
    fn mid_block_session_never_tracks_a_checksum() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        let device = shared_write_device(&path)?;
        let mut ctx = BlockWriteContext::new(device, 0, 1024, 8)?;
        ctx.enable_checksum(64);
        ctx.write_region(&DataSlice::from_str("ABCD"))?;
        assert!(ctx.take_checksum().is_none());

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn seek_backwards_invalidates_checksum() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        let device = shared_write_device(&path)?;
        let mut ctx = BlockWriteContext::new(device, 0, 1024, 0)?;
        ctx.enable_checksum(64);
        ctx.write_region(&DataSlice::from_str("ABCDEFGH"))?;
        ctx.seek_to(0)?;
        ctx.write_region(&DataSlice::from_str("XY"))?;
        assert!(ctx.take_checksum().is_none());

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn read_context_sparse_logical_tail_returns_zeros() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        LocalFile::write_string(&path, "ABCDEF", true)?;

        let device = shared_read_device(&path)?;
        // Physical file is 6 bytes; logical open length is 10 (post-resize inflate).
        let mut ctx = BlockReadContext::with_physical(device, 0, 10, 6, 4)?;
        assert!(!ctx.supports_send_file());
        let region = ctx.read_region(false, 8)?;
        let bytes = match &region {
            DataSlice::Bytes(b) => &b[..],
            DataSlice::Buffer(b) => &b[..],
            other => panic!("unexpected slice variant: {:?}", other),
        };
        // remaining logical bytes from off=4 is 6, so request of 8 is clamped.
        assert_eq!(&bytes[..2], b"EF");
        assert_eq!(&bytes[2..], &[0u8; 4]);
        assert_eq!(ctx.block_pos(), 10);

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn read_context_rejects_short_physical_read() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        LocalFile::write_string(&path, "ABC", true)?;

        let device = shared_read_device(&path)?;
        // Advertise more physical bytes than exist on disk.
        let mut ctx = BlockReadContext::with_physical(device, 0, 10, 10, 0)?;
        let err = ctx.read_region(false, 5).unwrap_err().to_string();
        assert!(err.contains("short physical read"));

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn read_context_translates_block_relative_offsets() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        LocalFile::write_string(&path, "AAAAbbbbccccDDDD", true)?;

        let device = shared_read_device(&path)?;
        let mut ctx = BlockReadContext::new(device, 4, 8, 0)?;
        let region = ctx.read_region(false, 2)?;
        let bytes = match &region {
            DataSlice::Bytes(b) => &b[..],
            DataSlice::Buffer(b) => &b[..],
            other => panic!("unexpected slice variant: {:?}", other),
        };
        assert_eq!(bytes, b"bb");

        ctx.seek_to(4)?;
        let region = ctx.read_region(false, 4)?;
        let bytes = match &region {
            DataSlice::Bytes(b) => &b[..],
            DataSlice::Buffer(b) => &b[..],
            other => panic!("unexpected slice variant: {:?}", other),
        };
        assert_eq!(bytes, b"cccc");

        let _ = remove_file(&path);
        Ok(())
    }

    fn slice_bytes(region: &DataSlice) -> &[u8] {
        match region {
            DataSlice::Bytes(b) => &b[..],
            DataSlice::Buffer(b) => &b[..],
            other => panic!("unexpected slice variant: {:?}", other),
        }
    }

    /// Write `data` to a fresh file and open a verified reader over it, with
    /// 4-byte chunks so tests cross several chunk boundaries.
    fn verified_reader(
        data: &[u8],
        logical_len: i64,
        off: i64,
    ) -> Result<(String, BlockReadContext), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        std::fs::write(&path, data)?;
        let checksum = BlockChecksum::compute(4, data)?;
        let device = shared_read_device(&path)?;
        let ctx = BlockReadContext::with_physical(device, 0, logical_len, data.len() as i64, off)?
            .with_checksum(checksum)?;
        Ok((path, ctx))
    }

    #[test]
    fn verified_read_returns_requested_range() -> Result<(), Box<dyn std::error::Error>> {
        let data = b"0123456789abcdefXY";
        let (path, mut ctx) = verified_reader(data, data.len() as i64, 0)?;
        assert!(ctx.is_verified());
        assert!(!ctx.supports_send_file());

        // Aligned, unaligned start/end, multi-chunk, short last chunk; a
        // send_file request must still come back buffered.
        // Read smaller than one checksum chunk, then change the backing file.
        // The following read is served from the verified buffer rather than
        // rereading the mutated chunk.
        assert_eq!(slice_bytes(&ctx.read_region(true, 1)?), b"0");
        let mut changed = data.to_vec();
        changed[1] = b'X';
        std::fs::write(&path, &changed)?;
        assert_eq!(slice_bytes(&ctx.read_region(false, 3)?), b"123");
        assert_eq!(slice_bytes(&ctx.read_region(false, 3)?), b"456");
        assert_eq!(slice_bytes(&ctx.read_region(false, 6)?), b"789abc");
        ctx.seek_to(13)?;
        assert_eq!(slice_bytes(&ctx.read_region(false, 10)?), b"defXY");
        assert_eq!(ctx.block_pos(), 18);

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn verified_cache_hit_keeps_device_position_in_sync() -> Result<(), Box<dyn std::error::Error>>
    {
        let data = b"0123456789abcdef";
        let (path, mut ctx) = verified_reader(data, data.len() as i64, 0)?;

        // The first read misses and fills the cache; the second is a hit.
        assert_eq!(slice_bytes(&ctx.read_region(false, 1)?), b"0");
        assert_eq!(ctx.device_pos(), ctx.block_pos());
        assert_eq!(slice_bytes(&ctx.read_region(false, 3)?), b"123");
        assert_eq!(ctx.device_pos(), ctx.block_pos());

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn verified_read_rejects_flipped_byte() -> Result<(), Box<dyn std::error::Error>> {
        let data = b"0123456789abcdef";
        let (path, mut ctx) = verified_reader(data, data.len() as i64, 0)?;
        let mut corrupted = data.to_vec();
        corrupted[9] ^= 0x01;
        std::fs::write(&path, &corrupted)?;

        // Chunks before the corrupted one still read; any read touching
        // chunk 2 [8, 12) fails, even when the request covers one clean byte.
        assert_eq!(slice_bytes(&ctx.read_region(false, 8)?), b"01234567");
        assert!(!ctx.checksum_mismatch());
        let err = ctx.read_region(false, 1).unwrap_err().to_string();
        assert!(ctx.checksum_mismatch());
        assert!(err.contains("checksum mismatch at chunk 2"), "{err}");
        assert!(err.contains(&path), "{err}");

        // The failed read leaves the session at a consistent position.
        assert_eq!(ctx.block_pos(), 8);
        ctx.seek_to(12)?;
        assert_eq!(slice_bytes(&ctx.read_region(false, 4)?), b"cdef");

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn verified_short_read_is_not_a_checksum_mismatch() -> Result<(), Box<dyn std::error::Error>> {
        let data = b"0123456789abcdef";
        let (path, mut ctx) = verified_reader(data, data.len() as i64, 0)?;
        // Truncate under the open session: the read fails short, but the
        // data that was read is not known to be corrupt.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len(10)?;
        ctx.seek_to(8)?;
        assert!(ctx.read_region(false, 8).is_err());
        assert!(!ctx.checksum_mismatch());

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn verified_read_pads_sparse_tail() -> Result<(), Box<dyn std::error::Error>> {
        // 6 physical bytes, logical length 12: a read crossing the boundary
        // verifies the physical part and pads the rest with zeros.
        let (path, mut ctx) = verified_reader(b"ABCDEF", 12, 3)?;
        let region = ctx.read_region(false, 7)?;
        assert_eq!(slice_bytes(&region), b"DEF\0\0\0\0");
        // Only 2 logical bytes remain; the request is clamped.
        assert_eq!(slice_bytes(&ctx.read_region(false, 5)?), &[0u8; 2]);

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn verified_read_uses_block_relative_chunks() -> Result<(), Box<dyn std::error::Error>> {
        // The block lives at device offset 4; chunk offsets are block-relative.
        let path = Utils::test_file();
        ensure_parent(&path)?;
        std::fs::write(&path, b"----0123456789")?;
        let checksum = BlockChecksum::compute(4, b"0123456789")?;
        let device = shared_read_device(&path)?;
        let mut ctx = BlockReadContext::new(device, 4, 10, 5)?.with_checksum(checksum)?;
        assert_eq!(slice_bytes(&ctx.read_region(false, 5)?), b"56789");
        assert_eq!(ctx.device_pos(), 4 + ctx.block_pos());

        let _ = remove_file(&path);
        Ok(())
    }

    #[test]
    fn with_checksum_rejects_short_coverage() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        std::fs::write(&path, b"ABCDEF")?;
        let device = shared_read_device(&path)?;
        let ctx = BlockReadContext::new(device, 0, 6, 0)?;
        let checksum = BlockChecksum::compute(4, b"ABCD")?;
        assert!(ctx.with_checksum(checksum).is_err());

        let _ = remove_file(&path);
        Ok(())
    }

    /// Non-zero `device_base` plus in-block seek must translate correctly and
    /// still enforce boundary checks against `block_size`, not device length.
    #[test]
    fn write_context_translates_offsets_with_boundary() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;
        LocalFile::write_string(&path, "AAAAxxxxxxxxCCCC", true)?;

        let device = shared_write_device(&path)?;
        let mut ctx = BlockWriteContext::new(device, 4, 8, 0)?;

        let data = DataSlice::Bytes(bytes::Bytes::from_static(b"BB"));
        ctx.write_region(&data)?;
        ctx.seek_to(4)?;
        let data = DataSlice::Bytes(bytes::Bytes::from_static(b"YY"));
        ctx.write_region(&data)?;
        assert_eq!(ctx.block_pos(), 6);

        // Seek exactly to EOF of the block is allowed; any subsequent write must fail.
        ctx.seek_to(8)?;
        assert_eq!(ctx.block_pos(), 8);
        let overflow = DataSlice::Bytes(bytes::Bytes::from_static(b"Z"));
        let err = ctx.write_region(&overflow).unwrap_err().to_string();
        assert!(err.contains("exceeds block size"));

        // Beyond block_size seek is rejected.
        let err = ctx.seek_to(9).unwrap_err().to_string();
        assert!(err.contains("Invalid seek offset"));

        drop(ctx);
        let raw = std::fs::read(&path)?;
        assert_eq!(&raw[..4], b"AAAA");
        assert_eq!(&raw[4..6], b"BB");
        assert_eq!(&raw[6..8], b"xx");
        assert_eq!(&raw[8..10], b"YY");
        assert_eq!(&raw[10..12], b"xx");
        assert_eq!(&raw[12..16], b"CCCC");

        let _ = remove_file(&path);
        Ok(())
    }

    /// A backward seek moves the cursor behind bytes that were already
    /// flushed; the durable extent must not follow it.
    #[test]
    fn write_context_durable_len_ignores_backward_seek() -> Result<(), Box<dyn std::error::Error>> {
        let path = Utils::test_file();
        ensure_parent(&path)?;

        let device = shared_write_device(&path)?;
        let mut ctx = BlockWriteContext::new(device, 0, 16, 0)?;
        ctx.write_region(&DataSlice::Bytes(bytes::Bytes::from_static(b"0123456789")))?;
        ctx.flush()?;
        ctx.sync_data()?;
        assert_eq!(ctx.durable_len()?, 10);

        ctx.seek_to(0)?;
        ctx.write_region(&DataSlice::Bytes(bytes::Bytes::from_static(b"XY")))?;
        ctx.flush()?;
        ctx.sync_data()?;
        assert_eq!(ctx.block_pos(), 2);
        assert_eq!(ctx.durable_len()?, 10);

        drop(ctx);
        assert_eq!(std::fs::read(&path)?, b"XY23456789");

        let _ = remove_file(&path);
        Ok(())
    }
}
