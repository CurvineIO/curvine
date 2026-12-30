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

//! Positional reads of a local file on a Compio shard's ring.

use super::compio_splice::page_size;
use bytes::BytesMut;
use compio::buf::{BufResult, IntoInner, IoBuf, IoBufMut};
use compio::driver::op::{BufResultExt, ReadAt, Splice, SpliceFlags};
use compio::driver::SharedFd;
use compio::io::{AsyncReadAt, AsyncReadAtExt};
use curvine_io::{IOError, IOResult};
use std::cell::Cell;
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::path::Path;

thread_local!(static READS_IN_FLIGHT: Cell<usize> = const { Cell::new(0) });

/// File reads of the calling shard that the kernel may still be working on.
pub(super) fn reads_in_flight() -> usize {
    READS_IN_FLIGHT.get()
}

/// The descriptor of one read. The driver owns it until the read completes, not
/// until the future is dropped, so it counts the read for that long.
struct ReadFd(SharedFd<File>);

impl ReadFd {
    fn new(fd: SharedFd<File>) -> Self {
        READS_IN_FLIGHT.set(READS_IN_FLIGHT.get() + 1);
        Self(fd)
    }
}

impl Drop for ReadFd {
    fn drop(&mut self) {
        READS_IN_FLIGHT.set(READS_IN_FLIGHT.get() - 1);
    }
}

impl AsFd for ReadFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// `cachestat`, Linux 6.5. `libc` does not name it for every target, and the
/// number is the same on x86_64 and aarch64.
const SYS_CACHESTAT: libc::c_long = 451;

#[repr(C)]
struct CachestatRange {
    off: u64,
    len: u64,
}

#[repr(C)]
#[derive(Default)]
struct Cachestat {
    nr_cache: u64,
    nr_dirty: u64,
    nr_writeback: u64,
    nr_evicted: u64,
    nr_recently_evicted: u64,
}

/// Whether `compio.cached_splice_read` can take effect on the files in `dir`:
/// writes a small file there and asks about it as a read would.
pub fn compio_cached_splice_usable(dir: &Path) -> io::Result<bool> {
    let path = dir.join(format!(".cached_splice_probe.{}", std::process::id()));
    let usable = std::fs::write(&path, [0])
        .and_then(|()| File::open(&path))
        .map(|file| CompioLocalFile::new(file).is_cached(0, 1));
    let _ = std::fs::remove_file(&path);
    usable
}

/// A file read at explicit offsets. Its cursor is neither used nor moved, so
/// the descriptor can be shared with code that reads it elsewhere.
#[derive(Clone)]
pub(super) struct CompioLocalFile {
    fd: SharedFd<File>,
}

impl CompioLocalFile {
    pub(super) fn new(file: File) -> Self {
        Self {
            fd: SharedFd::new(file),
        }
    }

    /// Read exactly `len` bytes starting at `offset`, into a buffer with room for
    /// `capacity` bytes if that is more.
    pub(super) async fn read_exact(
        &self,
        offset: u64,
        len: usize,
        capacity: usize,
    ) -> IOResult<BytesMut> {
        // The kernel's offset is signed, and -1 means "read at the cursor".
        if i64::try_from(offset).is_err() {
            return Err(IOError::create(format!(
                "Compio file read: offset {offset} is out of range"
            )));
        }
        // The slice stops the read at `len` even if the allocation is larger.
        let buffer = BytesMut::with_capacity(capacity.max(len)).slice(..len);
        let BufResult(result, buffer) = self.read_exact_at(buffer, offset).await;
        match result {
            Ok(()) => Ok(buffer.into_inner()),
            Err(error) => Err(IOError::with_msg(error, "Compio file read")),
        }
    }

    /// Move up to `len` bytes starting at `offset` into a pipe, by reference to
    /// the page cache. Returns how many were moved, 0 at the end of the file.
    /// It uses no memory of this process, so `reads_in_flight` leaves it out.
    pub(super) async fn splice_to(
        &self,
        pipe: SharedFd<File>,
        offset: u64,
        len: usize,
    ) -> io::Result<usize> {
        let splice = self.splice_op(pipe, offset, len)?;
        compio::runtime::submit(splice).await.0
    }

    /// Whether the `len` bytes at `offset` can be spliced without waiting for
    /// the disk: the page cache holds all of them and has loaded the last one.
    /// `false` if the kernel cannot tell: before Linux 6.5, for a file whose
    /// pages it does not see, such as one on overlayfs, and for a filesystem
    /// without non-blocking reads, other than tmpfs.
    ///
    /// Pages mostly load in order, so the last one stands for the range. An
    /// earlier page may still be loading, and any may be dropped at any time.
    pub(super) fn is_cached(&self, offset: u64, len: usize) -> bool {
        self.holds_pages(offset, len) && self.is_loaded(offset.saturating_add(len as u64 - 1))
    }

    /// Whether the page cache has a page for all of the `len` bytes at
    /// `offset`, loaded or not.
    pub(super) fn holds_pages(&self, offset: u64, len: usize) -> bool {
        if len == 0 {
            return false;
        }
        let range = CachestatRange {
            off: offset,
            len: len as u64,
        };
        let mut stat = Cachestat::default();
        // SAFETY: the kernel reads `range` and writes `stat`, which have the
        // layouts it expects.
        let result = unsafe {
            libc::syscall(
                SYS_CACHESTAT,
                self.fd.as_fd().as_raw_fd(),
                &range,
                &mut stat,
                0 as libc::c_uint,
            )
        };
        let page = page_size() as u64;
        let pages = offset.saturating_add(len as u64 - 1) / page - offset / page + 1;
        result == 0 && stat.nr_cache == pages
    }

    /// Whether the byte at `offset` can be read without waiting for the disk.
    fn is_loaded(&self, offset: u64) -> bool {
        let Ok(offset) = libc::off_t::try_from(offset) else {
            return false;
        };
        let mut byte = 0_u8;
        let buffer = libc::iovec {
            iov_base: std::ptr::addr_of_mut!(byte).cast(),
            iov_len: 1,
        };
        // SAFETY: `buffer` is the one byte of `byte`, which outlives the call.
        let read = unsafe {
            libc::preadv2(
                self.fd.as_fd().as_raw_fd(),
                &buffer,
                1,
                offset,
                libc::RWF_NOWAIT,
            )
        };
        // tmpfs may refuse to be asked, but has no page before it is loaded.
        read == 1
            || (read < 0
                && io::Error::last_os_error().raw_os_error() == Some(libc::EOPNOTSUPP)
                && self.is_on_tmpfs())
    }

    fn is_on_tmpfs(&self) -> bool {
        let mut stat = MaybeUninit::<libc::statfs>::zeroed();
        // SAFETY: the kernel writes `stat`, which is valid even when zeroed.
        unsafe {
            libc::fstatfs(self.fd.as_fd().as_raw_fd(), stat.as_mut_ptr()) == 0
                && stat.assume_init().f_type == libc::TMPFS_MAGIC
        }
    }

    /// [`Self::splice_to`] with a direct call on this thread. It waits for the
    /// disk where a page is not cached, and so do the other connections of the
    /// shard: only call it for a range that [`Self::is_cached`].
    pub(super) fn splice_now(&self, pipe: &File, offset: u64, len: usize) -> io::Result<usize> {
        let mut offset = i64::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        // SAFETY: both descriptors are open for the call, which reads and moves
        // on `offset`.
        let moved = unsafe {
            libc::splice(
                self.fd.as_fd().as_raw_fd(),
                &mut offset,
                pipe.as_raw_fd(),
                std::ptr::null_mut(),
                len,
                libc::SPLICE_F_NONBLOCK,
            )
        };
        usize::try_from(moved).map_err(|_| io::Error::last_os_error())
    }

    /// The operation of [`Self::splice_to`], for a caller that submits it.
    pub(super) fn splice_op(
        &self,
        pipe: SharedFd<File>,
        offset: u64,
        len: usize,
    ) -> io::Result<Splice<SharedFd<File>, SharedFd<File>>> {
        let offset = i64::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        Ok(Splice::new(
            self.fd.clone(),
            offset,
            pipe,
            -1,
            len,
            SpliceFlags::NONBLOCK,
        ))
    }
}

impl AsyncReadAt for CompioLocalFile {
    async fn read_at<T: IoBufMut>(&self, buffer: T, pos: u64) -> BufResult<usize, T> {
        // The driver owns the buffer and the descriptor until the read completes,
        // also when this future is dropped. Dropping the runtime frees them, so a
        // shard checks `reads_in_flight` first.
        let read = ReadAt::new(ReadFd::new(self.fd.clone()), pos, buffer);
        let result = compio::runtime::submit(read).await.into_inner();
        // SAFETY: the kernel initialized the number of bytes it reports.
        unsafe { result.map_advanced() }
    }
}

#[cfg(test)]
mod tests {
    use super::CompioLocalFile;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use std::io::{Read, Seek, SeekFrom};

    #[test]
    fn positional_reads_do_not_move_the_source_cursor() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let mut source = std::fs::File::open(&path).unwrap();
        source.seek(SeekFrom::Start(4)).unwrap();
        let file = CompioLocalFile::new(source.try_clone().unwrap());

        runtime.block_on(async {
            assert_eq!(&file.read_exact(7, 3, 3).await.unwrap()[..], b"789");
            assert_eq!(
                &file.read_exact(0, 10, 10).await.unwrap()[..],
                b"0123456789"
            );
            assert!(file.read_exact(10, 0, 0).await.unwrap().is_empty());
        });

        assert_eq!(source.stream_position().unwrap(), 4);
        let mut next = [0; 2];
        source.read_exact(&mut next).unwrap();
        assert_eq!(&next, b"45");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn an_offset_the_kernel_cannot_seek_to_is_rejected() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let mut source = std::fs::File::open(&path).unwrap();
        source.seek(SeekFrom::Start(4)).unwrap();
        let file = CompioLocalFile::new(source.try_clone().unwrap());

        runtime.block_on(async {
            // To the kernel, `u64::MAX` means "read at the cursor".
            for offset in [i64::MAX as u64 + 1, u64::MAX] {
                let error = file.read_exact(offset, 3, 3).await.unwrap_err();
                assert!(error.to_string().contains("out of range"), "{error}");
            }
        });

        assert_eq!(source.stream_position().unwrap(), 4);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_past_the_end_of_the_file_fails() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let file = CompioLocalFile::new(std::fs::File::open(&path).unwrap());

        runtime.block_on(async {
            // One starts inside the file and reads short first, one starts outside.
            for offset in [8, 20] {
                let error = file.read_exact(offset, 4, 4).await.unwrap_err();
                assert!(error.to_string().contains("failed to fill"), "{error}");
            }
        });
        std::fs::remove_file(path).unwrap();
    }
}
