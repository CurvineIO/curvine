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

//! The pipes a Compio shard stages a response in, so that file bytes go from the
//! page cache to the socket without a copy through user space.
//!
//! A staged response has the file's bytes in the pipe before it is sent. A
//! linked response has only its prefix there: the file splice and the socket
//! splice are submitted as one `IOSQE_IO_LINK` pair when it is sent, with one
//! completion for both. What that first socket splice does not take follows as a
//! staged response does. If the file splice does not move its whole range,
//! nothing has been sent, and the range is read into a buffer and sent from it.

use super::compio_dispatch::InFlight;
use super::compio_file::CompioLocalFile;
use super::compio_frame::SendProgress;
use super::io_metrics::StageTimer;
use crate::message::{Message, PROTOCOL_USIZE};
use bytes::BytesMut;
use compio::driver::op::{Interest, PollOnce, Splice, SpliceFlags};
use compio::driver::SharedFd;
use compio::runtime::CancelToken;
use compio::BufResult;
use curvine_io::{IOError, IOResult};
use curvine_metrics::Histogram;
use log::debug;
use std::cell::{OnceCell, RefCell};
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// The largest pipe a response is staged in, which is also the kernel's default
/// limit for a process without privileges.
const MAX_PIPE_BYTES: usize = 1024 * 1024;

/// Pipe capacity that the shards of a server keep idle, together and each. The
/// kernel counts the capacity of a pipe, also of an empty one, against a limit
/// of the user: 64MB by default, see `/proc/sys/fs/pipe-user-pages-soft`.
const MAX_IDLE_BYTES: usize = 32 * 1024 * 1024;
const MAX_IDLE_BYTES_PER_SHARD: usize = 8 * 1024 * 1024;

/// The pipe capacity that each of `shards` keeps idle.
pub(super) fn idle_bytes_per_shard(shards: usize) -> usize {
    (MAX_IDLE_BYTES / shards.max(1)).min(MAX_IDLE_BYTES_PER_SHARD)
}

/// The pipe capacity that holds `prefix_len` written bytes followed by `len`
/// bytes of a file from `offset`, or `None` if it is over the limit.
///
/// A pipe holds pages: each page of the file takes a slot of its own, however
/// little of it is used, and the prefix takes another.
///
/// The kernel rounds a pipe up to a power of two pages, so it can take almost
/// twice this: an aligned read of 256KB and its prefix need 65 pages of 4KB and
/// get 128. That counts against the pipe memory limit of the user, see
/// `/proc/sys/fs/pipe-user-pages-soft`.
pub(super) fn splice_capacity(prefix_len: usize, offset: u64, len: usize) -> Option<usize> {
    let page = page_size();
    let skipped = (offset % page as u64) as usize;
    let slots = prefix_len.div_ceil(page) + skipped.checked_add(len)?.div_ceil(page);
    slots
        .checked_mul(page)
        .filter(|bytes| *bytes <= MAX_PIPE_BYTES)
}

pub(super) fn page_size() -> usize {
    // SAFETY: `sysconf` reads a constant of the running system.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(size).unwrap_or(4096)
}

struct Pipe {
    read: SharedFd<File>,
    write: SharedFd<File>,
    capacity: usize,
}

impl Pipe {
    fn new() -> io::Result<Self> {
        let mut fds = [-1; 2];
        // SAFETY: `fds` has room for the two descriptors.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: both descriptors are new and owned by nothing else.
        let (read, write) = unsafe { (File::from_raw_fd(fds[0]), File::from_raw_fd(fds[1])) };
        // SAFETY: `write` is an open pipe.
        let capacity = unsafe { libc::fcntl(write.as_raw_fd(), libc::F_GETPIPE_SZ) };
        let capacity = usize::try_from(capacity).map_err(|_| io::Error::last_os_error())?;
        Ok(Self {
            read: SharedFd::new(read),
            write: SharedFd::new(write),
            capacity,
        })
    }

    /// Grow the pipe to hold `bytes`. The kernel refuses a process without
    /// privileges that already holds too much pipe memory.
    fn reserve(&mut self, bytes: usize) -> io::Result<()> {
        if self.capacity >= bytes {
            return Ok(());
        }
        let bytes = libc::c_int::try_from(bytes).map_err(|_| io::ErrorKind::InvalidInput)?;
        // SAFETY: `write` is an open pipe.
        let capacity = unsafe { libc::fcntl(self.write.as_raw_fd(), libc::F_SETPIPE_SZ, bytes) };
        self.capacity = usize::try_from(capacity).map_err(|_| io::Error::last_os_error())?;
        Ok(())
    }
}

/// What goes ahead of `len` spliced bytes: the protocol and header of
/// `response`, which carries no data itself. `None` if the frame would be over
/// `max_frame_size`.
pub(super) fn splice_prefix(
    response: &Message,
    len: usize,
    max_frame_size: usize,
) -> IOResult<Option<BytesMut>> {
    if !response.data.is_empty() {
        return Err(IOError::create("a spliced response has data of its own"));
    }
    let prefix_len = PROTOCOL_USIZE + response.header_len();
    // The frame's length field does not count itself.
    let declared = prefix_len.saturating_add(len) - size_of::<i32>();
    if declared > max_frame_size {
        return Ok(None);
    }
    let mut prefix = BytesMut::with_capacity(prefix_len);
    response.encode_protocol_with_len(&mut prefix, len);
    if let Some(header) = response.header_bytes() {
        prefix.extend_from_slice(header);
    }
    Ok(Some(prefix))
}

/// Whether a read into a buffer may still serve what `error` stopped: the file
/// or its filesystem cannot be spliced, the pipe took less than expected, or the
/// splice was interrupted.
pub(super) fn can_fall_back(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP | libc::EAGAIN | libc::EINTR)
    )
}

/// The file range of a linked response, read into the pipe while the pipe is
/// sent.
pub(super) struct LinkedRange {
    pub(super) file: CompioLocalFile,
    pub(super) offset: u64,
    pub(super) len: usize,
    /// One of the shard's reads in flight, held until the pair completes.
    pub(super) operation: OwnedSemaphorePermit,
    /// Records how long the pair takes.
    pub(super) io_time: Option<Histogram>,
    pub(super) in_flight: Option<InFlight>,
}

/// What reading the file of a linked response came to.
#[derive(Debug)]
pub struct CompioFileRead {
    /// How long the linked pair took, and the read into a buffer if one
    /// followed. Waiting for the peer to take what is left is not in it.
    pub time: Duration,
    /// The response was read into a buffer, as the file splice did not move all
    /// of its range.
    pub buffered: bool,
}

/// Set by the send of a linked response once its file has been read.
pub type CompioFileReport = Rc<OnceCell<CompioFileRead>>;

/// The file range and prefix of a linked response that has not been sent.
struct Linked {
    range: LinkedRange,
    /// Kept for a range that has to be read into a buffer.
    prefix: BytesMut,
    report: CompioFileReport,
}

/// How the send of a staged response ended, unless it failed.
#[derive(Debug)]
pub(super) enum SpliceSent {
    /// The whole frame went.
    All,
    /// The file could not be read, and no byte of the frame went, so the stream
    /// can still carry another response.
    Nothing(IOError),
}

/// A response staged in a pipe, ready to be sent. Dropping it unsent discards
/// the pipe.
pub struct CompioSpliceResponse {
    lease: SpliceLease,
    /// Bytes of the frame still in the pipe.
    remaining: usize,
    link: Option<Linked>,
    from_cache: bool,
}

impl CompioSpliceResponse {
    /// Put `prefix` and then `len` bytes of `file` at `offset` into the pipe,
    /// which must be large enough for both.
    ///
    /// `cached` says that the range is in the page cache: it is then spliced
    /// with a direct call, without the hand-off to a kernel worker thread that
    /// the ring makes. What that call leaves goes through the ring.
    pub(super) async fn stage(
        mut lease: SpliceLease,
        prefix: &[u8],
        file: &CompioLocalFile,
        offset: u64,
        len: usize,
        cached: bool,
    ) -> io::Result<Self> {
        let pipe = lease.writer();
        // The pipe is empty and larger than the prefix, so this does not block.
        (&*pipe).write_all(prefix)?;

        let mut staged = 0;
        if cached {
            match file.splice_now(&pipe, offset, len) {
                Ok(moved) => staged = moved,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        let from_cache = staged == len;
        while staged < len {
            let offset = offset.saturating_add(staged as u64);
            match file.splice_to(pipe.clone(), offset, len - staged).await {
                Ok(0) => {
                    let error = "the file ends before the range does";
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, error));
                }
                Ok(moved) => staged += moved,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Self {
            lease,
            remaining: prefix.len() + len,
            link: None,
            from_cache,
        })
    }

    /// Put only `prefix` into the pipe. `range` follows it when it is sent.
    pub(super) fn stage_linked(
        mut lease: SpliceLease,
        prefix: BytesMut,
        range: LinkedRange,
    ) -> io::Result<Self> {
        (&*lease.writer()).write_all(&prefix)?;
        Ok(Self {
            lease,
            remaining: prefix.len(),
            link: Some(Linked {
                range,
                prefix,
                report: CompioFileReport::default(),
            }),
            from_cache: false,
        })
    }

    /// Whether the file bytes went into the pipe by a direct call alone, as they
    /// were in the page cache.
    pub fn from_cache(&self) -> bool {
        self.from_cache
    }

    /// Where [`Self::send`] reports how the file was read. `None` unless the
    /// response is linked.
    pub fn file_report(&self) -> Option<CompioFileReport> {
        self.link.as_ref().map(|linked| linked.report.clone())
    }

    /// Move the staged frame to `socket`, which must be non-blocking. The pipe
    /// is used again only if all of it went. After an error, or if this future
    /// is dropped before it completes, the stream must be discarded.
    pub(super) async fn send<S: AsFd + 'static>(
        mut self,
        socket: SharedFd<S>,
        progress: &SendProgress,
    ) -> IOResult<SpliceSent> {
        if let Some(linked) = self.link.take() {
            return self.send_linked(linked, socket, progress).await;
        }
        self.send_rest(socket, progress).await?;
        Ok(SpliceSent::All)
    }

    /// Move what is left of the frame from the pipe to `socket`, waiting for
    /// room as often as it takes.
    async fn send_rest<S: AsFd + 'static>(
        mut self,
        socket: SharedFd<S>,
        progress: &SendProgress,
    ) -> IOResult<()> {
        let pipe = self.lease.reader();
        let failed = |error| IOError::with_msg(error, "Compio splice to the socket");
        while self.remaining > 0 {
            match splice_to_socket(&pipe, socket.as_fd(), self.remaining) {
                Ok(0) => return Err(failed(io::ErrorKind::WriteZero.into())),
                Ok(sent) => {
                    self.remaining -= sent;
                    progress.sent();
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    wait_writable(&socket).await.map_err(failed)?;
                }
                Err(error) => return Err(failed(error)),
            }
        }
        self.lease.drained();
        Ok(())
    }

    /// Submit file → pipe and pipe → socket as one linked pair. The socket
    /// splice does not wait for room, so what it leaves in the pipe, all of the
    /// frame at most, is sent after it, without reading the file again.
    ///
    /// The file splice posts no completion when it moves its whole range, so
    /// only one completion is posted for the pair. The fork reports the file
    /// splice as moved in full then.
    ///
    /// The kernel cancels the second splice if the first does not move all of
    /// its range. Nothing has been sent then, and the response is sent from a
    /// buffer instead. If the file cannot be read either way, no response is
    /// sent.
    async fn send_linked<S: AsFd + 'static>(
        mut self,
        linked: Linked,
        socket: SharedFd<S>,
        progress: &SendProgress,
    ) -> IOResult<SpliceSent> {
        let Linked {
            range,
            prefix,
            report,
        } = linked;
        let frame = self.remaining + range.len;
        let pipe = self.lease.writer();
        let read = range.file.splice_op(pipe, range.offset, range.len);
        let read = read.map_err(|error| IOError::with_msg(error, "Compio linked file splice"))?;
        let send = Splice::new(
            self.lease.reader(),
            -1,
            socket.clone(),
            -1,
            frame,
            SpliceFlags::NONBLOCK,
        );

        let reading = StageTimer::start(range.io_time.as_ref());
        let started = Instant::now();
        // The driver keeps the descriptors open until both splices end, also if
        // this future is dropped, which cancels them.
        progress.reading_file();
        let cancel = CancelToken::new();
        let (pair, _) = compio::runtime::submit_linked_skip_success(read, send, range.len, &cancel)
            .map_err(|error| IOError::with_msg(error, "submit Compio linked splice"))?;
        let (BufResult(read, _), BufResult(sent, _)) = pair.await;

        if !matches!(read, Ok(read) if read == range.len) {
            if !matches!(&sent, Err(error) if error.raw_os_error() == Some(libc::ECANCELED)) {
                return Err(IOError::create(
                    "Compio linked socket splice was not cancelled after a short file splice",
                ));
            }
            let data = match read {
                Err(error) if !can_fall_back(&error) => {
                    Err(IOError::with_msg(error, "Compio linked file splice"))
                }
                _ => {
                    let read = range.file.read_exact(range.offset, range.len, range.len);
                    read.await
                }
            };
            let data = match data {
                Ok(data) => data,
                Err(error) => return Ok(SpliceSent::Nothing(error)),
            };
            let _ = report.set(CompioFileRead {
                time: started.elapsed(),
                buffered: true,
            });
            drop((reading, range.operation, range.in_flight));
            progress.file_read();
            // Nothing else is sent from the pipe. It still holds the prefix, so
            // this discards it, and frees its slot for other reads while the
            // peer takes the response.
            drop(self);
            send_all(&socket, &prefix, libc::MSG_MORE, progress).await?;
            send_all(&socket, &data, 0, progress).await?;
            return Ok(SpliceSent::All);
        }
        let _ = report.set(CompioFileRead {
            time: started.elapsed(),
            buffered: false,
        });
        drop((reading, range.operation, range.in_flight));
        progress.file_read();

        self.remaining = match sent {
            Ok(0) => {
                let error = io::ErrorKind::WriteZero.into();
                return Err(IOError::with_msg(error, "Compio linked socket splice"));
            }
            Ok(sent) => frame - sent,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                frame
            }
            Err(error) => return Err(IOError::with_msg(error, "Compio linked socket splice")),
        };
        self.send_rest(socket, progress).await?;
        Ok(SpliceSent::All)
    }
}

/// Splice from `pipe` to the non-blocking `socket` on this thread. It does not
/// wait, as the data is in the pipe already. The ring would hand the splice to a
/// kernel worker thread, which costs more than the call.
fn splice_to_socket(pipe: &File, socket: BorrowedFd<'_>, len: usize) -> io::Result<usize> {
    // SAFETY: both descriptors are open for the call, which takes no offsets.
    let sent = unsafe {
        libc::splice(
            pipe.as_raw_fd(),
            std::ptr::null_mut(),
            socket.as_raw_fd(),
            std::ptr::null_mut(),
            len,
            libc::SPLICE_F_NONBLOCK,
        )
    };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

/// Wait until `socket` can take more.
async fn wait_writable<S: AsFd + 'static>(socket: &SharedFd<S>) -> io::Result<()> {
    let writable = PollOnce::new(socket.clone(), Interest::Writable);
    compio::runtime::submit(writable).await.0.map(drop)
}

/// Send all of `bytes` on this thread to the non-blocking `socket`, waiting for
/// room as often as it takes.
async fn send_all<S: AsFd + 'static>(
    socket: &SharedFd<S>,
    mut bytes: &[u8],
    flags: libc::c_int,
    progress: &SendProgress,
) -> IOResult<()> {
    let failed = |error| IOError::with_msg(error, "Compio send to the socket");
    while !bytes.is_empty() {
        // SAFETY: the socket is open for the call, which reads `bytes` only.
        let sent = unsafe {
            libc::send(
                socket.as_fd().as_raw_fd(),
                bytes.as_ptr().cast(),
                bytes.len(),
                flags | libc::MSG_NOSIGNAL,
            )
        };
        match usize::try_from(sent).map_err(|_| io::Error::last_os_error()) {
            Ok(0) => return Err(failed(io::ErrorKind::WriteZero.into())),
            Ok(sent) => {
                bytes = &bytes[sent..];
                progress.sent();
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                wait_writable(socket).await.map_err(failed)?;
            }
            Err(error) => return Err(failed(error)),
        }
    }
    Ok(())
}

/// The pipes of one Compio shard. Each serves one response at a time.
pub(super) struct SplicePool {
    slots: Arc<Semaphore>,
    idle: RefCell<Vec<Pipe>>,
    max_idle_bytes: usize,
    max_frame_size: usize,
}

impl SplicePool {
    pub(super) fn new(max_pipes: usize, max_idle_bytes: usize, max_frame_size: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(max_pipes)),
            idle: RefCell::default(),
            max_idle_bytes,
            max_frame_size,
        }
    }

    pub(super) fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    #[cfg(test)]
    pub(super) fn idle_pipes(&self) -> usize {
        self.idle.borrow().len()
    }

    /// The pool of the calling shard thread. The first call on a thread sets
    /// its limits; a shard thread serves one server.
    pub(super) fn of_current_shard(
        max_pipes: usize,
        max_idle_bytes: usize,
        max_frame_size: usize,
    ) -> Rc<Self> {
        thread_local!(static SHARD: OnceCell<Rc<SplicePool>> = const { OnceCell::new() });
        SHARD.with(|shard| {
            shard
                .get_or_init(|| Rc::new(Self::new(max_pipes, max_idle_bytes, max_frame_size)))
                .clone()
        })
    }

    /// An empty pipe of at least `capacity` bytes. `None` if all are in use or
    /// the kernel gives no such pipe. It does not wait for one: a pipe is in use
    /// until a peer, which may be slow, has taken its response.
    ///
    /// Takes the smallest idle pipe that is large enough, so that a small
    /// request does not leave a large one to grow another pipe.
    pub(super) fn acquire(self: &Rc<Self>, capacity: usize) -> IOResult<Option<SpliceLease>> {
        let slot = match self.slots.clone().try_acquire_owned() {
            Ok(slot) => slot,
            Err(TryAcquireError::NoPermits) => return Ok(None),
            Err(TryAcquireError::Closed) => {
                return Err(IOError::create("the splice pool is closed"))
            }
        };

        let idle = {
            let mut idle = self.idle.borrow_mut();
            let smallest_fit = idle
                .iter()
                .enumerate()
                .filter(|(_, pipe)| pipe.capacity >= capacity)
                .min_by_key(|(_, pipe)| pipe.capacity)
                .map(|(index, _)| index);
            match smallest_fit {
                Some(index) => Some(idle.swap_remove(index)),
                None => idle.pop(),
            }
        };
        let mut pipe = match idle.map_or_else(Pipe::new, Ok) {
            Ok(pipe) => pipe,
            Err(error) => {
                debug!("no splice pipe: {error}");
                return Ok(None);
            }
        };
        if let Err(error) = pipe.reserve(capacity) {
            debug!("no splice pipe of {capacity} bytes: {error}");
            // Still empty, and large enough for a smaller request.
            self.keep(pipe);
            return Ok(None);
        }

        Ok(Some(SpliceLease {
            pool: self.clone(),
            pipe: Some(pipe),
            empty: true,
            _slot: slot,
        }))
    }

    /// Keep an empty pipe for a later response, or close it if enough are idle.
    /// Pipes never shrink, so those of a burst would hold on to pipe memory and
    /// descriptors for good.
    fn keep(&self, pipe: Pipe) {
        let mut idle = self.idle.borrow_mut();
        let idle_bytes: usize = idle.iter().map(|pipe| pipe.capacity).sum();
        if idle_bytes + pipe.capacity <= self.max_idle_bytes {
            idle.push(pipe);
        }
    }
}

/// One pipe, for one response. It goes back to the pool only if it is empty:
/// what is left in it would be sent ahead of the next response.
pub(super) struct SpliceLease {
    pool: Rc<SplicePool>,
    pipe: Option<Pipe>,
    empty: bool,
    _slot: OwnedSemaphorePermit,
}

impl SpliceLease {
    fn pipe(&self) -> &Pipe {
        self.pipe.as_ref().expect("a lease holds its pipe")
    }

    pub(super) fn reader(&self) -> SharedFd<File> {
        self.pipe().read.clone()
    }

    /// The writing end. The pipe counts as filled from now on.
    pub(super) fn writer(&mut self) -> SharedFd<File> {
        self.empty = false;
        self.pipe().write.clone()
    }

    /// Everything written to the pipe has been read from it.
    pub(super) fn drained(&mut self) {
        self.empty = true;
    }
}

impl Drop for SpliceLease {
    fn drop(&mut self) {
        // A dirty pipe is closed, once no operation in the kernel holds it.
        if let Some(pipe) = self.pipe.take().filter(|_| self.empty) {
            self.pool.keep(pipe);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        can_fall_back, idle_bytes_per_shard, page_size, send_all, splice_capacity, splice_prefix,
        CompioFileReport, CompioSpliceResponse, SpliceLease, SplicePool, SpliceSent,
        MAX_IDLE_BYTES_PER_SHARD, MAX_PIPE_BYTES,
    };
    use crate::message::{Builder, Message, PROTOCOL_USIZE};
    use crate::server::compio_admission::ReadAdmission;
    use crate::server::compio_file::CompioLocalFile;
    use crate::server::compio_frame::SendProgress;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use crate::server::{compio_cached_splice_usable, CompioConnectionIo};
    use bytes::BytesMut;
    use compio::driver::SharedFd;
    use curvine_io::{DataSlice, IOResult};
    use socket2::SockRef;
    use std::fs::File;
    use std::future::Future;
    use std::io::{self, Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::path::Path;
    use std::rc::Rc;
    use std::time::Duration;

    const FRAME: usize = 16 * 1024 * 1024;

    fn descriptor(lease: &SpliceLease) -> i32 {
        lease.reader().as_raw_fd()
    }

    /// A connection with pipes for frames of up to 16MB, attached to `path`.
    fn connection(
        reads: &Rc<ReadAdmission>,
        pool: &Rc<SplicePool>,
        path: &Path,
    ) -> CompioConnectionIo {
        let io = CompioConnectionIo::new(reads.clone()).with_splice(Some(pool.clone()));
        io.attach_file(File::open(path).unwrap());
        io
    }

    fn pool(pipes: usize) -> Rc<SplicePool> {
        Rc::new(SplicePool::new(pipes, MAX_IDLE_BYTES_PER_SHARD, FRAME))
    }

    fn reads(bytes: usize) -> Rc<ReadAdmission> {
        Rc::new(ReadAdmission::new(1, bytes))
    }

    fn response() -> Message {
        Builder::new_rpc(1).req_id(7).build()
    }

    /// Whether `future` is still waiting after a while. It is dropped then.
    async fn waits<T>(future: impl Future<Output = T>) -> bool {
        compio::time::timeout(Duration::from_millis(50), future)
            .await
            .is_err()
    }

    /// What the pipe of `staged` holds.
    fn drain(staged: &CompioSpliceResponse) -> Vec<u8> {
        let mut bytes = vec![0; staged.remaining];
        (&*staged.lease.reader()).read_exact(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn splice_prefix_declares_external_payload_without_owning_it() {
        let response = Builder::new_rpc(1)
            .req_id(7)
            .header(BytesMut::from(&b"header"[..]))
            .build();

        let prefix = splice_prefix(&response, 100, FRAME).unwrap().unwrap();

        let (protocol, header, data) = Message::decode_protocol(&mut &prefix[..]).unwrap();
        assert_eq!((protocol.req_id, header, data), (7, 6, 100));
        assert_eq!(&prefix[PROTOCOL_USIZE..], b"header");

        // The length field does not count itself.
        let limit = PROTOCOL_USIZE + 6 + 100 - 4;
        assert!(splice_prefix(&response, 100, limit).unwrap().is_some());
        assert!(splice_prefix(&response, 100, limit - 1).unwrap().is_none());

        let data = DataSlice::Buffer(BytesMut::from(&b"data"[..]));
        let owning = Builder::new_rpc(1).data(data).build();
        assert!(splice_prefix(&owning, 100, FRAME).is_err());
    }

    #[test]
    fn file_to_pipe_splice_stages_prefix_and_exact_256k_positional_bytes() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let content: Vec<u8> = (0..300 * 1024).map(|i| (i % 251) as u8).collect();
        let path = temp_file(&content);
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            // Unaligned at both ends, so it reaches into one more page.
            let (offset, len) = (1234, 256 * 1024);
            let staged = io.splice_local_file(&response(), offset, len).await;
            let staged = staged.unwrap().expect("spliced");

            let bytes = drain(&staged);
            let prefix = splice_prefix(&response(), len, FRAME).unwrap().unwrap();
            assert_eq!(&bytes[..prefix.len()], &prefix[..]);
            assert_eq!(&bytes[prefix.len()..], &content[1234..1234 + len]);
        });
        std::fs::remove_file(path).unwrap();
    }

    /// Drop `file` from the page cache.
    fn evict(file: &File) {
        file.sync_all().unwrap();
        // SAFETY: `file` is open; the call takes no memory.
        let result =
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        assert_eq!(result, 0);
    }

    /// A file of `len` bytes, just written, or `None` where the kernel does not
    /// tell what of it is cached or cannot drop it: before Linux 6.5, and on
    /// overlayfs or tmpfs.
    fn evictable_file(len: usize) -> Option<(std::path::PathBuf, Vec<u8>)> {
        let (path, content) = pattern_file(len);
        let file = CompioLocalFile::new(File::open(&path).unwrap());
        let seen = file.is_cached(0, len);
        evict(&File::open(&path).unwrap());
        if !seen || file.is_cached(0, len) {
            let required = std::env::var("CURVINE_REQUIRE_CACHESTAT").as_deref() == Ok("1");
            assert!(
                !required,
                "cachestat is required but says nothing of {}",
                path.display()
            );
            eprintln!(
                "skipped: the page cache of {} cannot be told",
                path.display()
            );
            std::fs::remove_file(path).unwrap();
            return None;
        }
        std::fs::write(&path, &content).unwrap();
        Some((path, content))
    }

    #[test]
    fn a_cached_range_is_told_from_one_that_is_not() {
        let page = page_size();
        let Some((path, _)) = evictable_file(64 * page) else {
            return;
        };
        let handle = File::open(&path).unwrap();
        let file = CompioLocalFile::new(File::open(&path).unwrap());

        assert!(file.is_cached(0, 64 * page));
        // A range that starts and ends inside pages.
        assert!(file.is_cached(page as u64 - 1, 2));
        assert!(!file.is_cached(0, 0));
        assert!(!file.is_cached(0, 65 * page), "past the end of the file");

        evict(&handle);
        assert!(!file.is_cached(0, 64 * page));
        // Loads the first page alone.
        // SAFETY: `handle` is open; the call takes no memory.
        unsafe { libc::posix_fadvise(handle.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) };
        std::os::unix::fs::FileExt::read_exact_at(&handle, &mut [0], 0).unwrap();
        assert!(file.is_cached(0, 1));
        assert!(!file.is_cached(0, 64 * page), "partly cached");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_range_that_is_still_loading_is_not_cached() {
        let len = 64 * 1024;
        let Some((path, _)) = evictable_file(len) else {
            return;
        };
        let handle = File::open(&path).unwrap();
        let file = CompioLocalFile::new(File::open(&path).unwrap());

        // The disk may finish before the range is asked about, so try again.
        let refused = (0..200).any(|_| {
            evict(&handle);
            // Starts loading the range and does not wait for it.
            // SAFETY: `handle` is open; the call takes no memory.
            unsafe {
                libc::posix_fadvise(
                    handle.as_raw_fd(),
                    0,
                    len as libc::off_t,
                    libc::POSIX_FADV_WILLNEED,
                )
            };
            file.holds_pages(0, len) && !file.is_cached(0, len)
        });
        assert!(
            refused,
            "a range was taken as cached as soon as it had pages"
        );

        std::os::unix::fs::FileExt::read_exact_at(&handle, &mut vec![0; len], 0).unwrap();
        assert!(file.is_cached(0, len));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cached_splice_is_usable_on_the_test_disk_and_on_tmpfs() {
        let Some((path, _)) = evictable_file(1) else {
            return;
        };
        for dir in [path.parent().unwrap(), std::path::Path::new("/dev/shm")] {
            if dir.is_dir() {
                assert!(compio_cached_splice_usable(dir).unwrap(), "{dir:?}");
            }
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_cached_range_is_staged_with_a_direct_call() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (offset, len) = (1234, 256 * 1024);
        let Some((path, content)) = evictable_file(300 * 1024) else {
            return;
        };
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path).with_cached_splice(true);
        let through_the_ring = connection(&reads, &pool, &path);
        let prefix = splice_prefix(&response(), len, FRAME).unwrap().unwrap();
        let expected = [&prefix[..], &content[1234..1234 + len]].concat();

        runtime.block_on(async {
            for (io, evicted, from_cache) in [
                (&io, false, true),
                (&through_the_ring, false, false),
                (&io, true, false),
            ] {
                if evicted {
                    evict(&File::open(&path).unwrap());
                }
                let staged = io.splice_local_file(&response(), offset, len).await;
                let staged = staged.unwrap().expect("spliced");
                assert_eq!(staged.from_cache(), from_cache, "evicted: {evicted}");
                assert_eq!(drain(&staged), expected);
                io.release_reads();
            }
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_cached_range_is_not_linked() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let Some((path, content)) = evictable_file(64 * 1024) else {
            return;
        };
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path).with_cached_splice(true);

        runtime.block_on(async {
            for evicted in [false, true] {
                if evicted {
                    evict(&File::open(&path).unwrap());
                }
                let staged = io.link_local_file(&response(), 0, 64 * 1024).await;
                let staged = staged.unwrap().expect("spliced");
                assert_eq!(staged.from_cache(), !evicted);
                assert_eq!(staged.file_report().is_some(), evicted, "linked");

                let (socket, peer) = socket_pair(ROOMY);
                let progress = SendProgress::new();
                let sent = staged.send(SharedFd::new(socket), &progress).await;
                assert!(matches!(sent, Ok(SpliceSent::All)), "{sent:?}");
                io.release_reads();
                assert_eq!(received(peer), frame(&content, 0, 64 * 1024));
            }
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn recoverable_splice_errors_are_classified_as_fallback() {
        for code in [
            libc::EINVAL,
            libc::ENOSYS,
            libc::EOPNOTSUPP,
            libc::EAGAIN,
            libc::EINTR,
        ] {
            assert!(can_fall_back(&io::Error::from_raw_os_error(code)), "{code}");
        }
        for code in [libc::EIO, libc::EBADF, libc::ENOMEM] {
            assert!(
                !can_fall_back(&io::Error::from_raw_os_error(code)),
                "{code}"
            );
        }
        assert!(!can_fall_back(&io::ErrorKind::UnexpectedEof.into()));
    }

    #[test]
    fn a_full_pipe_is_a_fallback_and_not_a_retry() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(&vec![1; 8 * page_size()]);
        let file = CompioLocalFile::new(File::open(&path).unwrap());
        let pool = pool(1);

        runtime.block_on(async {
            let lease = pool.acquire(1).unwrap().unwrap();
            // One slot, which the prefix takes.
            let writer = lease.pipe().write.as_raw_fd();
            // SAFETY: `writer` is an open pipe.
            let capacity = unsafe { libc::fcntl(writer, libc::F_SETPIPE_SZ, 1) };
            assert_eq!(capacity as usize, page_size());

            let stage = CompioSpliceResponse::stage(lease, b"prefix", &file, 0, page_size(), false);
            let staged = compio::time::timeout(Duration::from_secs(10), stage).await;
            let Err(error) = staged.expect("it kept trying") else {
                panic!("staged into a full pipe");
            };
            assert!(can_fall_back(&error), "{error}");
            assert!(
                pool.idle.borrow().is_empty(),
                "the prefix stayed in the pipe"
            );
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn unsupported_splice_discards_prefix_pipe_and_reuses_file_for_buffered_fallback() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (pool, reads) = (pool(1), reads(1024));
        // Readable, and cannot be spliced.
        let io = connection(&reads, &pool, Path::new("/proc/self/maps"));

        runtime.block_on(async {
            let staged = io.splice_local_file(&response(), 0, 16).await.unwrap();
            assert!(staged.is_none());
            assert!(
                pool.idle.borrow().is_empty(),
                "the prefix stayed in the pipe"
            );
            // Nothing of the splice is held: the whole budget is free.
            assert_eq!(io.read_local_file(0, 16, 1024).await.unwrap().len(), 16);
        });
    }

    #[test]
    fn oversized_splice_selection_returns_exact_buffered_fallback() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let content = vec![5; 2 * MAX_PIPE_BYTES];
        let path = temp_file(&content);
        let (pool, reads) = (pool(1), reads(FRAME));
        let io = connection(&reads, &pool, &path);
        let small_frames = Rc::new(SplicePool::new(1, MAX_IDLE_BYTES_PER_SHARD, 1024));
        let limited = connection(&reads, &small_frames, &path);

        runtime.block_on(async {
            let len = content.len();
            let staged = io.splice_local_file(&response(), 0, len).await.unwrap();
            assert!(staged.is_none(), "no pipe holds it");
            let data = io.read_local_file(0, len, len).await.unwrap();
            assert_eq!(&data[..], &content[..]);

            let staged = limited.splice_local_file(&response(), 0, 2048).await;
            assert!(staged.unwrap().is_none(), "over the frame limit");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_file_that_ends_early_fails_the_splice() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let (pool, reads) = (pool(1), reads(1024));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let Err(error) = io.splice_local_file(&response(), 4, 7).await else {
                panic!("spliced past the end of the file");
            };
            assert!(error.to_string().contains("ends before"), "{error}");
            assert!(pool.idle.borrow().is_empty());
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_splice_without_a_free_pipe_is_a_fallback_and_holds_nothing() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let (pool, reads) = (pool(1), reads(20));
        let first = connection(&reads, &pool, &path);
        let second = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let staged = first.splice_local_file(&response(), 0, 10).await.unwrap();
            assert!(staged.is_some());
            let request = response();
            let busy = second.splice_local_file(&request, 0, 10);
            let busy = compio::time::timeout(Duration::from_secs(10), busy).await;
            let busy = busy.expect("it waited for a pipe").unwrap();
            assert!(busy.is_none(), "the only pipe is in use");

            // The rest of the budget and the one read slot are free.
            assert!(!waits(second.read_local_file(0, 10, 10)).await);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn second_splice_waits_for_pipe_byte_budget_until_first_payload_drops() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        let (pool, reads) = (pool(2), reads(10));
        let first = connection(&reads, &pool, &path);
        let second = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let staged = first.splice_local_file(&response(), 0, 10).await.unwrap();
            assert!(waits(second.splice_local_file(&response(), 0, 1)).await);

            // What the server does once the response is sent or given up.
            drop(staged);
            first.release_reads();
            assert!(!waits(second.splice_local_file(&response(), 0, 1)).await);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn disabled_connection_has_no_splice_pool() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let io = CompioConnectionIo::new(reads(1024));
        assert!(!io.splice_enabled());
        runtime.block_on(async {
            let staged = io.splice_local_file(&response(), 0, 1).await.unwrap();
            assert!(staged.is_none());
        });
    }

    #[test]
    fn splice_capacity_accounts_for_prefix_and_file_page_ranges() {
        let page = page_size();
        let pages = |count: usize| Some(count * page);
        assert_eq!(splice_capacity(22, 0, page), pages(2));
        // A range that starts inside a page reaches into one more.
        assert_eq!(splice_capacity(22, 1, page), pages(3));
        assert_eq!(splice_capacity(22, page as u64 - 1, 2), pages(3));
        assert_eq!(splice_capacity(22, page as u64, 64 * page), pages(65));
        assert_eq!(splice_capacity(page + 1, 0, 1), pages(3));

        assert_eq!(
            splice_capacity(22, 0, MAX_PIPE_BYTES - page),
            Some(MAX_PIPE_BYTES)
        );
        assert_eq!(splice_capacity(22, 0, MAX_PIPE_BYTES), None);
        assert_eq!(splice_capacity(22, 0, usize::MAX), None);
    }

    #[test]
    fn splice_pool_is_bounded_grows_and_reuses_exclusive_pipe_slots() {
        let pool = Rc::new(SplicePool::new(1, MAX_IDLE_BYTES_PER_SHARD, 0));
        let large = 64 * page_size() * 2;

        let mut lease = pool.acquire(page_size()).unwrap().unwrap();
        let first = descriptor(&lease);
        let second = pool.acquire(1).unwrap();
        assert!(second.is_none(), "the only pipe was lent twice");

        // Filled and drained, it is lent again, and grown.
        lease.writer();
        lease.drained();
        drop(lease);
        let mut lease = pool.acquire(large).unwrap().unwrap();
        assert_eq!(descriptor(&lease), first);
        assert!(lease.pipe().capacity >= large);

        // Left filled, it is not.
        lease.writer();
        drop(lease);
        assert!(pool.idle.borrow().is_empty());
        let lease = pool.acquire(1).unwrap().unwrap();
        drop(lease);
        assert_eq!(pool.idle.borrow().len(), 1);
    }

    #[test]
    fn a_pipe_the_kernel_will_not_grow_is_kept() {
        let pool = pool(1);

        // A new pipe is kept as well.
        assert!(pool.acquire(usize::MAX).unwrap().is_none());
        assert_eq!(pool.idle.borrow().len(), 1);

        // So is one that comes from the pool.
        assert!(pool.acquire(usize::MAX).unwrap().is_none());
        assert_eq!(pool.idle.borrow().len(), 1, "the pipe was closed");
    }

    #[test]
    fn the_smallest_pipe_that_fits_is_taken() {
        let pool = pool(2);
        let large = 64 * page_size() * 2;

        for large_returned_last in [true, false] {
            let small = pool.acquire(1).unwrap().unwrap();
            let big = pool.acquire(large).unwrap().unwrap();
            let (small_fd, big_fd) = (descriptor(&small), descriptor(&big));
            if large_returned_last {
                drop(small);
                drop(big);
            } else {
                drop(big);
                drop(small);
            }

            let lease = pool.acquire(1).unwrap().unwrap();
            assert_eq!(descriptor(&lease), small_fd);
            let other = pool.acquire(large).unwrap().unwrap();
            assert_eq!(descriptor(&other), big_fd);
        }
    }

    #[test]
    fn idle_pipes_are_limited_by_their_total_capacity() {
        let large = 64 * page_size() * 2;
        let pool = Rc::new(SplicePool::new(4, 2 * large, FRAME));

        // The pipes in use are not limited.
        let mut burst = Vec::new();
        for _ in 0..4 {
            burst.push(pool.acquire(large).unwrap().unwrap());
        }
        drop(burst);
        assert_eq!(pool.idle.borrow().len(), 2);

        // All of them can be lent again.
        let mut burst = Vec::new();
        for _ in 0..4 {
            burst.push(pool.acquire(1).unwrap().unwrap());
        }
        assert!(pool.idle.borrow().is_empty());
        drop(burst);
        // Two large pipes and two new ones, which are smaller.
        let idle: usize = pool.idle.borrow().iter().map(|pipe| pipe.capacity).sum();
        assert!(idle <= 2 * large, "{idle}");
    }

    #[test]
    fn the_shards_share_the_idle_pipe_capacity() {
        const MB: usize = 1024 * 1024;
        let limits = [1, 4, 8, 16].map(idle_bytes_per_shard);
        assert_eq!(limits, [8 * MB, 8 * MB, 4 * MB, 2 * MB]);
    }

    /// A connected pair of stream sockets. The sending end does not block, and
    /// takes about `send_buffer` bytes while its peer reads nothing.
    fn socket_pair(send_buffer: usize) -> (UnixStream, UnixStream) {
        let (socket, peer) = UnixStream::pair().unwrap();
        SockRef::from(&socket)
            .set_send_buffer_size(send_buffer)
            .unwrap();
        socket.set_nonblocking(true).unwrap();
        (socket, peer)
    }

    /// Room for a frame of 256KB, also where `net.core.wmem_max` is the default.
    const ROOMY: usize = 1024 * 1024;

    async fn send_linked(
        io: &CompioConnectionIo,
        socket: UnixStream,
        offset: u64,
        len: usize,
    ) -> IOResult<()> {
        match send_reporting(io, socket, offset, len).await.0? {
            SpliceSent::All => Ok(()),
            SpliceSent::Nothing(error) => Err(error),
        }
    }

    /// [`send_linked`], with what was reported about the file.
    async fn send_reporting(
        io: &CompioConnectionIo,
        socket: UnixStream,
        offset: u64,
        len: usize,
    ) -> (IOResult<SpliceSent>, CompioFileReport) {
        let staged = io.link_local_file(&response(), offset, len).await;
        let staged = staged.unwrap().expect("linked");
        let report = staged.file_report().expect("linked");
        let sent = staged
            .send(SharedFd::new(socket), &SendProgress::new())
            .await;
        io.release_reads();
        (sent, report)
    }

    /// The error of a file that could not be read, with nothing sent.
    fn unsent(sent: IOResult<SpliceSent>) -> String {
        match sent {
            Ok(SpliceSent::Nothing(error)) => error.to_string(),
            sent => panic!("{sent:?}"),
        }
    }

    /// Write to `socket` until it takes no more. Returns how much it took.
    fn fill(mut socket: &UnixStream) -> usize {
        let mut filled = 0;
        loop {
            match socket.write(&[0; 4096]) {
                Ok(written) => filled += written,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return filled,
                Err(error) => panic!("{error}"),
            }
        }
    }

    /// Everything `peer` gets before the other end is closed.
    fn received(mut peer: UnixStream) -> Vec<u8> {
        peer.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut bytes = Vec::new();
        peer.read_to_end(&mut bytes).unwrap();
        bytes
    }

    fn frame(content: &[u8], offset: usize, len: usize) -> Vec<u8> {
        let prefix = splice_prefix(&response(), len, FRAME).unwrap().unwrap();
        [&prefix[..], &content[offset..offset + len]].concat()
    }

    fn pattern_file(len: usize) -> (std::path::PathBuf, Vec<u8>) {
        let content: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        (temp_file(&content), content)
    }

    #[test]
    fn linked_splice_round_trips_exact_frames_for_target_sizes() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = pattern_file(300 * 1024);
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            for len in [1, 4096, 16 * 1024, 64 * 1024, 128 * 1024, 256 * 1024] {
                let (socket, peer) = socket_pair(ROOMY);
                send_linked(&io, socket, 1234, len).await.unwrap();
                assert_eq!(received(peer), frame(&content, 1234, len), "{len}");
                assert_eq!(pool.idle_pipes(), 1, "the drained pipe is kept");
            }
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_of_a_range_past_the_end_sends_nothing_and_reports_the_file() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = pattern_file(10);
        let (pool, reads) = (pool(1), reads(1024));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            // The first splice moves some of the range, or none of it.
            for offset in [4, 10] {
                let (socket, peer) = socket_pair(ROOMY);
                let (sent, report) = send_reporting(&io, socket, offset, 16).await;
                let error = unsent(sent);
                assert!(error.contains("Compio file read"), "{error}");
                assert!(received(peer).is_empty(), "frame bytes reached the socket");
                assert_eq!(pool.idle_pipes(), 0, "the prefix stayed in the pipe");
                assert!(report.get().is_none(), "the file was not read");
            }
            // The slot, the read in flight and the budget are free again.
            let (socket, peer) = socket_pair(ROOMY);
            send_linked(&io, socket, 0, 10).await.unwrap();
            assert_eq!(received(peer), frame(&content, 0, 10));
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_of_a_file_that_cannot_be_spliced_sends_it_from_a_buffer() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (pool, reads) = (pool(1), reads(1024));
        // Readable, and cannot be spliced. Its first mapping does not change.
        let maps = Path::new("/proc/self/maps");
        let content = std::fs::read(maps).unwrap();
        let io = connection(&reads, &pool, maps);

        runtime.block_on(async {
            for full in [false, true] {
                let (socket, peer) = socket_pair(if full { 4096 } else { ROOMY });
                let filled = if full { fill(&socket) } else { 0 };
                let peer = receive_late(peer);

                let (sent, report) = send_reporting(&io, socket, 0, 16).await;

                assert!(matches!(sent, Ok(SpliceSent::All)), "{sent:?}");
                assert_eq!(peer.join().unwrap()[filled..], frame(&content, 0, 16));
                assert!(report.get().expect("reported").buffered);
                assert_eq!(pool.idle_pipes(), 0, "the prefix stayed in the pipe");
            }
        });
    }

    #[test]
    fn a_response_sent_from_a_buffer_does_not_keep_its_pipe() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (pool, reads) = (pool(1), reads(1024));
        // Readable, and cannot be spliced.
        let io = connection(&reads, &pool, Path::new("/proc/self/maps"));

        runtime.block_on(async {
            let (socket, peer) = socket_pair(4096);
            fill(&socket);
            let send = send_linked(&io, socket, 0, 16);
            futures::pin_mut!(send);
            assert!(waits(send.as_mut()).await, "the peer reads nothing");

            assert!(pool.acquire(1).unwrap().is_some(), "the pipe is held");

            let peer = receive_late(peer);
            send.await.unwrap();
            peer.join().unwrap();
        });
    }

    #[test]
    fn linked_splice_reports_a_file_that_fails_to_read() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, _) = pattern_file(10);
        let (pool, reads) = (pool(1), reads(1024));
        let io = connection(&reads, &pool, &path);
        // Fails with an error that a read into a buffer is not tried for.
        io.attach_file(std::fs::OpenOptions::new().write(true).open(&path).unwrap());

        runtime.block_on(async {
            let (socket, peer) = socket_pair(ROOMY);
            let (sent, report) = send_reporting(&io, socket, 0, 4).await;

            let error = unsent(sent);
            assert!(error.contains("linked file splice"), "{error}");
            assert!(received(peer).is_empty(), "frame bytes reached the socket");
            assert!(report.get().is_none(), "the file was not read");
            assert_eq!(pool.idle_pipes(), 0);
        });
        std::fs::remove_file(path).unwrap();
    }

    /// Read what `peer` gets until the other end is closed, on a thread that
    /// starts late, so that the sender has to wait for room.
    fn receive_late(peer: UnixStream) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            received(peer)
        })
    }

    #[test]
    fn linked_splice_into_a_full_socket_sends_the_frame_once_there_is_room() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = pattern_file(64 * 1024);
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let (socket, peer) = socket_pair(4096);
            let filled = fill(&socket);

            let peer = receive_late(peer);
            send_linked(&io, socket, 0, 64 * 1024).await.unwrap();

            let bytes = peer.join().unwrap();
            assert_eq!(bytes[filled..], frame(&content, 0, 64 * 1024));
            assert_eq!(pool.idle_pipes(), 1, "the drained pipe is kept");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_sends_the_rest_of_a_frame_the_socket_could_not_take() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let len = 1000 * 1024;
        let (path, content) = pattern_file(len);
        let (pool, reads) = (pool(1), reads(FRAME));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let (socket, peer) = socket_pair(4096);
            let peer = receive_late(peer);

            send_linked(&io, socket, 0, len).await.unwrap();

            assert_eq!(peer.join().unwrap(), frame(&content, 0, len));
            assert_eq!(pool.idle_pipes(), 1, "the drained pipe is kept");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_to_a_closed_socket_discards_the_pipe() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, _) = pattern_file(64 * 1024);
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let (socket, peer) = socket_pair(ROOMY);
            drop(peer);

            let (sent, report) = send_reporting(&io, socket, 0, 64 * 1024).await;

            let error = sent.unwrap_err().to_string();
            assert!(error.contains("socket splice"), "{error}");
            // The peer is gone, and the file is fine.
            assert!(!report.get().expect("reported").buffered);
            assert_eq!(pool.idle_pipes(), 0, "a pipe with bytes left is discarded");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn linked_splice_dropped_in_flight_releases_the_slot_and_discards_the_pipe() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = pattern_file(64 * 1024);
        let (pool, reads) = (pool(1), reads(1 << 20));
        let io = connection(&reads, &pool, &path);

        runtime.block_on(async {
            let (socket, _peer) = socket_pair(ROOMY);
            {
                let staged = io.link_local_file(&response(), 0, 64 * 1024).await;
                let progress = SendProgress::new();
                let staged = staged.unwrap().expect("linked");
                let send = staged.send(SharedFd::new(socket), &progress);
                // Submitted by the first poll, and dropped before it completes.
                assert!(futures::poll!(std::pin::pin!(send)).is_pending());
            }
            io.release_reads();
            assert_eq!(pool.idle_pipes(), 0);

            let (socket, peer) = socket_pair(ROOMY);
            send_linked(&io, socket, 0, 64 * 1024).await.unwrap();
            assert_eq!(received(peer), frame(&content, 0, 64 * 1024));
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_response_sent_from_a_buffer_reports_its_progress() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let bytes = vec![1; 1 << 20];

        runtime.block_on(async {
            let (socket, peer) = socket_pair(4096);
            let peer = receive_late(peer);
            let progress = SendProgress::new();

            let sent = send_all(&SharedFd::new(socket), &bytes, 0, &progress).await;

            // The peer started late, so the last bytes went long after the start.
            let (stalled, sending) = (progress.stalled_for(), progress.sending_for());
            sent.unwrap();
            assert!(stalled + Duration::from_millis(40) < sending, "{stalled:?}");
            assert_eq!(peer.join().unwrap(), bytes);
        });
    }
}
