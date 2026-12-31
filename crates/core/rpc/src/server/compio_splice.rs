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

use compio::driver::SharedFd;
use curvine_io::{IOError, IOResult};
use log::debug;
use std::cell::{OnceCell, RefCell};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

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

fn page_size() -> usize {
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

/// The pipes of one Compio shard. Each serves one response at a time.
pub(super) struct SplicePool {
    slots: Arc<Semaphore>,
    idle: RefCell<Vec<Pipe>>,
    max_idle_bytes: usize,
}

impl SplicePool {
    pub(super) fn new(max_pipes: usize, max_idle_bytes: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(max_pipes)),
            idle: RefCell::default(),
            max_idle_bytes,
        }
    }

    /// The pool of the calling shard thread. The first call on a thread sets
    /// its limits; a shard thread serves one server.
    pub(super) fn of_current_shard(max_pipes: usize, max_idle_bytes: usize) -> Rc<Self> {
        thread_local!(static SHARD: OnceCell<Rc<SplicePool>> = const { OnceCell::new() });
        SHARD.with(|shard| {
            shard
                .get_or_init(|| Rc::new(Self::new(max_pipes, max_idle_bytes)))
                .clone()
        })
    }

    /// An empty pipe of at least `capacity` bytes. Waits while all are in use.
    /// `None` if the kernel gives no such pipe.
    ///
    /// Takes the smallest idle pipe that is large enough, so that a small
    /// request does not leave a large one to grow another pipe.
    pub(super) async fn acquire(self: &Rc<Self>, capacity: usize) -> IOResult<Option<SpliceLease>> {
        let slot = self.slots.clone().acquire_owned().await;
        let slot = slot.map_err(|_| IOError::create("the splice pool is closed"))?;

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
        idle_bytes_per_shard, page_size, splice_capacity, SpliceLease, SplicePool,
        MAX_IDLE_BYTES_PER_SHARD, MAX_PIPE_BYTES,
    };
    use crate::server::compio_test_util::ring_runtime;
    use std::os::fd::AsRawFd;
    use std::rc::Rc;
    use std::time::Duration;

    fn descriptor(lease: &SpliceLease) -> i32 {
        lease.reader().as_raw_fd()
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
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let pool = Rc::new(SplicePool::new(1, MAX_IDLE_BYTES_PER_SHARD));
        let large = 64 * page_size() * 2;

        runtime.block_on(async {
            let mut lease = pool.acquire(page_size()).await.unwrap().unwrap();
            let first = descriptor(&lease);
            let second = compio::time::timeout(Duration::from_millis(50), pool.acquire(1)).await;
            assert!(second.is_err(), "the only pipe was lent twice");

            // Filled and drained, it is lent again, and grown.
            lease.writer();
            lease.drained();
            drop(lease);
            let mut lease = pool.acquire(large).await.unwrap().unwrap();
            assert_eq!(descriptor(&lease), first);
            assert!(lease.pipe().capacity >= large);

            // Left filled, it is not.
            lease.writer();
            drop(lease);
            assert!(pool.idle.borrow().is_empty());
            let lease = pool.acquire(1).await.unwrap().unwrap();
            drop(lease);
            assert_eq!(pool.idle.borrow().len(), 1);
        });
    }

    #[test]
    fn a_pipe_the_kernel_will_not_grow_is_kept() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let pool = Rc::new(SplicePool::new(1, MAX_IDLE_BYTES_PER_SHARD));

        runtime.block_on(async {
            // A new pipe is kept as well.
            assert!(pool.acquire(usize::MAX).await.unwrap().is_none());
            assert_eq!(pool.idle.borrow().len(), 1);

            // So is one that comes from the pool.
            assert!(pool.acquire(usize::MAX).await.unwrap().is_none());
            assert_eq!(pool.idle.borrow().len(), 1, "the pipe was closed");
        });
    }

    #[test]
    fn the_smallest_pipe_that_fits_is_taken() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let pool = Rc::new(SplicePool::new(2, MAX_IDLE_BYTES_PER_SHARD));
        let large = 64 * page_size() * 2;

        runtime.block_on(async {
            for large_returned_last in [true, false] {
                let small = pool.acquire(1).await.unwrap().unwrap();
                let big = pool.acquire(large).await.unwrap().unwrap();
                let (small_fd, big_fd) = (descriptor(&small), descriptor(&big));
                if large_returned_last {
                    drop(small);
                    drop(big);
                } else {
                    drop(big);
                    drop(small);
                }

                let lease = pool.acquire(1).await.unwrap().unwrap();
                assert_eq!(descriptor(&lease), small_fd);
                let other = pool.acquire(large).await.unwrap().unwrap();
                assert_eq!(descriptor(&other), big_fd);
            }
        });
    }

    #[test]
    fn idle_pipes_are_limited_by_their_total_capacity() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let large = 64 * page_size() * 2;
        let pool = Rc::new(SplicePool::new(4, 2 * large));

        runtime.block_on(async {
            // The pipes in use are not limited.
            let mut burst = Vec::new();
            for _ in 0..4 {
                burst.push(pool.acquire(large).await.unwrap().unwrap());
            }
            drop(burst);
            assert_eq!(pool.idle.borrow().len(), 2);

            // All of them can be lent again.
            let mut burst = Vec::new();
            for _ in 0..4 {
                burst.push(pool.acquire(1).await.unwrap().unwrap());
            }
            assert!(pool.idle.borrow().is_empty());
            drop(burst);
            // Two large pipes and two new ones, which are smaller.
            let idle: usize = pool.idle.borrow().iter().map(|pipe| pipe.capacity).sum();
            assert!(idle <= 2 * large, "{idle}");
        });
    }

    #[test]
    fn the_shards_share_the_idle_pipe_capacity() {
        const MB: usize = 1024 * 1024;
        let limits = [1, 4, 8, 16].map(idle_bytes_per_shard);
        assert_eq!(limits, [8 * MB, 8 * MB, 4 * MB, 2 * MB]);
    }
}
