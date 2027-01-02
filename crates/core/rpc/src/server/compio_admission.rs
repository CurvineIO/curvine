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

//! Limits that the connections of one Compio shard share for their file reads.

use curvine_io::{IOError, IOResult};
use std::cell::{Cell, OnceCell};
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Reads in flight and bytes held by read buffers. Waiters are served in order,
/// and a waiter that is dropped takes nothing.
pub(super) struct ReadAdmission {
    operations: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    max_bytes: usize,
    /// Reads waiting for bytes.
    waiting: Cell<usize>,
}

impl ReadAdmission {
    pub(super) fn new(max_operations: usize, max_bytes: usize) -> Self {
        Self {
            operations: Arc::new(Semaphore::new(max_operations)),
            bytes: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
            waiting: Cell::new(0),
        }
    }

    /// The limits of the calling shard thread. The first call on a thread sets
    /// them; a shard thread serves one server.
    pub(super) fn of_current_shard(max_operations: usize, max_bytes: usize) -> Rc<Self> {
        thread_local!(static SHARD: OnceCell<Rc<ReadAdmission>> = const { OnceCell::new() });
        SHARD.with(|shard| {
            let new = || Rc::new(Self::new(max_operations, max_bytes));
            shard.get_or_init(new).clone()
        })
    }

    /// Reserve `len` bytes, until the permit is dropped.
    pub(super) async fn bytes(&self, len: usize) -> IOResult<OwnedSemaphorePermit> {
        let permits = u32::try_from(len)
            .ok()
            .filter(|_| len <= self.max_bytes)
            .ok_or_else(|| {
                IOError::create(format!(
                    "a read of {len} bytes is over the shard's budget of {} bytes",
                    self.max_bytes
                ))
            })?;
        let _waiting = Waiting::new(&self.waiting);
        let permit = self.bytes.clone().acquire_many_owned(permits).await;
        permit.map_err(|_| IOError::create("read admission is closed"))
    }

    /// Whether a read is waiting for bytes that unsent responses hold.
    pub(super) fn is_waited_for(&self) -> bool {
        self.waiting.get() > 0
    }

    /// Take one of the in-flight reads.
    pub(super) async fn operation(&self) -> IOResult<OwnedSemaphorePermit> {
        let permit = self.operations.clone().acquire_owned().await;
        permit.map_err(|_| IOError::create("read admission is closed"))
    }
}

/// Counts a read as waiting until it is admitted or dropped.
struct Waiting<'a>(&'a Cell<usize>);

impl<'a> Waiting<'a> {
    fn new(count: &'a Cell<usize>) -> Self {
        count.set(count.get() + 1);
        Self(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

#[cfg(test)]
mod tests {
    use super::ReadAdmission;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use crate::server::CompioConnectionIo;
    use std::fs::File;
    use std::future::Future;
    use std::rc::Rc;
    use std::time::Duration;

    /// Whether `future` is still waiting after a while. It is dropped then.
    async fn waits<T>(future: impl Future<Output = T>) -> bool {
        compio::time::timeout(Duration::from_millis(50), future)
            .await
            .is_err()
    }

    fn connection(reads: &Rc<ReadAdmission>, path: &std::path::Path) -> CompioConnectionIo {
        let io = CompioConnectionIo::new(reads.clone());
        io.attach_file(File::open(path).unwrap());
        io
    }

    #[test]
    fn a_read_waits_for_the_bytes_of_unsent_responses() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let reads = Rc::new(ReadAdmission::new(4, 8));
            let (first, second) = (connection(&reads, &path), connection(&reads, &path));
            assert_eq!(
                &first.read_local_file(0, 6, 6).await.unwrap()[..],
                b"012345"
            );

            // What the response holds counts, also beyond the bytes of the file.
            let waiting = async {
                let waits = waits(second.read_local_file(0, 1, 3)).await;
                (waits, reads.is_waited_for())
            };
            let during = async {
                compio::time::sleep(Duration::from_millis(10)).await;
                reads.is_waited_for()
            };
            // An abandoned wait no longer counts.
            assert_eq!(futures::join!(waiting, during), ((true, false), true));
            assert_eq!(&second.read_local_file(0, 2, 2).await.unwrap()[..], b"01");

            second.release_reads();
            assert!(waits(second.read_local_file(0, 8, 8)).await);
            first.release_reads();
            // The abandoned waits took nothing.
            assert_eq!(second.read_local_file(0, 8, 8).await.unwrap().len(), 8);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_waits_for_a_free_operation() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let reads = Rc::new(ReadAdmission::new(1, 4));
            let io = connection(&reads, &path);
            let in_flight = reads.operation().await.unwrap();
            assert!(waits(io.read_local_file(0, 4, 4)).await);
            // The abandoned read gave back its bytes, which are the whole budget.
            assert!(!waits(reads.bytes(4)).await);
            drop(in_flight);
            assert_eq!(&io.read_local_file(0, 4, 4).await.unwrap()[..], b"0123");
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_read_over_the_budget_is_refused() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"0123456789");
        runtime.block_on(async {
            let io = connection(&Rc::new(ReadAdmission::new(1, 4)), &path);
            let error = io.read_local_file(0, 5, 5).await.unwrap_err();
            assert!(error.to_string().contains("over the shard's budget"));
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn each_shard_thread_has_its_own_limits() {
        let of_this_thread = || ReadAdmission::of_current_shard(1, 1);
        assert!(Rc::ptr_eq(&of_this_thread(), &of_this_thread()));
        let here = Rc::as_ptr(&of_this_thread()) as usize;
        let there = std::thread::spawn(move || {
            let there = of_this_thread();
            Rc::as_ptr(&there) as usize != here
        });
        assert!(there.join().unwrap());
    }
}
