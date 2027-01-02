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

//! Types of the `MessageHandler` hooks that run on a Compio shard.

use super::compio_admission::ReadAdmission;
use super::compio_file::CompioLocalFile;
use super::compio_splice::{
    can_fall_back, splice_capacity, splice_prefix, CompioSpliceResponse, LinkedRange, SpliceLease,
    SplicePool,
};
use crate::message::Message;
use crate::server::io_metrics::{ShardMetrics, StageTimer};
use bytes::BytesMut;
use curvine_io::{IOError, IOResult};
use curvine_metrics::Gauge;
use std::cell::{Cell, RefCell};
use std::fs::File;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;

/// What `MessageHandler::compio_handle` did with a request.
pub enum CompioDispatch {
    /// Served on the shard. The shard writes this response, unless it is empty.
    Handled(Message),
    /// Served on the shard with a response staged by
    /// [`CompioConnectionIo::splice_local_file`], which the shard sends.
    Splice(CompioSpliceResponse),
    /// Not taken. The request, unchanged, goes to `handle` or `async_handle` on
    /// the Tokio runtime, and its response comes back to the shard to be written.
    /// A service avoids this hand-off by leaving connections that send such
    /// requests on Tokio, with `HandlerService::compio_accepts`.
    Forward(Message),
}

/// A handler's access to the shard's I/O for one connection.
///
/// It is created on the connection's shard and cannot leave that thread. It
/// holds at most one local file, the one the connection is reading.
pub struct CompioConnectionIo {
    file: RefCell<Option<CompioLocalFile>>,
    reads: Rc<ReadAdmission>,
    /// Byte budget of the read buffers in the response being built.
    held: RefCell<Vec<HeldBytes>>,
    read_time: Cell<Duration>,
    /// The shard's pipes, when splice is enabled.
    splice: Option<Rc<SplicePool>>,
    linked_splice: bool,
    metrics: Option<ShardMetrics>,
}

impl CompioConnectionIo {
    pub(super) fn new(reads: Rc<ReadAdmission>) -> Self {
        Self {
            file: RefCell::new(None),
            reads,
            held: RefCell::default(),
            read_time: Cell::new(Duration::ZERO),
            splice: None,
            linked_splice: false,
            metrics: None,
        }
    }

    pub(super) fn with_splice(mut self, pool: Option<Rc<SplicePool>>) -> Self {
        self.splice = pool;
        self
    }

    pub(super) fn with_linked_splice(mut self, linked: bool) -> Self {
        self.linked_splice = linked;
        self
    }

    pub(super) fn with_metrics(mut self, metrics: Option<ShardMetrics>) -> Self {
        if let Some(metrics) = &metrics {
            metrics.connections.inc();
        }
        self.metrics = metrics;
        self
    }

    /// Make `file` the one [`Self::read_local_file`] reads, replacing any other.
    pub fn attach_file(&self, file: File) {
        self.file.replace(Some(CompioLocalFile::new(file)));
    }

    /// Release the attached file. A read in flight keeps it open until it ends.
    pub fn clear_file(&self) {
        self.file.take();
    }

    /// Read exactly `len` bytes of the attached file, starting at `offset`, on
    /// this shard's ring. The file's cursor is neither used nor moved. Fails
    /// without an attached file, or if the file ends first.
    ///
    /// Waits for the shard's limits. `response_len` is what the response will
    /// hold, for a caller that pads the bytes read; the larger of the two counts
    /// against the byte budget until the response is sent, and the buffer has
    /// room for it, so padding does not allocate again. With a `len` of zero the
    /// file is not read: the buffer is empty, and only the byte budget is waited
    /// for. Call it once for a request: connections that each hold some budget
    /// and wait for more could wait forever.
    pub async fn read_local_file(
        &self,
        offset: u64,
        len: usize,
        response_len: usize,
    ) -> IOResult<BytesMut> {
        let file = self.file.borrow().clone();
        let file = file.ok_or_else(|| IOError::create("no file is attached to the connection"))?;

        let metrics = self.metrics.as_ref();
        let waiting = StageTimer::start(metrics.map(|metrics| &metrics.admission));
        let bytes = self.take_bytes(len.max(response_len)).await?;
        // Before the bytes are stored, so a read given up here returns them.
        let _operation = match len {
            0 => None,
            _ => Some(self.reads.operation().await?),
        };
        drop(waiting);

        self.hold(bytes);
        if len == 0 {
            // The caller has the bytes already, or pads the whole response.
            self.read_time.set(Duration::ZERO);
            return Ok(BytesMut::new());
        }
        let _in_flight = metrics.map(|metrics| InFlight::new(&metrics.read_ops));
        let _reading = StageTimer::start(metrics.map(|metrics| &metrics.io));
        let started = Instant::now();
        let data = file.read_exact(offset, len, response_len).await;
        self.read_time.set(started.elapsed());
        data
    }

    /// Whether [`Self::splice_local_file`] can serve a read.
    pub fn splice_enabled(&self) -> bool {
        self.splice.is_some()
    }

    /// Whether spliced reads are to use [`Self::link_local_file`].
    pub fn linked_splice_enabled(&self) -> bool {
        self.splice.is_some() && self.linked_splice
    }

    /// Stage `response`, followed by `len` bytes of the attached file from
    /// `offset`, in a pipe, so that they are sent without a copy through user
    /// space. `response` must carry no data.
    ///
    /// `None` if this read cannot be spliced: splice is not enabled, no pipe is
    /// free or can hold it, or the file does not support it. Nothing has been
    /// sent or is held then, and [`Self::read_local_file`] can serve it.
    ///
    /// Does not wait for a pipe, but waits for the shard's limits, as
    /// [`Self::read_local_file`] does. Call it once for a request: a second call
    /// could wait forever for what the first result holds.
    pub async fn splice_local_file(
        &self,
        response: &Message,
        offset: u64,
        len: usize,
    ) -> IOResult<Option<CompioSpliceResponse>> {
        let Some(splice) = self.admit_splice(response, offset, len).await? else {
            return Ok(None);
        };
        let Admitted {
            file,
            prefix,
            pipe,
            bytes,
            operation: _operation,
        } = splice;

        let metrics = self.metrics.as_ref();

        let _in_flight = metrics.map(|metrics| InFlight::new(&metrics.read_ops));
        let _reading = StageTimer::start(metrics.map(|metrics| &metrics.io));
        let started = Instant::now();
        let staged = CompioSpliceResponse::stage(pipe, &prefix, &file, offset, len).await;
        self.read_time.set(started.elapsed());
        match staged {
            Ok(staged) => {
                self.hold(bytes);
                Ok(Some(staged))
            }
            Err(error) if can_fall_back(&error) => Ok(None),
            Err(error) => Err(IOError::with_msg(error, "Compio file splice")),
        }
    }

    /// [`Self::splice_local_file`] that reads the file while the response is
    /// sent: the splice into the pipe and the splice to the socket are submitted
    /// to the ring as one linked pair.
    ///
    /// `None` if splice is not enabled, or no pipe is free or can hold the read.
    /// A file that does not support splice is read into a buffer while the
    /// response is sent. The file is read during the send, so only that finds
    /// out that it cannot be read. The client gets an error response then, and
    /// `MessageHandler::compio_abort_pending` is called. The connection closes
    /// only if that fails, or the send does. Call it once for a request, as
    /// [`Self::splice_local_file`].
    pub async fn link_local_file(
        &self,
        response: &Message,
        offset: u64,
        len: usize,
    ) -> IOResult<Option<CompioSpliceResponse>> {
        let Some(splice) = self.admit_splice(response, offset, len).await? else {
            return Ok(None);
        };
        let range = LinkedRange {
            file: splice.file,
            offset,
            len,
            operation: splice.operation,
            io_time: self.metrics.as_ref().map(|metrics| metrics.io.clone()),
            in_flight: self
                .metrics
                .as_ref()
                .map(|metrics| InFlight::new(&metrics.read_ops)),
        };
        let staged = CompioSpliceResponse::stage_linked(splice.pipe, splice.prefix, range)
            .map_err(|error| IOError::with_msg(error, "Compio linked splice prefix"))?;
        self.hold(splice.bytes);
        self.read_time.set(Duration::ZERO);
        Ok(Some(staged))
    }

    /// Wait for what a splice of `len` bytes needs. `None` if this read cannot
    /// be spliced, and nothing is held then.
    async fn admit_splice(
        &self,
        response: &Message,
        offset: u64,
        len: usize,
    ) -> IOResult<Option<Admitted>> {
        let Some(pool) = self.splice.as_ref().filter(|_| len > 0) else {
            return Ok(None);
        };
        let file = self.file.borrow().clone();
        let file = file.ok_or_else(|| IOError::create("no file is attached to the connection"))?;
        let Some(prefix) = splice_prefix(response, len, pool.max_frame_size())? else {
            return Ok(None);
        };
        let Some(capacity) = splice_capacity(prefix.len(), offset, len) else {
            return Ok(None);
        };

        let metrics = self.metrics.as_ref();
        let _waiting = StageTimer::start(metrics.map(|metrics| &metrics.admission));
        let Some(pipe) = pool.acquire(capacity)? else {
            return Ok(None);
        };
        let bytes = self.take_bytes(len).await?;
        let operation = self.reads.operation().await?;
        Ok(Some(Admitted {
            file,
            prefix,
            pipe,
            bytes,
            operation,
        }))
    }

    /// Wait for `len` bytes of the shard's budget.
    async fn take_bytes(&self, len: usize) -> IOResult<HeldBytes> {
        let permit = self.reads.bytes(len).await?;
        let gauge = self.metrics.as_ref().map(|metrics| &metrics.read_bytes);
        Ok(HeldBytes::new(permit, gauge))
    }

    /// Keep `bytes` until the response is sent.
    fn hold(&self, bytes: HeldBytes) {
        self.held.borrow_mut().push(bytes);
    }

    /// How long the last read or splice spent on the file, without its wait for
    /// the shard's limits. Zero for a linked response, which reads the file only
    /// while it is sent: [`CompioSpliceResponse::file_report`] has its time.
    pub fn last_read_time(&self) -> Duration {
        self.read_time.get()
    }

    /// Whether the response being sent keeps other reads of the shard waiting.
    pub(super) fn holds_up_reads(&self) -> bool {
        !self.held.borrow().is_empty() && self.reads.is_waited_for()
    }

    /// Return the byte budget, once the response is sent or given up.
    pub(super) fn release_reads(&self) {
        self.held.borrow_mut().clear();
    }
}

impl Drop for CompioConnectionIo {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics.connections.dec();
        }
    }
}

/// Part of the shard's byte budget, counted in a gauge for as long as it is held.
struct HeldBytes {
    permit: OwnedSemaphorePermit,
    gauge: Option<Gauge>,
}

impl HeldBytes {
    fn new(permit: OwnedSemaphorePermit, gauge: Option<&Gauge>) -> Self {
        if let Some(gauge) = gauge {
            gauge.add(permit.num_permits() as i64);
        }
        let gauge = gauge.cloned();
        Self { permit, gauge }
    }
}

impl Drop for HeldBytes {
    fn drop(&mut self) {
        if let Some(gauge) = &self.gauge {
            gauge.sub(self.permit.num_permits() as i64);
        }
    }
}

/// What a splice holds before it moves any file bytes.
struct Admitted {
    file: CompioLocalFile,
    prefix: BytesMut,
    pipe: SpliceLease,
    bytes: HeldBytes,
    operation: OwnedSemaphorePermit,
}

/// Counts a read in a gauge until it ends or is dropped.
pub(super) struct InFlight(Gauge);

impl InFlight {
    fn new(gauge: &Gauge) -> Self {
        gauge.inc();
        Self(gauge.clone())
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.dec();
    }
}

#[cfg(test)]
mod tests {
    use super::CompioConnectionIo;
    use crate::server::compio_admission::ReadAdmission;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use crate::server::io_metrics::ShardMetrics;
    use std::fs::File;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    #[test]
    fn attaching_replaces_the_file_and_clearing_releases_it() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let first = temp_file(b"first");
        let second = temp_file(b"other");
        let io = CompioConnectionIo::new(Rc::new(ReadAdmission::new(1, 1024)));

        runtime.block_on(async {
            for path in [&first, &second] {
                io.attach_file(File::open(path).unwrap());
                let data = io.read_local_file(0, 5, 5).await.unwrap();
                assert_eq!(&data[..], &std::fs::read(path).unwrap()[..]);
            }
            io.clear_file();
            let error = io.read_local_file(0, 5, 5).await.unwrap_err();
            assert!(error.to_string().contains("no file is attached"), "{error}");
        });

        std::fs::remove_file(first).unwrap();
        std::fs::remove_file(second).unwrap();
    }

    #[test]
    fn a_read_waiting_for_an_operation_is_counted_in_the_read_bytes() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"first");
        let reads = Rc::new(ReadAdmission::new(1, 1024));
        // A shard index that no other test reports for.
        let metrics = ShardMetrics::new(true, 1000).unwrap();
        let io = CompioConnectionIo::new(reads.clone()).with_metrics(Some(metrics.clone()));
        io.attach_file(File::open(&path).unwrap());

        runtime.block_on(async {
            let in_flight = reads.operation().await.unwrap();
            let mut given_up = Box::pin(io.read_local_file(0, 5, 100));
            assert!(futures::poll!(given_up.as_mut()).is_pending());
            assert_eq!(metrics.read_bytes.get(), 100);
            drop(given_up);
            assert_eq!(metrics.read_bytes.get(), 0);

            drop(in_flight);
            io.read_local_file(0, 5, 100).await.unwrap();
            // Until the response is sent, or its connection is gone.
            assert_eq!(metrics.read_bytes.get(), 100);
            io.release_reads();
            assert_eq!(metrics.read_bytes.get(), 0);
            io.read_local_file(0, 5, 5).await.unwrap();
            assert_eq!(metrics.read_bytes.get(), 5);
            drop(io);
            assert_eq!(metrics.read_bytes.get(), 0);
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn the_read_buffer_has_room_for_the_padded_response() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let path = temp_file(b"first");
        let io = CompioConnectionIo::new(Rc::new(ReadAdmission::new(1, 1024)));
        io.attach_file(File::open(&path).unwrap());

        runtime.block_on(async {
            let data = io.read_local_file(0, 5, 100).await.unwrap();
            assert_eq!(&data[..], b"first");
            assert!(data.capacity() >= 100, "{}", data.capacity());
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_response_without_file_bytes_takes_only_the_byte_budget() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        const WAIT: Duration = Duration::from_millis(200);
        let path = temp_file(b"first");
        let reads = Rc::new(ReadAdmission::new(1, 100));
        let io = CompioConnectionIo::new(reads.clone());
        io.attach_file(File::open(&path).unwrap());

        runtime.block_on(async {
            io.read_local_file(0, 5, 5).await.unwrap();
            io.release_reads();

            // Every read slot is taken, as on a slow disk.
            let _slot = reads.operation().await.unwrap();
            let read = compio::time::timeout(WAIT, io.read_local_file(0, 0, 100));
            let data = read.await.expect("waited for a read slot").unwrap();
            assert_eq!((data.len(), data.capacity()), (0, 0));
            assert_eq!(io.last_read_time(), Duration::ZERO);

            // The response still counts until it is sent.
            assert!(compio::time::timeout(WAIT, reads.bytes(1)).await.is_err());
            io.release_reads();
            let _all = reads.bytes(100).await.unwrap();
        });
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn bytes_read_beyond_the_response_count_against_the_budget() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        const WAIT: Duration = Duration::from_millis(200);
        let path = temp_file(b"first");
        let reads = Rc::new(ReadAdmission::new(2, 5));
        let holder = CompioConnectionIo::new(reads.clone());
        let waiter = CompioConnectionIo::new(reads);
        holder.attach_file(File::open(&path).unwrap());
        waiter.attach_file(File::open(&path).unwrap());

        runtime.block_on(async {
            // As for a verified read: whole chunks are loaded, part of them sent.
            holder.read_local_file(0, 5, 1).await.unwrap();
            let release = async {
                compio::time::sleep(WAIT).await;
                holder.release_reads();
            };
            let started = Instant::now();
            // Timed here: the join also waits for the release.
            let read = async {
                let data = waiter.read_local_file(0, 1, 1).await;
                (data, started.elapsed())
            };
            let ((data, waited), ()) = futures::join!(read, release);

            data.unwrap();
            assert!(waited >= WAIT, "did not wait");
        });

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn the_wait_for_the_limits_is_not_counted_as_read_time() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        const WAIT: Duration = Duration::from_millis(200);
        let path = temp_file(b"first");
        let reads = Rc::new(ReadAdmission::new(1, 5));
        let holder = CompioConnectionIo::new(reads.clone());
        let waiter = CompioConnectionIo::new(reads);
        holder.attach_file(File::open(&path).unwrap());
        waiter.attach_file(File::open(&path).unwrap());

        runtime.block_on(async {
            // Takes the whole byte budget until it is released.
            holder.read_local_file(0, 5, 5).await.unwrap();
            let release = async {
                compio::time::sleep(WAIT).await;
                holder.release_reads();
            };
            let started = Instant::now();
            // Timed here: the join also waits for the release.
            let read = async {
                let data = waiter.read_local_file(0, 5, 5).await;
                (data, started.elapsed())
            };
            let ((data, waited), ()) = futures::join!(read, release);

            assert_eq!(&data.unwrap()[..], b"first");
            assert!(waited >= WAIT, "did not wait");
            assert!(waiter.last_read_time() < WAIT);
        });

        std::fs::remove_file(path).unwrap();
    }
}
