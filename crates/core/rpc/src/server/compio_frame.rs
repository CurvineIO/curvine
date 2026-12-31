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

//! RPC framing over Compio's owned-buffer I/O.
//!
//! The wire format and the receive rules are those of `RpcFrame`: heartbeats
//! are consumed here, and every other decoded message is stamped with its
//! receipt time.

use crate::message::{Message, HEAD_SIZE, MAX_FRAME_SIZE, PROTOCOL_USIZE};
use bytes::BytesMut;
use compio::buf::{BufResult, IntoInner, IoBuf, IoVectoredBuf};
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use curvine_io::{DataSlice, IOError, IOResult};
use std::cell::Cell;
use std::io::ErrorKind;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReceiveTimeoutKind {
    Idle,
    PartialFrame,
}

#[derive(Clone, Copy)]
enum ReceiveState {
    Waiting(Instant),
    Reading(Instant),
    Handling,
}

/// Per-connection receive progress shared by the reader and its watchdog.
///
/// The state is shard-local. It lets the watchdog tell an idle connection from
/// a partially received frame without cancelling the read future: cancelling a
/// completion read after it consumed bytes would desynchronize the stream, so
/// an expired connection is shut down instead.
#[derive(Clone)]
pub(super) struct CompioReadProgress {
    state: Rc<Cell<ReceiveState>>,
    expired: Rc<Cell<bool>>,
}

impl CompioReadProgress {
    pub(super) fn new() -> Self {
        Self {
            state: Rc::new(Cell::new(ReceiveState::Waiting(Instant::now()))),
            expired: Rc::new(Cell::new(false)),
        }
    }

    /// Record received bytes. The partial-frame deadline starts with the first
    /// byte of a frame and covers the whole frame.
    fn received(&self, timeout: Duration, close_idle: bool) {
        let now = Instant::now();
        match self.state.get() {
            ReceiveState::Waiting(since) => {
                if close_idle && now.duration_since(since) >= timeout {
                    self.expired.set(true);
                }
                self.state.set(ReceiveState::Reading(now));
            }
            ReceiveState::Reading(since) if now.duration_since(since) >= timeout => {
                self.expired.set(true);
            }
            ReceiveState::Reading(_) | ReceiveState::Handling => {}
        }
    }

    /// Waiting for a request or part way through one, so nothing is being sent.
    pub(super) fn is_receiving(&self) -> bool {
        !matches!(self.state.get(), ReceiveState::Handling)
    }

    fn handling(&self) {
        self.state.set(ReceiveState::Handling);
    }

    fn next_frame(&self) {
        self.state.set(ReceiveState::Waiting(Instant::now()));
    }

    pub(super) fn expire(&self) {
        self.expired.set(true);
    }

    pub(super) fn is_expired(&self) -> bool {
        self.expired.get()
    }

    /// When the current idle wait or partial frame runs out of time.
    pub(super) fn deadline(&self, timeout: Duration, close_idle: bool) -> Option<Instant> {
        match self.state.get() {
            ReceiveState::Waiting(since) if close_idle => since.checked_add(timeout),
            ReceiveState::Reading(since) => since.checked_add(timeout),
            ReceiveState::Waiting(_) | ReceiveState::Handling => None,
        }
    }

    /// The deadline that has passed, if any. A request being handled has none.
    pub(super) fn timeout_kind(
        &self,
        timeout: Duration,
        close_idle: bool,
    ) -> Option<ReceiveTimeoutKind> {
        let now = Instant::now();
        match self.state.get() {
            ReceiveState::Waiting(since) if close_idle && now.duration_since(since) >= timeout => {
                Some(ReceiveTimeoutKind::Idle)
            }
            ReceiveState::Reading(since) if now.duration_since(since) >= timeout => {
                Some(ReceiveTimeoutKind::PartialFrame)
            }
            ReceiveState::Waiting(_) | ReceiveState::Reading(_) | ReceiveState::Handling => None,
        }
    }
}

/// How far one response has been sent.
pub(super) struct SendProgress {
    started: Cell<Instant>,
    last: Cell<Instant>,
    /// The peer has nothing to take yet.
    reading_file: Cell<bool>,
}

impl SendProgress {
    pub(super) fn new() -> Self {
        let started = Instant::now();
        Self {
            started: Cell::new(started),
            last: Cell::new(started),
            reading_file: Cell::new(false),
        }
    }

    /// The send reads the file first. That is not the peer's time, so none
    /// counts until [`Self::file_read`].
    pub(super) fn reading_file(&self) {
        self.reading_file.set(true);
    }

    /// The peer's time starts now.
    pub(super) fn file_read(&self) {
        self.reading_file.set(false);
        self.started.set(Instant::now());
        self.last.set(self.started.get());
    }

    /// The socket has taken some bytes.
    pub(super) fn sent(&self) {
        self.last.set(Instant::now());
    }

    /// Since the socket last took bytes, or since the start.
    pub(super) fn stalled_for(&self) -> Duration {
        self.since(&self.last)
    }

    pub(super) fn sending_for(&self) -> Duration {
        self.since(&self.started)
    }

    fn since(&self, start: &Cell<Instant>) -> Duration {
        if self.reading_file.get() {
            return Duration::ZERO;
        }
        start.get().elapsed()
    }
}

/// One encoded response, owned for the whole vectored write.
///
/// The protocol prefix has a fixed size and stays inline, so no allocation is
/// made per response. The message owns header and payload until the write
/// completes.
struct CompioWriteBuffer {
    protocol: [u8; PROTOCOL_USIZE],
    message: Message,
}

impl IoVectoredBuf for CompioWriteBuffer {
    #[allow(refining_impl_trait)]
    fn iter_slice(&self) -> impl Iterator<Item = &[u8]> + '_ {
        let header = self.message.header_bytes().unwrap_or_default();
        let payload = self.message.data.as_slice();
        std::iter::once(self.protocol.as_slice())
            .chain((!header.is_empty()).then_some(header))
            .chain((!payload.is_empty()).then_some(payload))
    }
}

impl CompioWriteBuffer {
    fn into_reusable_buffer(self) -> Option<BytesMut> {
        match self.message.data {
            DataSlice::Buffer(buffer) => Some(buffer),
            _ => None,
        }
    }
}

/// `write_vectored_all` that also serves a peer that has shut its sending side
/// down. io_uring then fails a vectored send with `EAGAIN` once the send buffer
/// is full, while a plain send still waits for room.
async fn write_buffers<W: AsyncWrite>(
    writer: &mut W,
    mut buffers: CompioWriteBuffer,
    progress: &SendProgress,
) -> BufResult<(), CompioWriteBuffer> {
    let total = buffers.total_len();
    let mut written = 0;
    let mut vectored = true;
    while written < total {
        let result = if vectored {
            let BufResult(result, slice) = writer.write_vectored(buffers.slice(written)).await;
            buffers = slice.into_inner();
            result
        } else {
            let BufResult(result, unsent) = writer.write(Unsent { buffers, written }).await;
            buffers = unsent.buffers;
            result
        };
        match result {
            Ok(0) => return BufResult(Err(ErrorKind::WriteZero.into()), buffers),
            Ok(len) => {
                written += len;
                progress.sent();
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock && vectored => vectored = false,
            Err(error) => return BufResult(Err(error), buffers),
        }
    }
    BufResult(Ok(()), buffers)
}

/// The unsent rest of the segment at offset `written`, for a plain write.
struct Unsent {
    buffers: CompioWriteBuffer,
    written: usize,
}

impl IoBuf for Unsent {
    fn as_init(&self) -> &[u8] {
        let mut skip = self.written;
        for segment in self.buffers.iter_slice() {
            if skip < segment.len() {
                return &segment[skip..];
            }
            skip -= segment.len();
        }
        &[]
    }
}

/// RPC framing for one Compio TCP connection.
///
/// Responses must own their payload in memory. A file-backed payload is rejected
/// rather than read with blocking I/O on the shard thread, and a `MemSlice`
/// because it does not keep its memory alive until the write completes.
pub(super) struct CompioRpcFrame {
    max_frame_size: usize,
}

impl CompioRpcFrame {
    pub(super) fn new(max_frame_size: usize) -> IOResult<Self> {
        if max_frame_size < PROTOCOL_USIZE {
            return Err(IOError::create(
                "Compio RPC maximum frame is smaller than the protocol prefix",
            ));
        }
        Ok(Self {
            max_frame_size: max_frame_size.min(MAX_FRAME_SIZE as usize),
        })
    }

    /// Read the next non-heartbeat message. `None` is a clean EOF between frames,
    /// or a connection that a heartbeat showed to be idle for too long.
    ///
    /// A message is returned even if its deadline passed while it was being
    /// received. Callers must check [`CompioReadProgress::is_expired`] before
    /// handling it, and discard the connection if it is set.
    ///
    /// EOF inside a frame is an error. After an error, or if this future is
    /// dropped before it completes, the stream must be discarded.
    pub(super) async fn read<R: AsyncRead>(
        &self,
        reader: &mut R,
        progress: &CompioReadProgress,
        timeout: Duration,
        close_idle: bool,
    ) -> IOResult<Option<Message>> {
        progress.next_frame();
        let waiting = progress.state.get();
        loop {
            let Some(mut message) = self
                .read_frame(reader, progress, timeout, close_idle)
                .await?
            else {
                return Ok(None);
            };
            if message.is_heartbeat() {
                // As on the Tokio path, a heartbeat does not extend the idle deadline.
                progress.state.set(waiting);
                // That deadline can have passed while the heartbeat was read,
                // and the watchdog then sleeps past it.
                if progress.is_expired() || progress.timeout_kind(timeout, close_idle).is_some() {
                    progress.expire();
                    return Ok(None);
                }
                continue;
            }
            progress.handling();
            message.set_time();
            return Ok(Some(message));
        }
    }

    async fn read_frame<R: AsyncRead>(
        &self,
        reader: &mut R,
        progress: &CompioReadProgress,
        timeout: Duration,
        close_idle: bool,
    ) -> IOResult<Option<Message>> {
        let mut section = SectionReader {
            reader,
            progress,
            timeout,
            close_idle,
        };

        let Some(mut protocol) = section
            .read_or_eof(PROTOCOL_USIZE, "Compio read RPC protocol")
            .await?
        else {
            return Ok(None);
        };
        let (decoded, header_size, data_size) = Message::decode_protocol(&mut protocol)?;
        let (header_size, data_size) = (header_size as usize, data_size as usize);
        self.check_frame_size(HEAD_SIZE as usize + header_size + data_size)?;

        let header = match header_size {
            0 => None,
            len => Some(section.read_exact(len, "Compio read RPC header").await?),
        };
        let data = match data_size {
            0 => DataSlice::Empty,
            len => DataSlice::Buffer(section.read_exact(len, "Compio read RPC payload").await?),
        };
        Ok(Some(Message::new(decoded, header, data)))
    }

    /// Write one response. The payload buffer is returned for reuse when it is
    /// an owned `BytesMut`. After a write error the stream must be discarded.
    pub(super) async fn write<W: AsyncWrite>(
        &self,
        writer: &mut W,
        message: Message,
        progress: &SendProgress,
    ) -> (IOResult<()>, Option<BytesMut>) {
        let buffers = match self.write_buffer(message) {
            Ok(buffers) => buffers,
            Err(error) => return (Err(error), None),
        };
        let BufResult(result, buffers) = write_buffers(writer, buffers, progress).await;
        (
            result.map_err(|error| IOError::with_msg(error, "Compio write RPC frame")),
            buffers.into_reusable_buffer(),
        )
    }

    fn write_buffer(&self, message: Message) -> IOResult<CompioWriteBuffer> {
        match message.data {
            DataSlice::IOSlice(_) => {
                return Err(IOError::create(
                    "Compio RPC framing does not support file-backed payloads",
                ));
            }
            DataSlice::MemSlice(_) => {
                return Err(IOError::create(
                    "Compio RPC framing does not support payloads that borrow their memory",
                ));
            }
            DataSlice::Empty | DataSlice::Buffer(_) | DataSlice::Bytes(_) => {}
        }
        self.check_frame_size(HEAD_SIZE as usize + message.header_len() + message.data_len())?;

        let mut protocol = [0; PROTOCOL_USIZE];
        message.encode_protocol(protocol.as_mut_slice());
        Ok(CompioWriteBuffer { protocol, message })
    }

    /// `declared_size` is the value of the frame's leading length field.
    fn check_frame_size(&self, declared_size: usize) -> IOResult<()> {
        if declared_size > self.max_frame_size {
            return Err(IOError::create(format!(
                "Compio RPC frame {declared_size} exceeds maximum {}",
                self.max_frame_size
            )));
        }
        Ok(())
    }
}

struct SectionReader<'a, R> {
    reader: &'a mut R,
    progress: &'a CompioReadProgress,
    timeout: Duration,
    close_idle: bool,
}

impl<R: AsyncRead> SectionReader<'_, R> {
    async fn read_exact(&mut self, len: usize, operation: &'static str) -> IOResult<BytesMut> {
        match self.read_or_eof(len, operation).await? {
            Some(buffer) => Ok(buffer),
            None => Err(unexpected_eof(len, 0, operation)),
        }
    }

    /// Read exactly `len` bytes. `None` means EOF before the first byte.
    async fn read_or_eof(
        &mut self,
        len: usize,
        operation: &'static str,
    ) -> IOResult<Option<BytesMut>> {
        let mut buffer = BytesMut::with_capacity(len);
        while buffer.len() < len {
            // The slice stops the read at `len` even if the allocation is larger.
            let BufResult(result, returned) = self.reader.append(buffer.slice(..len)).await;
            buffer = returned.into_inner();
            match result {
                Ok(0) if buffer.is_empty() => return Ok(None),
                Ok(0) => return Err(unexpected_eof(len, buffer.len(), operation)),
                Ok(_) => self.progress.received(self.timeout, self.close_idle),
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(IOError::with_msg(error, operation)),
            }
        }
        Ok(Some(buffer))
    }
}

fn unexpected_eof(expected: usize, received: usize, operation: &'static str) -> IOError {
    IOError::with_msg(
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("failed to fill {expected}-byte frame section after {received} bytes"),
        ),
        operation,
    )
}

#[cfg(test)]
mod tests {
    use super::{CompioReadProgress, CompioRpcFrame, ReceiveTimeoutKind, SendProgress};
    use crate::message::{Builder, Message, HEAD_SIZE, PROTOCOL_USIZE};
    use crate::server::compio_test_util::ring_runtime;
    use bytes::BytesMut;
    use compio::buf::{BufResult, IoBuf, IoBufMut, IoVectoredBuf};
    use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
    use compio::net::{TcpListener, TcpStream};
    use curvine_io::{DataSlice, IOResult};
    use futures::executor::block_on;
    use std::collections::VecDeque;
    use std::io::ErrorKind;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(2);

    /// Delivers scripted chunks, so framing is tested without a socket or a ring.
    #[derive(Default)]
    struct ScriptedReader {
        chunks: VecDeque<(Duration, Vec<u8>)>,
    }

    impl ScriptedReader {
        fn chunked(bytes: &[u8], size: usize) -> Self {
            Self {
                chunks: bytes
                    .chunks(size)
                    .map(|chunk| (Duration::ZERO, chunk.to_vec()))
                    .collect(),
            }
        }

        fn then_after(mut self, delay: Duration, bytes: Vec<u8>) -> Self {
            self.chunks.push_back((delay, bytes));
            self
        }
    }

    impl AsyncRead for ScriptedReader {
        async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
            let Some((delay, chunk)) = self.chunks.pop_front() else {
                return BufResult(Ok(0), buf);
            };
            std::thread::sleep(delay);
            let mut source = chunk.as_slice();
            let BufResult(result, buf) = source.read(buf).await;
            if !source.is_empty() {
                self.chunks.push_front((Duration::ZERO, source.to_vec()));
            }
            BufResult(result, buf)
        }
    }

    /// Accepts at most `limit` bytes per call to force partial writes.
    struct ShortWriter {
        limit: usize,
        written: Vec<u8>,
    }

    /// Takes `vectored` bytes of one vectored write, then refuses vectored writes.
    struct BlockedVectoredWriter {
        vectored: Option<usize>,
        plain: ShortWriter,
    }

    impl AsyncWrite for BlockedVectoredWriter {
        async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            self.plain.write(buf).await
        }

        async fn write_vectored<T: IoVectoredBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            let Some(len) = self.vectored.take() else {
                return BufResult(Err(ErrorKind::WouldBlock.into()), buf);
            };
            let bytes: Vec<u8> = buf.iter_slice().flatten().copied().take(len).collect();
            self.plain.written.extend_from_slice(&bytes);
            BufResult(Ok(bytes.len()), buf)
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl AsyncWrite for ShortWriter {
        async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            let bytes = buf.as_init();
            let len = bytes.len().min(self.limit);
            self.written.extend_from_slice(&bytes[..len]);
            BufResult(Ok(len), buf)
        }

        // The default passes one segment to `write`, so no call would span two.
        async fn write_vectored<T: IoVectoredBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            let mut remaining = self.limit;
            for segment in buf.iter_slice() {
                let len = segment.len().min(remaining);
                self.written.extend_from_slice(&segment[..len]);
                remaining -= len;
            }
            BufResult(Ok(self.limit - remaining), buf)
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn request(req_id: i64, header: &[u8], data: &[u8]) -> Message {
        let data = if data.is_empty() {
            DataSlice::Empty
        } else {
            DataSlice::Buffer(BytesMut::from(data))
        };
        let builder = Builder::new_rpc(7).req_id(req_id).seq_id(9).data(data);
        if header.is_empty() {
            builder.build()
        } else {
            builder.header(BytesMut::from(header)).build()
        }
    }

    fn encode(message: &Message) -> Vec<u8> {
        let mut encoded = BytesMut::new();
        message.encode(&mut encoded).unwrap();
        encoded.to_vec()
    }

    fn read<R: AsyncRead>(frame: &CompioRpcFrame, reader: &mut R) -> IOResult<Option<Message>> {
        block_on(frame.read(reader, &CompioReadProgress::new(), TIMEOUT, false))
    }

    fn read_error<R: AsyncRead>(frame: &CompioRpcFrame, reader: &mut R) -> String {
        read(frame, reader).unwrap_err().to_string()
    }

    #[test]
    fn fragmented_frame_is_reassembled_and_timestamped() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let bytes = encode(&request(42, b"header", &[0x5a; 100]));
        let mut reader = ScriptedReader::chunked(&bytes, 3);
        let progress = CompioReadProgress::new();

        let message = block_on(frame.read(&mut reader, &progress, TIMEOUT, false))
            .unwrap()
            .unwrap();

        assert_eq!(message.req_id(), 42);
        assert_eq!(message.seq_id(), 9);
        assert_eq!(message.header_bytes().unwrap(), b"header");
        assert_eq!(message.data.as_slice(), &[0x5a; 100]);
        assert!(message.time.is_some());
        assert!(!progress.is_expired());
        assert_eq!(progress.timeout_kind(Duration::ZERO, true), None);
    }

    #[test]
    fn back_to_back_frames_are_not_over_read() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let mut bytes = encode(&request(1, b"", b"first"));
        bytes.extend(encode(&request(2, b"second-header", b"")));
        let mut reader = bytes.as_slice();

        let first = read(&frame, &mut reader).unwrap().unwrap();
        assert_eq!(first.req_id(), 1);
        assert!(first.header.is_none());
        assert_eq!(first.data.as_slice(), b"first");
        let second = read(&frame, &mut reader).unwrap().unwrap();
        assert_eq!(second.req_id(), 2);
        assert_eq!(second.header_bytes().unwrap(), b"second-header");
        assert!(second.data.is_empty());
        assert!(read(&frame, &mut reader).unwrap().is_none());
    }

    #[test]
    fn heartbeats_are_consumed_by_the_codec() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let mut bytes = encode(&Message::heartbeat());
        bytes.extend(encode(&Message::heartbeat()));
        bytes.extend(encode(&request(3, b"", b"")));
        bytes.extend(encode(&Message::heartbeat()));
        let mut reader = bytes.as_slice();

        assert_eq!(read(&frame, &mut reader).unwrap().unwrap().req_id(), 3);
        assert!(read(&frame, &mut reader).unwrap().is_none());
    }

    #[test]
    fn heartbeat_does_not_extend_the_idle_deadline() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let delay = Duration::from_millis(120);
        let mut reader = ScriptedReader::default()
            .then_after(delay, encode(&Message::heartbeat()))
            .then_after(delay, encode(&request(4, b"", b"")));
        let progress = CompioReadProgress::new();

        block_on(frame.read(&mut reader, &progress, Duration::from_millis(200), true))
            .unwrap()
            .unwrap();

        assert!(progress.is_expired());
    }

    #[test]
    fn heartbeat_read_across_the_idle_deadline_ends_the_connection() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let heartbeat = encode(&Message::heartbeat());
        let (first, rest) = heartbeat.split_at(heartbeat.len() / 2);
        for (close_idle, ends) in [(true, true), (false, false)] {
            let mut reader = ScriptedReader::default()
                .then_after(Duration::from_millis(120), first.to_vec())
                .then_after(Duration::from_millis(120), rest.to_vec())
                .then_after(Duration::ZERO, encode(&request(5, b"", b"")));
            let progress = CompioReadProgress::new();
            let timeout = Duration::from_millis(200);

            let message = block_on(frame.read(&mut reader, &progress, timeout, close_idle));

            assert_eq!(message.unwrap().is_none(), ends);
            assert_eq!(progress.is_expired(), ends);
        }
    }

    #[test]
    fn slow_drip_does_not_restart_the_partial_frame_deadline() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let bytes = encode(&request(6, b"header", b"payload"));
        // Every gap is inside the timeout, but together they exceed it.
        let mut reader = ScriptedReader::default();
        for chunk in bytes.chunks(bytes.len().div_ceil(4)) {
            reader = reader.then_after(Duration::from_millis(200), chunk.to_vec());
        }
        let progress = CompioReadProgress::new();

        block_on(frame.read(&mut reader, &progress, Duration::from_millis(500), false))
            .unwrap()
            .unwrap();

        assert!(progress.is_expired());
    }

    #[test]
    fn eof_inside_a_frame_is_an_error() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let bytes = encode(&request(1, b"header", b"payload"));
        for (len, section) in [
            (1, "protocol"),
            (PROTOCOL_USIZE, "header"),
            (PROTOCOL_USIZE + 6, "payload"),
            (bytes.len() - 1, "payload"),
        ] {
            let error = read_error(&frame, &mut &bytes[..len]);
            assert!(error.contains(section), "{len}: {error}");
            assert!(error.contains("failed to fill"), "{len}: {error}");
        }
    }

    #[test]
    fn inbound_frame_limit_matches_the_declared_length_boundary() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let body = 1024 - HEAD_SIZE as usize;
        let at_limit = encode(&request(1, b"", &vec![1; body]));
        assert!(read(&frame, &mut at_limit.as_slice()).unwrap().is_some());

        let over_limit = encode(&request(1, b"", &vec![1; body + 1]));
        // Only the prefix is offered: rejection must precede the body.
        let error = read_error(&frame, &mut &over_limit[..PROTOCOL_USIZE]);
        assert!(error.contains("exceeds maximum"), "{error}");
    }

    #[test]
    fn invalid_declared_lengths_are_rejected() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        for (total, header) in [(HEAD_SIZE, -1), (HEAD_SIZE - 1, 0), (-1, 0)] {
            let mut prefix = encode(&request(1, b"", b""));
            prefix[..4].copy_from_slice(&total.to_be_bytes());
            prefix[4..8].copy_from_slice(&i32::to_be_bytes(header));
            assert!(read(&frame, &mut prefix.as_slice()).is_err());
        }
    }

    #[test]
    fn response_survives_partial_vectored_writes() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let expected = encode(&request(5, b"header", b"payload"));
        for limit in [1, 5, PROTOCOL_USIZE, PROTOCOL_USIZE + 1] {
            let mut writer = ShortWriter {
                limit,
                written: Vec::new(),
            };
            let (result, _) = block_on(frame.write(
                &mut writer,
                request(5, b"header", b"payload"),
                &SendProgress::new(),
            ));
            result.unwrap();
            assert_eq!(writer.written, expected, "limit {limit}");
        }
    }

    #[test]
    fn response_continues_with_plain_writes_when_a_vectored_write_would_block() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let expected = encode(&request(5, b"header", b"payload"));
        for sent in 0..expected.len() {
            let mut writer = BlockedVectoredWriter {
                vectored: Some(sent).filter(|sent| *sent > 0),
                plain: ShortWriter {
                    limit: 3,
                    written: Vec::new(),
                },
            };
            let (result, _) = block_on(frame.write(
                &mut writer,
                request(5, b"header", b"payload"),
                &SendProgress::new(),
            ));
            result.unwrap();
            assert_eq!(writer.plain.written, expected, "{sent} bytes sent first");
        }
    }

    #[test]
    fn write_returns_payload_buffer_without_copying() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let message = request(1, b"header", b"payload");
        let payload_ptr = message.data.as_slice().as_ptr();
        let mut writer = ShortWriter {
            limit: usize::MAX,
            written: Vec::new(),
        };

        let (result, buffer) = block_on(frame.write(&mut writer, message, &SendProgress::new()));

        result.unwrap();
        assert_eq!(buffer.unwrap().as_ptr(), payload_ptr);
    }

    #[test]
    fn write_buffer_sends_header_and_payload_in_place() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        for data in [
            DataSlice::Buffer(BytesMut::from(&b"payload"[..])),
            DataSlice::Buffer(BytesMut::from(&b"payload"[..])).freeze(),
        ] {
            let message = Builder::new_rpc(1)
                .header(BytesMut::from(&b"header"[..]))
                .data(data)
                .build();
            let header_ptr = message.header_bytes().unwrap().as_ptr();
            let payload_ptr = message.data.as_slice().as_ptr();

            let buffer = frame.write_buffer(message).unwrap();
            let segments: Vec<&[u8]> = buffer.iter_slice().collect();

            assert_eq!(segments.len(), 3);
            assert_eq!(segments[1].as_ptr(), header_ptr);
            assert_eq!(segments[2].as_ptr(), payload_ptr);
        }
    }

    #[test]
    fn outbound_frame_limit_matches_the_declared_length_boundary() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let body = 1024 - HEAD_SIZE as usize;
        assert!(frame.write_buffer(request(1, b"", &vec![1; body])).is_ok());
        assert!(frame
            .write_buffer(request(1, b"", &vec![1; body + 1]))
            .is_err());
    }

    #[test]
    fn file_backed_response_is_rejected() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let message = Builder::new_rpc(1)
            .data(DataSlice::IOSlice(curvine_sys::RawIOSlice::new(0, None, 1)))
            .build();
        assert!(frame.write_buffer(message).is_err());
    }

    #[test]
    fn borrowed_response_is_rejected() {
        let frame = CompioRpcFrame::new(1024).unwrap();
        let message = Builder::new_rpc(1)
            .data(DataSlice::mem_slice(b"payload"))
            .build();
        assert!(frame.write_buffer(message).is_err());
    }

    #[test]
    fn late_idle_read_completion_expires_before_handling() {
        let progress = CompioReadProgress::new();
        progress.received(Duration::ZERO, true);
        progress.handling();
        assert!(progress.is_expired());
    }

    #[test]
    fn first_byte_starts_the_partial_frame_deadline() {
        let progress = CompioReadProgress::new();
        assert_eq!(progress.timeout_kind(Duration::ZERO, false), None);
        assert_eq!(
            progress.timeout_kind(Duration::ZERO, true),
            Some(ReceiveTimeoutKind::Idle)
        );

        progress.received(Duration::ZERO, false);
        assert!(!progress.is_expired());
        assert_eq!(
            progress.timeout_kind(Duration::ZERO, false),
            Some(ReceiveTimeoutKind::PartialFrame)
        );

        progress.received(Duration::ZERO, false);
        assert!(progress.is_expired());
    }

    #[test]
    fn deadline_follows_the_receive_state() {
        let progress = CompioReadProgress::new();
        assert_eq!(progress.deadline(TIMEOUT, false), None);
        let idle = progress.deadline(TIMEOUT, true).unwrap();

        progress.received(TIMEOUT, true);
        let partial = progress.deadline(TIMEOUT, false).unwrap();
        assert!(partial >= idle, "a deadline moved earlier");

        progress.handling();
        assert_eq!(progress.deadline(TIMEOUT, true), None);
        assert_eq!(progress.deadline(Duration::MAX, true), None);
    }

    #[test]
    fn watchdog_expiry_is_visible_to_every_clone() {
        let progress = CompioReadProgress::new();
        let watchdog = progress.clone();
        assert!(!progress.is_expired());
        watchdog.expire();
        assert!(progress.is_expired());
    }

    /// Exercises the codec on a real ring.
    #[test]
    fn large_frame_round_trips_over_tcp() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        runtime.block_on(async {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let (client, (server, _)) =
                futures::try_join!(TcpStream::connect(address), listener.accept()).unwrap();
            let (mut client_rx, mut client_tx) = client.into_split();
            let (mut server_rx, mut server_tx) = server.into_split();
            let frame = CompioRpcFrame::new(8 * 1024 * 1024).unwrap();
            let payload = vec![0x5a; 4 * 1024 * 1024];
            let mut encoded = encode(&request(42, b"header", &payload));
            let rest = encoded.split_off(17);
            let progress = CompioReadProgress::new();

            let send = async {
                client_tx.write_all(encoded).await.0.unwrap();
                client_tx.write_all(rest).await.0.unwrap();
            };
            let (received, ()) =
                futures::join!(frame.read(&mut server_rx, &progress, TIMEOUT, false), send);
            let received = received.unwrap().unwrap();
            assert_eq!(received.data.as_slice(), payload);

            let response =
                received.success_with_data(None, DataSlice::Buffer(BytesMut::from(&payload[..])));
            let response_progress = CompioReadProgress::new();
            let sent = SendProgress::new();
            let ((written, _), echoed) = futures::join!(
                frame.write(&mut server_tx, response, &sent),
                frame.read(&mut client_rx, &response_progress, TIMEOUT, false)
            );
            written.unwrap();
            let echoed = echoed.unwrap().unwrap();
            assert_eq!(echoed.req_id(), 42);
            assert!(echoed.is_success());
            assert_eq!(echoed.data.as_slice(), payload);
        });
    }

    #[test]
    fn reading_the_file_during_a_send_is_not_the_peers_time() {
        const PAUSE: Duration = Duration::from_millis(30);
        let progress = SendProgress::new();
        std::thread::sleep(PAUSE);
        assert!(progress.stalled_for() >= PAUSE && progress.sending_for() >= PAUSE);

        progress.reading_file();
        std::thread::sleep(PAUSE);
        assert!(progress.stalled_for().is_zero() && progress.sending_for().is_zero());

        // Both start again.
        let read = std::time::Instant::now();
        progress.file_read();
        assert!(progress.sending_for() <= read.elapsed());
        std::thread::sleep(PAUSE);
        assert!(progress.stalled_for() >= PAUSE && progress.sending_for() >= PAUSE);
    }
}
