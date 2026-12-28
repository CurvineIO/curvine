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

//! RPC connections served on Compio shards.
//!
//! A connection behaves as it does under `StreamHandler`: one request at a
//! time, and the same idle rule. A partial request differs: it gets a full
//! timeout from its first byte, where `StreamHandler` counts from when it
//! started waiting.
//!
//! Each request is offered to the handler on the shard first. One the handler
//! gives back runs on the Tokio runtime, where it is free to block or to use
//! Tokio timers and I/O.
//!
//! When the server stops, the request in hand is still answered and no new one
//! is taken.

use super::compio_admission::ReadAdmission;
use super::compio_dispatch::{CompioConnectionIo, CompioDispatch};
use super::compio_frame::{CompioReadProgress, CompioRpcFrame, ReceiveTimeoutKind, SendProgress};
use super::compio_shard::{shard_id, stopping, CompioShards, ShardsStopped};
use super::compio_splice::{idle_bytes_per_shard, CompioSpliceResponse, SplicePool, SpliceSent};
use crate::handler::stream_handler::{dispatch, frame_size, limit_response};
use crate::handler::MessageHandler;
use crate::message::{Builder, Message};
use crate::server::io_metrics::{RequestMetrics, ShardMetrics, StageTimer};
use crate::server::{NetworkBackend, ServerConf};
use compio::buf::BufResult;
use compio::driver::ToSharedFd;
use compio::io::AsyncRead;
use compio::net::TcpStream;
use curvine_io::{IOError, IOResult};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use futures::future::{select, Either};
use log::{debug, error};
use socket2::SockRef;
use std::future::Future;
use std::net::{Shutdown, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Longest single pause of the watchdog, which keeps its timer arithmetic in range.
const MAX_WATCHDOG_PAUSE: Duration = Duration::from_secs(3600);

/// How long a peer may take nothing of its response while that response holds
/// memory other reads of the shard wait for.
const STALL_LIMIT: Duration = Duration::from_secs(30);

/// What a shard needs to serve one accepted connection.
pub(super) struct Connection<M> {
    pub(super) handler: M,
    pub(super) client: SocketAddr,
}

#[derive(Clone, Copy)]
struct ConnectionSettings {
    max_frame_size: usize,
    timeout: Duration,
    close_idle: bool,
    read_ops: usize,
    read_bytes: usize,
    /// See [`STALL_LIMIT`].
    stall_limit: Duration,
    /// Pipes a shard may splice through at once. 0 leaves splice off.
    splice_pipes: usize,
    /// Capacity of the pipes a shard keeps while they are not in use.
    idle_pipe_bytes: usize,
    /// Whether spliced reads are submitted as linked pairs.
    linked_splice: bool,
    stage_metrics: bool,
}

/// What a request is answered with.
enum Reply {
    Message(Message),
    /// Already in a pipe, on its way to the socket.
    Spliced(CompioSpliceResponse),
}

/// Start the shards that serve connections for a server configured by `conf`.
pub(super) fn start<M: MessageHandler>(
    conf: &ServerConf,
    rt: Arc<Runtime>,
) -> IOResult<(CompioShards<Connection<M>>, ShardsStopped)> {
    let name = conf.name.clone();
    let settings = ConnectionSettings {
        max_frame_size: conf.compio.max_frame_size,
        timeout: Duration::from_millis(conf.timeout_ms),
        close_idle: conf.close_idle,
        read_ops: conf.compio.max_read_ops_per_shard,
        read_bytes: conf.compio.read_bytes()?,
        stall_limit: STALL_LIMIT,
        splice_pipes: if conf.compio.splice_read {
            conf.compio.max_read_ops_per_shard
        } else {
            0
        },
        idle_pipe_bytes: idle_bytes_per_shard(conf.compio.shard_count()),
        linked_splice: conf.compio.linked_splice_read,
        stage_metrics: conf.io_stage_metrics_enabled,
    };
    CompioShards::start(&conf.compio, move |stream, connection: Connection<M>| {
        let (rt, name) = (rt.clone(), name.clone());
        async move {
            let Connection { handler, client } = connection;
            if let Err(e) = serve_connection(stream, handler, rt, settings).await {
                error!("Connection[{name} -> {client}]: {e}");
            }
        }
    })
}

async fn serve_connection<M: MessageHandler>(
    stream: TcpStream,
    handler: M,
    rt: Arc<Runtime>,
    settings: ConnectionSettings,
) -> IOResult<()> {
    let progress = CompioReadProgress::new();
    let socket = stream.clone();
    let stop = stopping();
    let requests = serve_requests(
        stream,
        Arc::new(handler),
        rt,
        settings,
        &progress,
        stop.clone(),
    );
    let watchdog = expired_receive(&progress, settings);
    let stopped = stop.cancelled();
    futures::pin_mut!(requests, watchdog, stopped);

    match select(requests, select(watchdog, stopped)).await {
        Either::Left((result, _)) => result,
        Either::Right((Either::Right(_), requests)) => {
            // Ends the wait for a request. A request in hand needs nothing: the
            // loop stops after its response. Shutting the read side down under
            // it would only move a large response onto plain sends.
            if !progress.is_receiving() {
                return requests.await;
            }
            let _ = SockRef::from(&socket).shutdown(Shutdown::Read);
            // A request cut off by the stop is not an error of the connection.
            let _ = requests.await;
            Ok(())
        }
        Either::Right((Either::Left((kind, _)), requests)) => {
            // Ends the pending read. It is awaited, not cancelled, so the kernel
            // is done with its buffer before the connection is released.
            let _ = SockRef::from(&socket).shutdown(Shutdown::Read);
            let _ = requests.await;
            match kind {
                ReceiveTimeoutKind::Idle => Ok(()),
                ReceiveTimeoutKind::PartialFrame => Err(IOError::create(format!(
                    "frame receive timed out after {:?} in the middle of a frame",
                    settings.timeout
                ))),
            }
        }
    }
}

async fn serve_requests<M: MessageHandler>(
    stream: TcpStream,
    handler: Arc<M>,
    rt: Arc<Runtime>,
    settings: ConnectionSettings,
    progress: &CompioReadProgress,
    stop: CancellationToken,
) -> IOResult<()> {
    let frame = CompioRpcFrame::new(settings.max_frame_size)?;
    let socket = stream.clone();
    let (mut reader, mut writer) = stream.into_split();
    let reads = ReadAdmission::of_current_shard(settings.read_ops, settings.read_bytes);
    let splice = (settings.splice_pipes > 0).then(|| {
        SplicePool::of_current_shard(
            settings.splice_pipes,
            settings.idle_pipe_bytes,
            settings.max_frame_size,
        )
    });
    let io = CompioConnectionIo::new(reads)
        .with_splice(splice)
        .with_linked_splice(settings.linked_splice)
        .with_metrics(ShardMetrics::new(settings.stage_metrics, shard_id()));
    let metrics = RequestMetrics::new(settings.stage_metrics, NetworkBackend::Compio);
    let metrics = metrics.as_ref();
    let mut state = M::CompioState::default();
    while !stop.is_cancelled() {
        let Some(request) = frame
            .read(&mut reader, progress, settings.timeout, settings.close_idle)
            .await?
        else {
            return Ok(());
        };
        if progress.is_expired() {
            return Err(IOError::create("request arrived after its deadline"));
        }
        if request.is_empty() {
            return Ok(());
        }
        if stop.is_cancelled() {
            break;
        }

        let protocol = request.protocol;
        let timer = StageTimer::start(metrics.map(|metrics| &metrics.handler));
        let (reply, mut on_shard) = match handler.compio_handle(request, &io, &mut state).await {
            Ok(CompioDispatch::Forward(request)) => (
                Reply::Message(forward(&rt, &handler, request).await?),
                false,
            ),
            Ok(CompioDispatch::Handled(response)) => {
                let fits = frame_size(&response) <= settings.max_frame_size;
                if !fits {
                    let error = IOError::create("response is over the frame limit");
                    handler.compio_abort_pending(&error, &mut state)?;
                }
                (Reply::Message(response), fits)
            }
            // Its frame was checked against the limit when it was staged.
            Ok(CompioDispatch::Splice(response)) => (Reply::Spliced(response), true),
            Err(e) => {
                debug!("handler request {} error: {}", protocol.req_id, e);
                handler.compio_abort_pending(&IOError::create(e.to_string()), &mut state)?;
                let response = Builder::protocol(protocol).build().error_ext(&e);
                (Reply::Message(response), false)
            }
        };

        drop(timer);

        let mut written = Ok(());
        let message = match reply {
            Reply::Message(response) => Some(response),
            Reply::Spliced(response) => {
                let _timer = StageTimer::start(metrics.map(|metrics| &metrics.write));
                let progress = SendProgress::new();
                let send = response.send(socket.to_shared_fd(), &progress);
                let overdue = overdue_send(&progress, &io, settings);
                match write_unless(send, overdue, &socket).await {
                    Ok(SpliceSent::All) => None,
                    // Found out only now, as a linked response reads its file
                    // while it is sent. Answered as an error of the handler.
                    Ok(SpliceSent::Nothing(error)) => {
                        debug!("handler request {} error: {}", protocol.req_id, error);
                        on_shard = false;
                        handler.compio_abort_pending(&error, &mut state)?;
                        let error = M::Error::from(error);
                        Some(Builder::protocol(protocol).build().error_ext(&error))
                    }
                    Err(error) => {
                        written = Err(error);
                        None
                    }
                }
            }
        };
        if let Some(response) = message.filter(Message::not_empty) {
            let _timer = StageTimer::start(metrics.map(|metrics| &metrics.write));
            let response = limit_response(response, settings.max_frame_size);
            let progress = SendProgress::new();
            let write = frame.write(&mut writer, response, &progress);
            let write = async { write.await.0 };
            let overdue = overdue_send(&progress, &io, settings);
            written = write_unless(write, overdue, &socket).await;
        }
        io.release_reads();
        if on_shard {
            handler.compio_complete(&written, &mut state)?;
        }
        written?;
    }
    // The server is stopping and nothing is being written.
    let _ = SockRef::from(&socket).shutdown(Shutdown::Read);
    discard_input(&mut reader).await;
    Ok(())
}

/// Read what the peer has already sent, until the end of a stream whose read
/// side is shut down. Closing with unread input resets the connection, which can
/// discard a response that is still on its way.
async fn discard_input<R: AsyncRead>(reader: &mut R) {
    let mut buffer = Vec::with_capacity(64 * 1024);
    loop {
        let BufResult(result, returned) = reader.read(buffer).await;
        if !matches!(result, Ok(read) if read > 0) {
            return;
        }
        buffer = returned;
        buffer.clear();
    }
}

/// Write a response, unless `overdue` resolves first.
async fn write_unless<T>(
    write: impl Future<Output = IOResult<T>>,
    overdue: impl Future<Output = IOError>,
    socket: &TcpStream,
) -> IOResult<T> {
    futures::pin_mut!(write, overdue);
    match select(write, overdue).await {
        Either::Left((written, _)) => written,
        Either::Right((error, write)) => {
            // Ends the write. It is awaited, so the kernel is done with the
            // buffers before they are released.
            let _ = SockRef::from(socket).shutdown(Shutdown::Both);
            let _ = write.await;
            Err(error)
        }
    }
}

/// Resolves when the peer has had its time to take a response.
///
/// A peer that takes nothing has `timeout`. Until the response is sent, its read
/// buffers count against the shard's budget. While other reads wait for that, a
/// peer that takes nothing has only `stall_limit`, and one that is merely slow
/// has `timeout` for the whole response.
async fn overdue_send(
    progress: &SendProgress,
    io: &CompioConnectionIo,
    settings: ConnectionSettings,
) -> IOError {
    let timeout = settings.timeout;
    let stall_limit = settings.stall_limit.min(timeout);
    let mut pause = stall_limit;
    loop {
        compio::time::sleep(pause).await;
        let (stalled, sending) = (progress.stalled_for(), progress.sending_for());
        let holds_up = io.holds_up_reads() && (stalled >= stall_limit || sending >= timeout);
        if stalled >= timeout || holds_up {
            return IOError::create(format!(
                "the peer did not take its response: nothing for {stalled:?}, {sending:?} in all"
            ));
        }
        // Once it is over a limit, a read may start to wait at any time.
        pause = stall_limit
            .saturating_sub(stalled)
            .min(timeout.saturating_sub(sending))
            .max(stall_limit / 10)
            .min(timeout - stalled);
    }
}

/// Run the handler on Tokio and wait for its response.
async fn forward<M: MessageHandler>(
    rt: &Arc<Runtime>,
    handler: &Arc<M>,
    request: Message,
) -> IOResult<Message> {
    // Not on the shard: async handlers are polled by `dispatch` itself, and a
    // blocking thread created here would inherit the shard's CPU pin.
    let (task_rt, handler) = (rt.clone(), handler.clone());
    rt.spawn(async move { dispatch(&task_rt, &handler, request).await })
        .await?
}

/// Resolves when the current idle wait or partial frame has run out of time.
async fn expired_receive(
    progress: &CompioReadProgress,
    settings: ConnectionSettings,
) -> ReceiveTimeoutKind {
    loop {
        // Sleeping to the current deadline is exact: only a heartbeat moves one
        // back, and the codec checks that one itself.
        match progress.deadline(settings.timeout, settings.close_idle) {
            Some(deadline) => compio::time::sleep_until(deadline).await,
            None => compio::time::sleep(settings.timeout.min(MAX_WATCHDOG_PAUSE)).await,
        }
        if let Some(kind) = progress.timeout_kind(settings.timeout, settings.close_idle) {
            progress.expire();
            return kind;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        idle_bytes_per_shard, overdue_send, serve_requests, CompioReadProgress, ConnectionSettings,
        SendProgress, SplicePool, STALL_LIMIT,
    };
    use crate::handler::{HandlerService, LimitConf, MessageHandler};
    use crate::message::{Builder, Message, ResponseStatus, HEAD_SIZE, PROTOCOL_USIZE};
    use crate::server::compio_admission::ReadAdmission;
    use crate::server::compio_shard::allowed_cpus;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use crate::server::io_metrics::{RequestMetrics, ShardMetrics};
    use crate::server::{
        CompioConnectionIo, CompioDispatch, NetworkBackend, RpcServer, ServerConf,
    };
    use bytes::BytesMut;
    use curvine_core_error::CommonErrorExt;
    use curvine_io::{DataSlice, IOError, IOResult};
    use curvine_net::net::{ConnState, NetUtils};
    use curvine_runtime::runtime::RpcRuntime;
    use socket2::SockRef;
    use std::future::Future;
    use std::io::{ErrorKind, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};
    use tokio_util::sync::CancellationToken;

    const ECHO: i8 = 1;
    const ASYNC: i8 = 2;
    const FAIL: i8 = 3;
    const BIG: i8 = 4;
    const SLOW: i8 = 5;
    const CPUS: i8 = 6;

    const WAIT: Duration = Duration::from_secs(10);
    const SLOW_FOR: Duration = Duration::from_millis(700);
    const SHORT_TIMEOUT: Duration = Duration::from_millis(300);

    /// What the handlers saw.
    #[derive(Default)]
    struct Probe {
        requests: AtomicUsize,
        slow_started: AtomicBool,
        slow_finished: AtomicBool,
        threads: Mutex<Vec<String>>,
        peers: Mutex<Vec<String>>,
    }

    struct Handler(Arc<Probe>);

    impl Handler {
        fn record(&self) {
            self.0.requests.fetch_add(1, Ordering::SeqCst);
            let name = thread::current().name().unwrap_or_default().to_string();
            self.0.threads.lock().unwrap().push(name);
        }
    }

    impl MessageHandler for Handler {
        type Error = CommonErrorExt;
        type CompioState = ();

        fn is_sync(&self, msg: &Message) -> bool {
            msg.code() != ASYNC
        }

        fn handle(&self, msg: &Message) -> Result<Message, Self::Error> {
            self.record();
            match msg.code() {
                FAIL => {
                    return Err(CommonErrorExt::from(
                        "handler failure under test".to_string(),
                    ))
                }
                BIG => {
                    let data = DataSlice::Buffer(BytesMut::zeroed(8 * 1024));
                    return Ok(msg.success_with_data(None, data));
                }
                CPUS => {
                    let cpus = format!("{:?}", allowed_cpus().unwrap());
                    let data = DataSlice::Buffer(BytesMut::from(cpus.as_bytes()));
                    return Ok(msg.success_with_data(None, data));
                }
                SLOW => {
                    self.0.slow_started.store(true, Ordering::SeqCst);
                    thread::sleep(SLOW_FOR);
                    self.0.slow_finished.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
            let data = DataSlice::Buffer(BytesMut::from(msg.data.as_slice()));
            Ok(msg.success_with_data(msg.header.clone(), data))
        }

        async fn async_handle(&self, msg: Message) -> Result<Message, Self::Error> {
            self.record();
            // Panics without a Tokio runtime.
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok(msg.success())
        }
    }

    #[derive(Default)]
    struct Service {
        probe: Arc<Probe>,
        concurrent: bool,
    }

    impl HandlerService for Service {
        type Item = Handler;

        fn has_conn_state(&self) -> bool {
            true
        }

        fn get_message_handler(&self, state: Option<ConnState>) -> Self::Item {
            let peer = state.map(|state| state.remote_addr.to_string());
            self.probe.peers.lock().unwrap().extend(peer);
            Handler(self.probe.clone())
        }

        fn is_stream(&self) -> bool {
            !self.concurrent
        }

        fn get_limit(&self) -> LimitConf {
            LimitConf::new(4, 16)
        }
    }

    fn compio_conf() -> ServerConf {
        let mut conf = ServerConf::with_hostname("127.0.0.1", NetUtils::hold_available_port());
        conf.io_threads = 2;
        conf.worker_threads = 4;
        conf.network_backend = NetworkBackend::Compio;
        conf.compio.ring_capacity = 256;
        conf
    }

    /// A running server. Dropping it stops the server and waits for the end.
    struct TestServer {
        addr: SocketAddr,
        probe: Arc<Probe>,
        server: Arc<RpcServer<Service>>,
        running: Option<thread::JoinHandle<()>>,
    }

    impl TestServer {
        fn start(conf: ServerConf) -> Self {
            let probe = Arc::new(Probe::default());
            let service = Service {
                probe: probe.clone(),
                concurrent: false,
            };
            let addr = format!("127.0.0.1:{}", conf.port).parse().unwrap();
            let server = Arc::new(RpcServer::new(conf, service));
            let running = run_in_thread(&server);
            Self {
                addr,
                probe,
                server,
                running: Some(running),
            }
        }

        fn connect(&self) -> TcpStream {
            let stream = TcpStream::connect(self.addr).unwrap();
            stream.set_read_timeout(Some(WAIT)).unwrap();
            stream
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            stop_and_join(&self.server, self.running.take().unwrap());
        }
    }

    /// Start `server` and wait until it serves. It runs on its own thread, not as
    /// a task of its runtime, which must not be dropped there.
    fn run_in_thread<S>(server: &Arc<RpcServer<S>>) -> thread::JoinHandle<()>
    where
        S: HandlerService,
        S::Item: MessageHandler,
    {
        let mut listener = server.new_state_listener();
        let started = server.clone();
        let running = thread::spawn(move || started.block_on_start());
        server.clone_rt().block_on(listener.wait_startup()).unwrap();
        running
    }

    fn stop_and_join<S>(server: &RpcServer<S>, running: thread::JoinHandle<()>)
    where
        S: HandlerService,
        S::Item: MessageHandler,
    {
        server.stop_handle().notify_one();
        let stopped = running.join();
        if !thread::panicking() {
            stopped.unwrap();
        }
    }

    fn request(code: i8, req_id: i64, data: &[u8]) -> Message {
        let data = DataSlice::Buffer(BytesMut::from(data));
        Builder::new_rpc(code)
            .req_id(req_id)
            .header(BytesMut::from(&b"header"[..]))
            .data(data)
            .build()
    }

    fn send(stream: &mut TcpStream, message: &Message) {
        let mut encoded = BytesMut::new();
        message.encode(&mut encoded).unwrap();
        stream.write_all(&encoded).unwrap();
    }

    fn receive(stream: &mut TcpStream) -> Message {
        let mut prefix = [0; PROTOCOL_USIZE];
        stream.read_exact(&mut prefix).unwrap();
        let (protocol, header_size, data_size) =
            Message::decode_protocol(&mut &prefix[..]).unwrap();
        let mut header = BytesMut::zeroed(header_size as usize);
        stream.read_exact(&mut header).unwrap();
        let mut data = BytesMut::zeroed(data_size as usize);
        stream.read_exact(&mut data).unwrap();
        Message::new(protocol, Some(header), DataSlice::Buffer(data))
    }

    fn call(stream: &mut TcpStream, message: &Message) -> Message {
        send(stream, message);
        receive(stream)
    }

    /// The server closed the connection without sending anything more.
    fn assert_closed(stream: &mut TcpStream) {
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "unexpected bytes: {rest:?}");
    }

    #[test]
    fn tokio_blocking_handler_round_trips_owned_payload() {
        if ring_runtime().is_none() {
            return;
        }
        let server = TestServer::start(compio_conf());
        assert!(server.server.serves_on_shards());
        let mut client = server.connect();

        let payload: Vec<u8> = (0..1024 * 1024).map(|i| i as u8).collect();
        // Pipelined, with a heartbeat in between.
        send(&mut client, &request(ECHO, 1, &payload));
        send(&mut client, &Message::heartbeat());
        send(&mut client, &request(ECHO, 2, b"second"));

        let first = receive(&mut client);
        assert_eq!(first.req_id(), 1);
        assert_eq!(first.header_bytes().unwrap(), b"header");
        assert_eq!(first.data.as_slice(), payload);
        let second = receive(&mut client);
        assert_eq!(second.req_id(), 2);
        assert_eq!(second.data.as_slice(), b"second");

        assert_eq!(server.probe.requests.load(Ordering::SeqCst), 2);
        let threads = server.probe.threads.lock().unwrap();
        assert!(
            threads.iter().all(|t| !t.starts_with("orpc-compio")),
            "a handler ran on a shard: {threads:?}"
        );
        let peers = server.probe.peers.lock().unwrap();
        assert_eq!(*peers, [client.local_addr().unwrap().to_string()]);
    }

    #[test]
    fn blocking_threads_do_not_inherit_the_shard_pin() {
        if ring_runtime().is_none() {
            return;
        }
        // A new runtime has no idle blocking thread, so this request creates one.
        let server = TestServer::start(compio_conf());
        let mut client = server.connect();

        let response = call(&mut client, &request(CPUS, 1, b""));

        let expected = format!("{:?}", allowed_cpus().unwrap());
        assert_eq!(response.data.as_slice(), expected.as_bytes());
    }

    #[test]
    fn async_handler_runs_on_tokio() {
        if ring_runtime().is_none() {
            return;
        }
        let server = TestServer::start(compio_conf());
        let mut client = server.connect();

        for req_id in 1..=3 {
            let response = call(&mut client, &request(ASYNC, req_id, b""));
            assert_eq!(response.req_id(), req_id);
            assert!(response.is_success());
        }
    }

    #[test]
    fn handler_errors_and_oversized_responses_keep_the_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_frame_size = 4096;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        for (code, expected) in [(FAIL, "handler failure"), (BIG, "over the 4096 byte limit")] {
            let response = call(&mut client, &request(code, 7, b""));
            assert_eq!(response.req_id(), 7);
            assert_eq!(response.response_status(), ResponseStatus::Error);
            let error = response.to_error_msg();
            assert!(error.contains(expected), "{error}");
        }
        assert!(call(&mut client, &request(ECHO, 8, b"after")).is_success());
    }

    #[test]
    fn smallest_frame_limit_carries_a_full_response_and_an_error() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_frame_size = 1024;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        // The echoed frame is exactly as large as the limit.
        let mut full = request(ECHO, 1, b"");
        let data = vec![1; 1024 - HEAD_SIZE as usize - full.header_len()];
        full.data = DataSlice::Buffer(BytesMut::from(&data[..]));
        let response = call(&mut client, &full);
        assert!(response.is_success());
        assert_eq!(response.data.as_slice(), data);

        let response = call(&mut client, &request(BIG, 2, b""));
        assert_eq!(response.response_status(), ResponseStatus::Error);
        let error = response.to_error_msg();
        assert!(error.contains("over the 1024 byte limit"), "{error}");
    }

    #[test]
    fn oversized_request_closes_the_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_frame_size = 4096;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        let mut prefix = BytesMut::new();
        request(ECHO, 1, &[0; 8192]).encode_protocol(&mut prefix);
        client.write_all(&prefix).unwrap();

        assert_closed(&mut client);
        assert_eq!(server.probe.requests.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn idle_connection_survives_when_idle_close_is_disabled() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.close_idle = false;
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        for req_id in 1..=2 {
            thread::sleep(SHORT_TIMEOUT * 2);
            assert_eq!(
                call(&mut client, &request(ECHO, req_id, b"x")).req_id(),
                req_id
            );
        }
    }

    #[test]
    fn idle_connection_is_closed_when_idle_close_is_enabled() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.close_idle = true;
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        let server = TestServer::start(conf);
        let mut client = server.connect();
        assert!(call(&mut client, &request(ECHO, 1, b"x")).is_success());

        let idle_since = Instant::now();
        assert_closed(&mut client);
        assert!(idle_since.elapsed() >= SHORT_TIMEOUT / 2);
        assert!(idle_since.elapsed() < WAIT / 2);
    }

    #[test]
    fn split_heartbeats_do_not_keep_an_idle_connection_open() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.close_idle = true;
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        let server = TestServer::start(conf);
        let mut client = server.connect();
        client.set_nodelay(true).unwrap();
        assert!(call(&mut client, &request(ECHO, 1, b"x")).is_success());

        // Each heartbeat is part way through whenever the watchdog wakes.
        let mut heartbeat = BytesMut::new();
        Message::heartbeat().encode(&mut heartbeat).unwrap();
        let (first, rest) = heartbeat.split_at(heartbeat.len() / 2);
        thread::sleep(SHORT_TIMEOUT / 2);
        for _ in 0..4 {
            thread::sleep(SHORT_TIMEOUT / 5);
            // Fails once the server has closed the connection.
            let _ = client.write_all(first);
            thread::sleep(SHORT_TIMEOUT * 3 / 5);
            let _ = client.write_all(rest);
        }

        client
            .set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        let read = client.read(&mut [0]);
        let open = matches!(&read, Err(e) if e.kind() == ErrorKind::WouldBlock);
        assert!(!open, "the idle connection is still open");
    }

    #[test]
    fn partial_frame_expires_without_reusing_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.close_idle = false;
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        let mut encoded = BytesMut::new();
        request(ECHO, 1, b"payload").encode(&mut encoded).unwrap();
        let started = Instant::now();
        client.write_all(&encoded[..PROTOCOL_USIZE + 2]).unwrap();

        assert_closed(&mut client);
        assert!(started.elapsed() >= SHORT_TIMEOUT);
        assert_eq!(server.probe.requests.load(Ordering::SeqCst), 0);
    }

    /// The last bytes can reach the reader before the watchdog has run. No
    /// watchdog runs here, so only the reader can notice the deadline.
    #[test]
    fn a_request_completed_after_its_deadline_is_not_handled() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let conf = compio_conf();
        let probe = Arc::new(Probe::default());
        let rt = Arc::new(conf.create_runtime());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let server = listener.accept().unwrap().0;
        let mut encoded = BytesMut::new();
        request(ECHO, 1, b"late").encode(&mut encoded).unwrap();
        client.write_all(&encoded[..4]).unwrap();
        let sender = thread::spawn(move || {
            thread::sleep(SHORT_TIMEOUT * 2);
            client.write_all(&encoded[4..]).unwrap();
            client
        });
        let settings = ConnectionSettings {
            max_frame_size: conf.compio.max_frame_size,
            timeout: SHORT_TIMEOUT,
            close_idle: false,
            read_ops: conf.compio.max_read_ops_per_shard,
            read_bytes: conf.compio.read_bytes().unwrap(),
            stall_limit: STALL_LIMIT,
            splice_pipes: 0,
            idle_pipe_bytes: 0,
            linked_splice: false,
            stage_metrics: false,
        };

        let result = runtime.block_on(async {
            server.set_nonblocking(true).unwrap();
            let stream = compio::net::TcpStream::from_std(server).unwrap();
            let progress = CompioReadProgress::new();
            let handler = Arc::new(Handler(probe.clone()));
            let stop = CancellationToken::new();
            let served = serve_requests(stream, handler, rt, settings, &progress, stop);
            compio::time::timeout(WAIT, served).await
        });

        let error = result.expect("the request was handled").unwrap_err();
        assert!(error.to_string().contains("after its deadline"), "{error}");
        assert_eq!(probe.requests.load(Ordering::SeqCst), 0);
        sender.join().unwrap();
    }

    #[test]
    fn a_slow_handler_is_not_a_receive_timeout() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.close_idle = true;
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        let server = TestServer::start(conf);
        let mut client = server.connect();

        assert!(call(&mut client, &request(SLOW, 1, b"x")).is_success());
    }

    #[test]
    fn many_busy_connections_share_one_shard() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        // Attaching is bounded by this queue; waking finished requests is not.
        conf.compio.command_capacity = 4;
        let server = TestServer::start(conf);

        let mut clients = Vec::new();
        for _ in 0..48 {
            let mut client = server.connect();
            // A round trip per connection keeps the attach queue short.
            assert!(call(&mut client, &request(ECHO, 0, b"")).is_success());
            clients.push(client);
        }
        let workers: Vec<_> = clients
            .into_iter()
            .map(|mut client| {
                thread::spawn(move || {
                    for req_id in 1..=20 {
                        let code = if req_id % 2 == 0 { ECHO } else { ASYNC };
                        let response = call(&mut client, &request(code, req_id, b"load"));
                        assert_eq!(response.req_id(), req_id);
                        assert!(response.is_success());
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(server.probe.requests.load(Ordering::SeqCst), 48 * 21);
    }

    #[test]
    fn a_half_closed_peer_gets_the_whole_response() {
        if ring_runtime().is_none() {
            return;
        }
        let server = TestServer::start(compio_conf());
        let mut client = server.connect();
        // Too large to sit in the socket buffers, so the server is still writing
        // it after the read side is closed.
        let payload = vec![7; 8 * 1024 * 1024];
        send(&mut client, &request(ECHO, 1, &payload));
        client.shutdown(std::net::Shutdown::Write).unwrap();
        thread::sleep(Duration::from_millis(200));

        let mut response = Vec::new();
        client.read_to_end(&mut response).unwrap();
        assert!(
            response.len() > payload.len(),
            "got {} bytes",
            response.len()
        );
        assert!(response.ends_with(&payload));
    }

    #[test]
    fn a_connection_over_the_limit_is_closed() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_connections_per_shard = 1;
        let server = TestServer::start(conf);
        let mut first = server.connect();
        assert!(call(&mut first, &request(ECHO, 1, b"x")).is_success());

        // A connection reaches a shard, or is refused, with its first request.
        // The request is never read, so the close can arrive as a reset.
        let mut second = server.connect();
        send(&mut second, &request(ECHO, 1, b"x"));
        // `read_to_end` retries a read that a signal interrupted.
        match second.read_to_end(&mut Vec::new()) {
            Ok(read) => assert_eq!(read, 0, "the connection was served"),
            Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset, "{e}"),
        }
        assert!(call(&mut first, &request(ECHO, 2, b"x")).is_success());
    }

    #[test]
    fn rpc_server_stop_waits_for_compio_shards() {
        if ring_runtime().is_none() {
            return;
        }
        let probe = Arc::new(Probe::default());
        let conf = compio_conf();
        let addr = format!("127.0.0.1:{}", conf.port);
        let service = Service {
            probe: probe.clone(),
            concurrent: false,
        };
        let server = RpcServer::new(conf, service);
        let rt = server.clone_rt();
        let stop = server.stop_handle();
        let finished_before_hooks = probe.clone();
        let hook_saw_it = Arc::new(AtomicBool::new(false));
        let seen = hook_saw_it.clone();
        server.add_shutdown_hook(move || {
            let finished = finished_before_hooks.slow_finished.load(Ordering::SeqCst);
            seen.store(finished, Ordering::SeqCst);
        });
        let mut listener = server.start();
        rt.block_on(listener.wait_startup()).unwrap();

        let mut client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(WAIT)).unwrap();
        send(&mut client, &request(SLOW, 1, b"x"));
        let deadline = Instant::now() + WAIT;
        while !probe.slow_started.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the request never started");
            thread::sleep(Duration::from_millis(5));
        }

        stop.notify_one();
        rt.block_on(listener.wait_stop()).unwrap();

        // The connection task was still waiting for its handler.
        assert!(hook_saw_it.load(Ordering::SeqCst));
        assert_eq!(receive(&mut client).req_id(), 1);
        assert_closed(&mut client);
    }

    #[test]
    fn stopping_answers_only_the_request_in_hand() {
        if ring_runtime().is_none() {
            return;
        }
        let probe = Arc::new(Probe::default());
        let conf = compio_conf();
        let addr = format!("127.0.0.1:{}", conf.port);
        let service = Service {
            probe: probe.clone(),
            concurrent: false,
        };
        let server = RpcServer::new(conf, service);
        let rt = server.clone_rt();
        let stop = server.stop_handle();
        let mut listener = server.start();
        rt.block_on(listener.wait_startup()).unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(WAIT)).unwrap();

        // Too large to sit in the socket buffers, so it is cut off if the
        // connection is reset or closed before the client has read it all.
        let payload = vec![7; 8 * 1024 * 1024];
        send(&mut client, &request(SLOW, 1, &payload));
        // These wait in the server's receive buffer behind it.
        for req_id in 2..=20 {
            send(&mut client, &request(ECHO, req_id, b"queued"));
        }
        let deadline = Instant::now() + WAIT;
        while !probe.slow_started.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the request never started");
            thread::sleep(Duration::from_millis(5));
        }

        stop.notify_one();
        let reader = thread::spawn(move || {
            let response = receive(&mut client);
            assert_closed(&mut client);
            response
        });
        rt.block_on(listener.wait_stop()).unwrap();

        let response = reader.join().unwrap();
        assert_eq!(response.req_id(), 1);
        assert_eq!(response.data.as_slice(), payload);
        assert_eq!(probe.requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn stopping_closes_idle_connections() {
        if ring_runtime().is_none() {
            return;
        }
        let conf = compio_conf();
        let addr = format!("127.0.0.1:{}", conf.port);
        let server = RpcServer::new(conf, Service::default());
        let rt = server.clone_rt();
        let stop = server.stop_handle();
        let mut listener = server.start();
        rt.block_on(listener.wait_startup()).unwrap();
        // Part way through a request. Connected first, so it has been accepted
        // by the time the next connection is answered.
        let mut partial = TcpStream::connect(&addr).unwrap();
        partial.set_read_timeout(Some(WAIT)).unwrap();
        let mut encoded = BytesMut::new();
        request(ECHO, 1, b"x").encode(&mut encoded).unwrap();
        partial.write_all(&encoded[..PROTOCOL_USIZE]).unwrap();
        // This one sends no first request, so no runtime serves it yet.
        let mut silent = TcpStream::connect(&addr).unwrap();
        silent.set_read_timeout(Some(WAIT)).unwrap();
        // Accepted after them, so the server holds all three once this is answered.
        let mut client = TcpStream::connect(&addr).unwrap();
        client.set_read_timeout(Some(WAIT)).unwrap();
        assert!(call(&mut client, &request(ECHO, 1, b"x")).is_success());

        let started = Instant::now();
        stop.notify_one();
        rt.block_on(listener.wait_stop()).unwrap();

        // None is waited for until the shard's grace period ends.
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_closed(&mut client);
        assert_closed(&mut partial);
        assert_closed(&mut silent);
    }

    /// The error `run` returns for a server that must not start.
    fn startup_error(conf: ServerConf, service: Service) -> String {
        let server = RpcServer::new(conf, service);
        let run = async { tokio::time::timeout(WAIT, server.run()).await };
        let result = server.clone_rt().block_on(run).expect("the server started");
        result.unwrap_err().to_string()
    }

    #[test]
    fn the_server_does_not_start_when_its_shards_cannot() {
        let mut conf = compio_conf();
        // Passes validation but is outside every affinity mask.
        conf.compio.cpus = vec![usize::MAX];
        let port = conf.port;

        let error = startup_error(conf, Service::default());

        assert!(error.contains("cannot serve on Compio shards"), "{error}");
        assert!(NetUtils::take_held_listener(port).is_some(), "it bound");
    }

    #[test]
    fn a_concurrent_service_cannot_use_compio() {
        let service = Service {
            concurrent: true,
            ..Default::default()
        };

        let error = startup_error(compio_conf(), service);

        assert!(error.contains("dispatches concurrently"), "{error}");
    }

    #[test]
    fn a_startup_failure_reaches_the_startup_listener() {
        let mut conf = compio_conf();
        conf.compio.cpus = vec![usize::MAX];
        let server = RpcServer::new(conf, Service::default());
        let rt = server.clone_rt();

        let mut listener = server.start();

        let started = async { tokio::time::timeout(WAIT, listener.wait_startup()).await };
        let result = rt.block_on(started).expect("startup was never reported");
        assert!(result.is_err());
    }

    #[test]
    fn invalid_settings_stop_the_server_before_it_binds() {
        let mut conf = compio_conf();
        conf.compio.ring_capacity = 0;
        let port = conf.port;
        let server = RpcServer::new(conf, Service::default());

        let error = server.clone_rt().block_on(server.run()).unwrap_err();

        assert!(error.to_string().contains("compio.ring_capacity"));
        assert!(NetUtils::take_held_listener(port).is_some(), "it bound");
    }

    /// A connection that starts with this is served on Tokio by `ShardService`.
    const TOKIO_FIRST: i8 = 31;
    /// Taken on the shard by `ShardHandler`; every other code is given back.
    const LOCAL: i8 = 11;
    const LOCAL_FAIL: i8 = 12;
    const LOCAL_BIG: i8 = 13;
    const REFUSE_COMPLETION: i8 = 14;
    /// Its response does not fit in the socket buffers.
    const LOCAL_HUGE: i8 = 15;
    /// Leaves a resource in the connection state.
    const HOLD: i8 = 16;
    /// The same, and then never finishes.
    const HOLD_AND_HANG: i8 = 17;
    /// A request with this payload makes `compio_abort_pending` fail.
    const REFUSE_ABORT: &[u8] = b"refuse abort";
    /// Attaches the file named by the request data to the connection.
    const ATTACH: i8 = 18;
    /// Reads `FILE_RANGE` of the attached file.
    const READ: i8 = 19;
    const FILE_RANGE: (u64, usize) = (64 * 1024, 128 * 1024);
    /// Takes all of the smallest byte budget a shard may have, and answers with
    /// half of it, as much as a frame can carry.
    const READ_BUDGET: i8 = 20;
    const BUDGET: usize = 32 * 1024 * 1024;

    #[derive(Default)]
    struct ShardProbe {
        /// Requests offered to `compio_handle`, so received by a shard.
        offered: AtomicUsize,
        forwarded: AtomicUsize,
        completed: Mutex<Vec<bool>>,
        aborted: Mutex<Vec<(Option<i64>, String)>>,
        /// The thread that dropped each `Held`.
        released: Mutex<Vec<String>>,
    }

    /// A resource in the connection state, such as an open block.
    struct Held(Arc<ShardProbe>);

    impl Drop for Held {
        fn drop(&mut self) {
            let thread = thread::current().name().unwrap_or_default().to_string();
            self.0.released.lock().unwrap().push(thread);
        }
    }

    #[derive(Default)]
    struct ShardState {
        _held: Option<Held>,
        requests: usize,
        pending: Option<i64>,
        refuse_completion: bool,
        refuse_abort: bool,
    }

    /// Splices as many bytes of the attached file as the request's data says,
    /// from offset 1.
    const SPLICE: i8 = 21;
    /// [`SPLICE`] with a linked pair.
    const LINK: i8 = 22;

    struct ShardHandler(Arc<ShardProbe>);

    impl MessageHandler for ShardHandler {
        type Error = CommonErrorExt;
        type CompioState = ShardState;

        fn handle(&self, msg: &Message) -> Result<Message, Self::Error> {
            self.0.forwarded.fetch_add(1, Ordering::SeqCst);
            Ok(msg.success())
        }

        #[allow(clippy::manual_async_fn)]
        fn compio_handle(
            &self,
            msg: Message,
            io: &CompioConnectionIo,
            state: &mut ShardState,
        ) -> impl Future<Output = Result<CompioDispatch, Self::Error>> {
            async move {
                self.0.offered.fetch_add(1, Ordering::SeqCst);
                state.requests += 1;
                state.refuse_abort = msg.data.as_slice() == REFUSE_ABORT;
                let response = match msg.code() {
                    LOCAL => {
                        let thread = thread::current();
                        let text = format!("{} {}", thread.name().unwrap(), state.requests);
                        let data = DataSlice::Buffer(BytesMut::from(text.as_bytes()));
                        msg.success_with_data(None, data)
                    }
                    LOCAL_FAIL => {
                        state.pending = Some(msg.req_id());
                        return Err(CommonErrorExt::from("shard failure".to_string()));
                    }
                    LOCAL_BIG => {
                        state.pending = Some(msg.req_id());
                        let data = DataSlice::Buffer(BytesMut::zeroed(8 * 1024));
                        msg.success_with_data(None, data)
                    }
                    LOCAL_HUGE => {
                        let data = DataSlice::Buffer(BytesMut::zeroed(8 * 1024 * 1024));
                        msg.success_with_data(None, data)
                    }
                    REFUSE_COMPLETION => {
                        state.refuse_completion = true;
                        msg.success()
                    }
                    HOLD => {
                        state._held = Some(Held(self.0.clone()));
                        msg.success()
                    }
                    HOLD_AND_HANG => {
                        state._held = Some(Held(self.0.clone()));
                        std::future::pending().await
                    }
                    ATTACH => {
                        let path = String::from_utf8_lossy(msg.data.as_slice()).into_owned();
                        io.attach_file(std::fs::File::open(path).unwrap());
                        msg.success()
                    }
                    READ => {
                        let (offset, len) = FILE_RANGE;
                        let data = io.read_local_file(offset, len, len).await?;
                        msg.success_with_data(None, DataSlice::Buffer(data))
                    }
                    READ_BUDGET => {
                        let data = io.read_local_file(0, BUDGET / 2, BUDGET).await?;
                        msg.success_with_data(None, DataSlice::Buffer(data))
                    }
                    SPLICE => {
                        let len = String::from_utf8_lossy(msg.data.as_slice());
                        let len = len.parse().unwrap();
                        let staged = io.splice_local_file(&msg.success(), 1, len).await?;
                        return Ok(CompioDispatch::Splice(staged.expect("spliced")));
                    }
                    LINK => {
                        let len = String::from_utf8_lossy(msg.data.as_slice());
                        let len = len.parse().unwrap();
                        let staged = io.link_local_file(&msg.success(), 1, len).await?;
                        return Ok(CompioDispatch::Splice(staged.expect("linked")));
                    }
                    _ => return Ok(CompioDispatch::Forward(msg)),
                };
                Ok(CompioDispatch::Handled(response))
            }
        }

        fn compio_complete(&self, result: &IOResult<()>, state: &mut ShardState) -> IOResult<()> {
            self.0.completed.lock().unwrap().push(result.is_ok());
            if state.refuse_completion {
                return Err(IOError::create("completion refused"));
            }
            Ok(())
        }

        fn compio_abort_pending(&self, error: &IOError, state: &mut ShardState) -> IOResult<()> {
            let aborted = (state.pending.take(), error.to_string());
            self.0.aborted.lock().unwrap().push(aborted);
            if state.refuse_abort {
                return Err(IOError::create("abort refused"));
            }
            Ok(())
        }
    }

    struct ShardService(Arc<ShardProbe>);

    impl HandlerService for ShardService {
        type Item = ShardHandler;

        fn get_message_handler(&self, _state: Option<ConnState>) -> Self::Item {
            ShardHandler(self.0.clone())
        }

        fn compio_accepts(&self, first: &crate::message::Protocol) -> bool {
            first.code != TOKIO_FIRST
        }
    }

    /// Stopped when dropped, like `TestServer`.
    struct ShardServer {
        addr: SocketAddr,
        probe: Arc<ShardProbe>,
        server: Arc<RpcServer<ShardService>>,
        running: Option<thread::JoinHandle<()>>,
    }

    impl ShardServer {
        fn start(conf: ServerConf) -> Self {
            let probe = Arc::new(ShardProbe::default());
            let addr = format!("127.0.0.1:{}", conf.port).parse().unwrap();
            let server = Arc::new(RpcServer::new(conf, ShardService(probe.clone())));
            let running = run_in_thread(&server);
            Self {
                addr,
                probe,
                server,
                running: Some(running),
            }
        }

        fn connect(&self) -> TcpStream {
            let stream = TcpStream::connect(self.addr).unwrap();
            stream.set_read_timeout(Some(WAIT)).unwrap();
            stream
        }
    }

    impl Drop for ShardServer {
        fn drop(&mut self) {
            stop_and_join(&self.server, self.running.take().unwrap());
        }
    }

    #[test]
    fn a_handled_request_never_reaches_the_runtime() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let mut first = server.connect();
        let mut second = server.connect();

        // Each connection keeps its own state on the shard thread.
        let served = |client: &mut TcpStream| {
            let response = call(client, &request(LOCAL, 1, b""));
            let text = String::from_utf8(response.data.as_slice().to_vec()).unwrap();
            let (thread, count) = text.split_once(' ').unwrap();
            assert!(thread.starts_with("orpc-compio-"), "{thread}");
            count.to_string()
        };
        assert_eq!(served(&mut first), "1");
        assert_eq!(served(&mut first), "2");
        assert_eq!(served(&mut second), "1");
        assert_eq!(server.probe.forwarded.load(Ordering::SeqCst), 0);

        // A given-back request owes no completion. Requests of one connection are
        // served in order, so the earlier completions have run once it answers.
        assert!(call(&mut first, &request(ECHO, 2, b"")).is_success());
        assert!(call(&mut second, &request(ECHO, 2, b"")).is_success());
        assert_eq!(server.probe.forwarded.load(Ordering::SeqCst), 2);
        assert_eq!(*server.probe.completed.lock().unwrap(), [true; 3]);
        assert!(server.probe.aborted.lock().unwrap().is_empty());
    }

    #[test]
    fn the_first_request_chooses_the_runtime_of_a_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let probe = &server.probe;

        // Refused by the service, so this connection never reaches a shard, not
        // even for the requests the handler would take there.
        let mut on_tokio = server.connect();
        for (req_id, code) in [(1, TOKIO_FIRST), (2, LOCAL), (3, ECHO)] {
            let response = call(&mut on_tokio, &request(code, req_id, b""));
            assert_eq!(response.req_id(), req_id);
            assert!(response.is_success());
            assert!(response.data.is_empty(), "served on a shard");
        }
        assert_eq!(probe.offered.load(Ordering::SeqCst), 0);
        assert_eq!(probe.forwarded.load(Ordering::SeqCst), 3);
        assert!(probe.completed.lock().unwrap().is_empty());

        // Accepted, so it stays on its shard: a later request the service would
        // have refused is given back to Tokio, and the connection does not move.
        let mut on_shard = server.connect();
        for (req_id, code) in [(1, LOCAL), (2, TOKIO_FIRST), (3, LOCAL)] {
            let response = call(&mut on_shard, &request(code, req_id, b""));
            assert_eq!(response.req_id(), req_id);
            assert!(response.is_success());
            assert_eq!(response.data.is_empty(), code == TOKIO_FIRST);
        }
        assert_eq!(probe.offered.load(Ordering::SeqCst), 3);
        assert_eq!(probe.forwarded.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn a_first_request_sent_in_pieces_still_chooses_the_runtime() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        for (code, offered) in [(LOCAL, 1), (TOKIO_FIRST, 1)] {
            let mut client = server.connect();
            client.set_nodelay(true).unwrap();
            let mut encoded = BytesMut::new();
            request(code, 1, b"").encode(&mut encoded).unwrap();
            for piece in encoded.chunks(PROTOCOL_USIZE / 2) {
                client.write_all(piece).unwrap();
                thread::sleep(Duration::from_millis(20));
            }

            assert!(receive(&mut client).is_success());
            assert_eq!(server.probe.offered.load(Ordering::SeqCst), offered);
        }
    }

    #[test]
    fn abandoned_pending_transaction_is_aborted_on_handler_error() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let mut client = server.connect();

        let response = call(&mut client, &request(LOCAL_FAIL, 5, b""));
        assert_eq!(response.req_id(), 5);
        assert_eq!(response.response_status(), ResponseStatus::Error);
        assert!(response.to_error_msg().contains("shard failure"));
        assert!(call(&mut client, &request(ECHO, 6, b"")).is_success());

        let aborted = server.probe.aborted.lock().unwrap();
        assert_eq!(aborted.len(), 1);
        assert_eq!(aborted[0].0, Some(5));
        assert!(aborted[0].1.contains("shard failure"), "{}", aborted[0].1);
        assert!(server.probe.completed.lock().unwrap().is_empty());
    }

    #[test]
    fn an_oversized_shard_response_is_aborted_not_completed() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_frame_size = 4096;
        let server = ShardServer::start(conf);
        let mut client = server.connect();

        let response = call(&mut client, &request(LOCAL_BIG, 9, b""));
        assert_eq!(response.response_status(), ResponseStatus::Error);
        assert!(response.to_error_msg().contains("over the 4096 byte limit"));
        assert!(call(&mut client, &request(ECHO, 10, b"")).is_success());

        let aborted = server.probe.aborted.lock().unwrap();
        assert_eq!(aborted.len(), 1);
        assert_eq!(aborted[0].0, Some(9));
        assert!(server.probe.completed.lock().unwrap().is_empty());
    }

    #[test]
    fn a_shard_response_as_large_as_the_limit_is_completed() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        // The response to `LOCAL_BIG` has no header.
        conf.compio.max_frame_size = HEAD_SIZE as usize + 8 * 1024;
        let server = ShardServer::start(conf);
        let mut client = server.connect();

        let response = call(&mut client, &request(LOCAL_BIG, 9, b""));
        assert!(response.is_success());
        assert_eq!(response.data_len(), 8 * 1024);
        // Answered after the first request's completion has run.
        assert!(call(&mut client, &request(ECHO, 10, b"")).is_success());

        assert_eq!(*server.probe.completed.lock().unwrap(), [true]);
        assert!(server.probe.aborted.lock().unwrap().is_empty());
    }

    #[test]
    fn a_failed_completion_closes_the_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let mut client = server.connect();

        assert!(call(&mut client, &request(REFUSE_COMPLETION, 1, b"")).is_success());

        assert_closed(&mut client);
    }

    #[test]
    fn a_response_that_cannot_be_sent_is_completed_as_failed() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let mut client = server.connect();
        send(&mut client, &request(LOCAL_HUGE, 1, b""));
        // The response has started. Closing with the rest unread resets the
        // connection while it is being written.
        client.read_exact(&mut [0; 1]).unwrap();
        drop(client);

        let deadline = Instant::now() + WAIT;
        while server.probe.completed.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "the request was not completed");
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(*server.probe.completed.lock().unwrap(), [false]);
    }

    #[test]
    fn a_failed_abort_closes_the_connection() {
        if ring_runtime().is_none() {
            return;
        }
        let mut conf = compio_conf();
        conf.compio.max_frame_size = 4096;
        let server = ShardServer::start(conf);

        // Aborted because the handler failed, and because its response is too
        // large. No error response is sent in either case.
        for code in [LOCAL_FAIL, LOCAL_BIG] {
            let mut client = server.connect();
            send(&mut client, &request(code, 1, REFUSE_ABORT));
            assert_closed(&mut client);
        }
        assert_eq!(server.probe.aborted.lock().unwrap().len(), 2);
    }

    /// Wait until `probe` has seen one resource released, on its shard.
    fn assert_released_once(probe: &ShardProbe) {
        let deadline = Instant::now() + WAIT;
        while probe.released.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "the state was not dropped");
            thread::sleep(Duration::from_millis(5));
        }
        let released = probe.released.lock().unwrap();
        assert_eq!(released.len(), 1);
        assert!(released[0].starts_with("orpc-compio-"), "{released:?}");
    }

    #[test]
    fn connection_state_is_dropped_when_the_peer_closes() {
        if ring_runtime().is_none() {
            return;
        }
        let server = ShardServer::start(compio_conf());
        let mut client = server.connect();

        // Kept between requests, and dropped only with the connection.
        assert!(call(&mut client, &request(HOLD, 1, b"")).is_success());
        assert!(call(&mut client, &request(LOCAL, 2, b"")).is_success());
        assert!(server.probe.released.lock().unwrap().is_empty());
        drop(client);

        assert_released_once(&server.probe);
    }

    #[test]
    fn connection_state_is_dropped_when_a_receive_times_out() {
        if ring_runtime().is_none() {
            return;
        }
        // An idle connection, and one that stalls inside a frame.
        for close_idle in [true, false] {
            let mut conf = compio_conf();
            conf.close_idle = close_idle;
            conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
            let server = ShardServer::start(conf);
            let mut client = server.connect();
            assert!(call(&mut client, &request(HOLD, 1, b"")).is_success());
            if !close_idle {
                client.write_all(&[0; 2]).unwrap();
            }

            assert_closed(&mut client);

            assert_released_once(&server.probe);
        }
    }

    /// Takes as long as the grace period of a stopping shard.
    #[test]
    fn connection_state_is_dropped_by_a_forced_stop() {
        if ring_runtime().is_none() {
            return;
        }
        let probe = Arc::new(ShardProbe::default());
        let conf = compio_conf();
        let addr = format!("127.0.0.1:{}", conf.port);
        let server = RpcServer::new(conf, ShardService(probe.clone()));
        let rt = server.clone_rt();
        let stop = server.stop_handle();
        let mut listener = server.start();
        rt.block_on(listener.wait_startup()).unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        send(&mut client, &request(HOLD_AND_HANG, 1, b""));
        let deadline = Instant::now() + WAIT;
        while probe.offered.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the request never started");
            thread::sleep(Duration::from_millis(5));
        }

        stop.notify_one();
        rt.block_on(listener.wait_stop()).unwrap();

        // The drop is all the handler gets for the request that was running.
        assert_released_once(&probe);
        assert!(probe.completed.lock().unwrap().is_empty());
        assert!(probe.aborted.lock().unwrap().is_empty());
    }

    #[test]
    fn a_handler_reads_a_file_on_the_shard() {
        if ring_runtime().is_none() {
            return;
        }
        let content: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        let path = temp_file(&content);
        let server = ShardServer::start(compio_conf());
        let mut client = server.connect();

        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());
        assert!(call(&mut client, &attach).is_success());
        let (offset, len) = FILE_RANGE;
        for req_id in 2..=3 {
            let response = call(&mut client, &request(READ, req_id, b""));
            assert!(response.is_success());
            assert_eq!(response.data.as_slice(), &content[offset as usize..][..len]);
        }

        // The file belongs to the connection that attached it.
        let response = call(&mut server.connect(), &request(READ, 4, b""));
        assert_eq!(response.response_status(), ResponseStatus::Error);
        assert!(response.to_error_msg().contains("no file is attached"));
        assert_eq!(server.probe.forwarded.load(Ordering::SeqCst), 0);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_sent_response_returns_its_budget_while_the_connection_stays_open() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![1; BUDGET / 2]);
        let mut conf = compio_conf();
        conf.compio.max_read_bytes_per_shard = "32MB".to_string();
        let server = ShardServer::start(conf);
        let (mut first, mut second) = (server.connect(), server.connect());

        // Each read takes the whole budget, and the first connection stays idle.
        for client in [&mut first, &mut second] {
            let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());
            assert!(call(client, &attach).is_success());
            let response = call(client, &request(READ_BUDGET, 2, b""));
            assert_eq!(response.data_len(), BUDGET / 2);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_peer_that_does_not_take_its_response_is_closed_and_frees_the_budget() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![1; BUDGET / 2]);
        let mut conf = compio_conf();
        conf.timeout_ms = SHORT_TIMEOUT.as_millis() as u64;
        conf.compio.max_read_bytes_per_shard = "32MB".to_string();
        let server = ShardServer::start(conf);
        let attached = |client: &mut TcpStream| {
            let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());
            assert!(call(client, &attach).is_success());
        };
        let (mut stalled, mut other) = (server.connect(), server.connect());
        attached(&mut stalled);
        attached(&mut other);

        // Too large for the socket buffers, and never read.
        send(&mut stalled, &request(READ_BUDGET, 2, b""));
        thread::sleep(Duration::from_millis(100));
        let started = Instant::now();
        let response = call(&mut other, &request(READ_BUDGET, 3, b""));

        assert_eq!(response.data_len(), BUDGET / 2);
        assert!(
            started.elapsed() > Duration::from_millis(100),
            "did not wait"
        );
        // Answered in order, so the earlier completions have run.
        assert!(call(&mut other, &request(ECHO, 4, b"")).is_success());
        let completed = server.probe.completed.lock().unwrap().clone();
        assert_eq!(completed, [true, true, false, true]);
        std::fs::remove_file(path).unwrap();
    }

    /// Serve one connection of the shard handler for each of `clients` on this
    /// thread, while the clients run on threads of their own. The connections
    /// share a budget of `read_bytes`, and their socket buffers are small, so
    /// responses go out in pieces. Returns how serving each of them ended.
    fn serve_clients(
        probe: &Arc<ShardProbe>,
        read_bytes: usize,
        timeout: Duration,
        stall_limit: Duration,
        clients: Vec<Box<dyn FnOnce(TcpStream) + Send>>,
    ) -> Vec<IOResult<()>> {
        let runtime = ring_runtime().unwrap();
        let conf = compio_conf();
        let rt = Arc::new(conf.create_runtime());
        let settings = ConnectionSettings {
            max_frame_size: conf.compio.max_frame_size,
            timeout,
            close_idle: false,
            read_ops: conf.compio.max_read_ops_per_shard,
            read_bytes,
            stall_limit,
            splice_pipes: 2,
            idle_pipe_bytes: idle_bytes_per_shard(1),
            linked_splice: false,
            stage_metrics: false,
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut streams = Vec::new();
        let mut threads = Vec::new();
        for client in clients {
            let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            stream.set_read_timeout(Some(WAIT)).unwrap();
            SockRef::from(&stream)
                .set_recv_buffer_size(64 * 1024)
                .unwrap();
            let server = listener.accept().unwrap().0;
            SockRef::from(&server)
                .set_send_buffer_size(64 * 1024)
                .unwrap();
            server.set_nonblocking(true).unwrap();
            streams.push(server);
            threads.push(thread::spawn(move || client(stream)));
        }

        let served = runtime.block_on(async {
            let served = streams.into_iter().map(|server| {
                let (rt, probe) = (rt.clone(), probe.clone());
                async move {
                    let stream = compio::net::TcpStream::from_std(server).unwrap();
                    let progress = CompioReadProgress::new();
                    let handler = Arc::new(ShardHandler(probe));
                    let stop = CancellationToken::new();
                    serve_requests(stream, handler, rt, settings, &progress, stop).await
                }
            });
            compio::time::timeout(WAIT, futures::future::join_all(served)).await
        });
        for thread in threads {
            thread.join().unwrap();
        }
        served.expect("serving did not end")
    }

    /// Take up to `len` bytes in 64 pieces, one every 20ms: in 1.3s or more.
    /// Returns how many there were.
    fn take_slowly(stream: &mut TcpStream, len: usize) -> usize {
        let mut piece = vec![0; len.div_ceil(64)];
        let mut taken = 0;
        while taken < len {
            let wanted = piece.len().min(len - taken);
            if stream.read_exact(&mut piece[..wanted]).is_err() {
                break;
            }
            taken += wanted;
            thread::sleep(Duration::from_millis(20));
        }
        taken
    }

    fn attach_file(client: &mut TcpStream, path: &std::path::Path) {
        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());
        assert!(call(client, &attach).is_success());
    }

    /// The bytes of a `READ_BUDGET` response, which has no header.
    const BUDGET_FRAME: usize = PROTOCOL_USIZE + BUDGET / 2;

    /// A client that asks for the whole budget once another one holds it.
    fn waiting_client(
        file: std::path::PathBuf,
        within: Duration,
    ) -> Box<dyn FnOnce(TcpStream) + Send> {
        Box::new(move |mut client| {
            attach_file(&mut client, &file);
            thread::sleep(Duration::from_millis(150));
            let started = Instant::now();
            let response = call(&mut client, &request(READ_BUDGET, 2, b""));
            assert_eq!(response.data_len(), BUDGET / 2);
            let waited = started.elapsed();
            assert!(waited > Duration::from_millis(100), "did not wait");
            assert!(waited < within, "waited for {waited:?}");
        })
    }

    #[test]
    fn a_slow_peer_gets_a_response_that_takes_longer_than_the_timeout() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![1; BUDGET / 2]);
        let probe = Arc::new(ShardProbe::default());
        let file = path.clone();
        let slow = Box::new(move |mut client: TcpStream| {
            attach_file(&mut client, &file);
            send(&mut client, &request(READ_BUDGET, 2, b""));
            let started = Instant::now();
            assert_eq!(take_slowly(&mut client, BUDGET_FRAME), BUDGET_FRAME);
            assert!(started.elapsed() > SHORT_TIMEOUT * 3, "it was not slow");
        });

        let served = serve_clients(&probe, BUDGET, SHORT_TIMEOUT, STALL_LIMIT, vec![slow]);

        served.into_iter().for_each(|served| served.unwrap());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_stalled_peer_is_closed_early_only_if_reads_wait_for_its_budget() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![1; BUDGET / 2]);
        let stalled = |file: std::path::PathBuf, pause: Duration, expected: bool| {
            Box::new(move |mut client: TcpStream| {
                attach_file(&mut client, &file);
                send(&mut client, &request(READ_BUDGET, 2, b""));
                thread::sleep(pause);
                let whole = take_slowly(&mut client, BUDGET_FRAME) == BUDGET_FRAME;
                assert_eq!(whole, expected);
            }) as Box<dyn FnOnce(TcpStream) + Send>
        };

        // Nobody waits: it may pause for much longer than the stall limit.
        let probe = Arc::new(ShardProbe::default());
        let paused = stalled(path.clone(), SHORT_TIMEOUT * 3, true);
        let served = serve_clients(&probe, BUDGET, WAIT, SHORT_TIMEOUT, vec![paused]);
        served.into_iter().for_each(|served| served.unwrap());

        // A new thread has a shard budget of its own.
        let in_the_way = stalled(path.clone(), WAIT / 4, false);
        let waiting = waiting_client(path.clone(), WAIT / 4);
        let served = thread::spawn(move || {
            let probe = Arc::new(ShardProbe::default());
            serve_clients(
                &probe,
                BUDGET,
                WAIT,
                SHORT_TIMEOUT,
                vec![in_the_way, waiting],
            )
        });
        let served = served.join().unwrap();
        let error = served[0].as_ref().unwrap_err().to_string();
        assert!(error.contains("did not take"), "{error}");
        assert!(served[1].is_ok());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_slow_send_that_holds_up_reads_is_overdue_soon_after_the_timeout() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        const TIMEOUT: Duration = Duration::from_millis(1000);
        let path = temp_file(b"data");
        let settings = ConnectionSettings {
            max_frame_size: 1024,
            timeout: TIMEOUT,
            close_idle: false,
            read_ops: 1,
            read_bytes: 4,
            stall_limit: Duration::from_millis(800),
            stage_metrics: false,
            splice_pipes: 0,
            idle_pipe_bytes: 0,
            linked_splice: false,
        };
        // How long a send lasts when another read waits for its budget after `idle`.
        let overdue_after = |idle: Duration| {
            let path = &path;
            async move {
                let reads = Rc::new(ReadAdmission::new(1, 4));
                let io = CompioConnectionIo::new(reads.clone());
                io.attach_file(std::fs::File::open(path).unwrap());
                io.read_local_file(0, 4, 4).await.unwrap();

                let progress = SendProgress::new();
                let started = Instant::now();
                let taking = async {
                    loop {
                        progress.sent();
                        compio::time::sleep(Duration::from_millis(10)).await;
                    }
                };
                let waiting = async {
                    compio::time::sleep(idle).await;
                    reads.bytes(4).await
                };
                let others = futures::future::join(taking, waiting);
                let overdue = overdue_send(&progress, &io, settings);
                futures::pin_mut!(others, overdue);
                futures::future::select(overdue, others).await;
                started.elapsed()
            }
        };

        let (early, late) = runtime.block_on(async {
            let late = TIMEOUT + Duration::from_millis(100);
            futures::join!(overdue_after(Duration::ZERO), overdue_after(late))
        });
        for took in [early, late] {
            assert!(took >= TIMEOUT, "closed after {took:?}");
            assert!(took < TIMEOUT * 7 / 5, "closed after {took:?}");
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_slow_peer_that_holds_up_reads_has_the_timeout_for_its_response() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![1; BUDGET / 2]);
        let probe = Arc::new(ShardProbe::default());
        let waiting = waiting_client(path.clone(), WAIT / 2);
        let file = path.clone();
        let slow = Box::new(move |mut client: TcpStream| {
            attach_file(&mut client, &file);
            send(&mut client, &request(READ_BUDGET, 2, b""));
            assert!(take_slowly(&mut client, BUDGET_FRAME) < BUDGET_FRAME);
        });

        let served = serve_clients(
            &probe,
            BUDGET,
            SHORT_TIMEOUT * 2,
            STALL_LIMIT,
            vec![slow, waiting],
        );

        let error = served[0].as_ref().unwrap_err().to_string();
        assert!(error.contains("did not take"), "{error}");
        assert!(served[1].is_ok());
        std::fs::remove_file(path).unwrap();
    }

    /// Serve one connection of the shard handler, with splice on, on this
    /// thread while `client` talks to it on another. Its socket buffers are
    /// small, so a response goes out in pieces. Returns how serving ended.
    fn serve_spliced(
        runtime: &compio::runtime::Runtime,
        probe: &Arc<ShardProbe>,
        timeout: Duration,
        client: impl FnOnce(TcpStream) + Send + 'static,
    ) -> IOResult<()> {
        let conf = compio_conf();
        let rt = Arc::new(conf.create_runtime());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        let server = listener.accept().unwrap().0;
        SockRef::from(&server).set_send_buffer_size(4096).unwrap();
        server.set_nonblocking(true).unwrap();
        let client = thread::spawn(move || client(stream));
        let settings = ConnectionSettings {
            max_frame_size: conf.compio.max_frame_size,
            timeout,
            close_idle: false,
            read_ops: conf.compio.max_read_ops_per_shard,
            read_bytes: conf.compio.read_bytes().unwrap(),
            stall_limit: STALL_LIMIT,
            splice_pipes: 2,
            idle_pipe_bytes: idle_bytes_per_shard(1),
            linked_splice: false,
            stage_metrics: false,
        };

        let result = runtime.block_on(async {
            let stream = compio::net::TcpStream::from_std(server).unwrap();
            let progress = CompioReadProgress::new();
            let handler = Arc::new(ShardHandler(probe.clone()));
            let stop = CancellationToken::new();
            let served = serve_requests(stream, handler, rt, settings, &progress, stop);
            compio::time::timeout(WAIT, served).await
        });
        client.join().unwrap();
        result.expect("serving did not end")
    }

    /// Fits the largest pipe, also with pages of 64KB.
    const SPLICE_LEN: usize = 900 * 1024;

    fn spliced_file() -> (std::path::PathBuf, Vec<u8>) {
        let content: Vec<u8> = (0..SPLICE_LEN + 1).map(|i| (i % 251) as u8).collect();
        (temp_file(&content), content)
    }

    fn splice_request(req_id: i64) -> Message {
        splice_with(SPLICE, req_id)
    }

    fn splice_with(code: i8, req_id: i64) -> Message {
        request(code, req_id, SPLICE_LEN.to_string().as_bytes())
    }

    #[test]
    fn splice_response_round_trips_exact_external_payload() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());

        let served = serve_spliced(&runtime, &probe, WAIT, move |mut client| {
            assert!(call(&mut client, &attach).is_success());
            for req_id in 2..4 {
                send(&mut client, &splice_request(req_id));
                // Lets the server fill the socket and wait for room.
                thread::sleep(Duration::from_millis(100));
                let response = receive(&mut client);
                assert_eq!(response.req_id(), req_id);
                assert_eq!(response.data.as_slice(), &content[1..]);
            }
            // The stream is still in step.
            assert!(call(&mut client, &request(ECHO, 4, b"")).is_success());
        });

        served.unwrap();
        // The echo was forwarded, so the shard owes it no completion.
        assert_eq!(*probe.completed.lock().unwrap(), [true, true, true]);
        let pool = SplicePool::of_current_shard(2, 0, 0);
        assert_eq!(pool.idle_pipes(), 1, "the drained pipe is kept");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_half_closed_peer_gets_its_whole_spliced_response() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());

        let served = serve_spliced(&runtime, &probe, WAIT, move |mut client| {
            assert!(call(&mut client, &attach).is_success());
            send(&mut client, &splice_request(2));
            client.shutdown(std::net::Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(100));
            assert_eq!(receive(&mut client).data.as_slice(), &content[1..]);
            assert_closed(&mut client);
        });

        served.unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn stalled_socket_cancellation_awaits_operation_before_releasing_pipe() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, _) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());

        let served = serve_spliced(&runtime, &probe, SHORT_TIMEOUT, move |mut client| {
            assert!(call(&mut client, &attach).is_success());
            send(&mut client, &splice_request(2));
            // Takes nothing until the server has given up.
            thread::sleep(SHORT_TIMEOUT * 3);
        });

        let error = served.unwrap_err();
        assert!(error.to_string().contains("did not take"), "{error}");
        assert_eq!(*probe.completed.lock().unwrap(), [true, false]);
        let pool = SplicePool::of_current_shard(2, 0, 0);
        assert_eq!(pool.idle_pipes(), 0, "a pipe with bytes left is discarded");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_linked_response_whose_file_cannot_be_read_becomes_an_error_response() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let (path, content) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let file = path.clone();

        let served = serve_spliced(&runtime, &probe, WAIT, move |mut client| {
            attach_file(&mut client, &file);
            // The file ends before the range does: at once, or halfway.
            for (req_id, len) in [(2, 0), (3, SPLICE_LEN as u64 / 2)] {
                let file = std::fs::OpenOptions::new().write(true).open(&file);
                file.unwrap().set_len(len).unwrap();
                let response = call(&mut client, &splice_with(LINK, req_id));
                assert_eq!(response.req_id(), req_id);
                let error = response.check_error_ext::<CommonErrorExt>().unwrap_err();
                assert!(error.to_string().contains("Compio file read"), "{error}");
            }
            // The connection goes on, and serves the file once it is whole.
            std::fs::write(&file, &content).unwrap();
            let response = call(&mut client, &splice_with(LINK, 4));
            assert_eq!(response.req_id(), 4);
            assert_eq!(response.data.as_slice(), &content[1..]);
        });

        served.unwrap();
        // Only for the attach and the last read.
        assert_eq!(*probe.completed.lock().unwrap(), [true, true]);
        assert_eq!(probe.aborted.lock().unwrap().len(), 2);
        std::fs::remove_file(path).unwrap();
    }

    /// The bytes of a spliced response, which has no header.
    const SPLICE_FRAME: usize = PROTOCOL_USIZE + SPLICE_LEN;

    #[test]
    fn a_slow_peer_gets_a_spliced_response_that_takes_longer_than_the_timeout() {
        a_slow_peer_gets_its_response(SPLICE);
    }

    #[test]
    fn a_slow_peer_gets_a_linked_response_that_takes_longer_than_the_timeout() {
        a_slow_peer_gets_its_response(LINK);
    }

    fn a_slow_peer_gets_its_response(code: i8) {
        if ring_runtime().is_none() {
            return;
        }
        let (path, _) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let file = path.clone();
        let slow = Box::new(move |mut client: TcpStream| {
            attach_file(&mut client, &file);
            send(&mut client, &splice_with(code, 2));
            let started = Instant::now();
            assert_eq!(take_slowly(&mut client, SPLICE_FRAME), SPLICE_FRAME);
            assert!(started.elapsed() > SHORT_TIMEOUT * 3, "it was not slow");
        });

        let served = serve_clients(&probe, BUDGET, SHORT_TIMEOUT, STALL_LIMIT, vec![slow]);

        served.into_iter().for_each(|served| served.unwrap());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_stalled_spliced_response_is_given_up_early_if_reads_wait_for_its_budget() {
        a_stalled_response_is_given_up_early(SPLICE);
    }

    #[test]
    fn a_stalled_linked_response_is_given_up_early_if_reads_wait_for_its_budget() {
        a_stalled_response_is_given_up_early(LINK);
    }

    fn a_stalled_response_is_given_up_early(code: i8) {
        if ring_runtime().is_none() {
            return;
        }
        let (path, _) = spliced_file();
        let probe = Arc::new(ShardProbe::default());
        let file = path.clone();
        let stalled = Box::new(move |mut client: TcpStream| {
            attach_file(&mut client, &file);
            send(&mut client, &splice_with(code, 2));
            thread::sleep(WAIT / 4);
            assert!(take_slowly(&mut client, SPLICE_FRAME) < SPLICE_FRAME);
        });
        let file = path.clone();
        let waiting = Box::new(move |mut client: TcpStream| {
            attach_file(&mut client, &file);
            thread::sleep(Duration::from_millis(150));
            let started = Instant::now();
            let response = call(&mut client, &splice_with(code, 2));
            assert_eq!(response.data_len(), SPLICE_LEN);
            let waited = started.elapsed();
            assert!(waited > Duration::from_millis(100), "did not wait");
            assert!(waited < WAIT / 4, "waited for {waited:?}");
        });

        // The budget holds one such response.
        let clients: Vec<Box<dyn FnOnce(TcpStream) + Send>> = vec![stalled, waiting];
        let served = serve_clients(&probe, SPLICE_LEN, WAIT, SHORT_TIMEOUT, clients);

        let error = served[0].as_ref().unwrap_err().to_string();
        assert!(error.contains("did not take"), "{error}");
        assert!(served[1].is_ok());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn stage_metrics_follow_a_shard_read() {
        if ring_runtime().is_none() {
            return;
        }
        let path = temp_file(&vec![3; FILE_RANGE.0 as usize + FILE_RANGE.1]);
        let mut conf = compio_conf();
        conf.io_stage_metrics_enabled = true;
        let server = ShardServer::start(conf);
        let mut client = server.connect();
        let attach = request(ATTACH, 1, path.to_str().unwrap().as_bytes());
        assert!(call(&mut client, &attach).is_success());
        assert!(call(&mut client, &request(READ, 2, b"")).is_success());
        // Answered in order, so the read's response has been accounted for.
        assert!(call(&mut client, &request(ECHO, 3, b"")).is_success());

        let metrics = ShardMetrics::new(true, 0).unwrap();
        assert!(metrics.admission.get_sample_count() >= 1);
        assert!(metrics.io.get_sample_count() >= 1);
        assert_eq!(metrics.read_bytes.get(), 0);
        assert_eq!(metrics.read_ops.get(), 0);
        assert!(metrics.connections.get() >= 1);
        let requests = RequestMetrics::new(true, NetworkBackend::Compio).unwrap();
        assert!(requests.handler.get_sample_count() >= 3);
        // A write is recorded just after it, so only those before the last
        // response are sure to be: the attach and the read.
        assert!(requests.write.get_sample_count() >= 2);
        std::fs::remove_file(path).unwrap();
    }
}
