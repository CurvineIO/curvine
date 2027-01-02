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

//! Shard threads of the Compio backend.
//!
//! A shard is one thread with its own io_uring ring, pinned to one CPU. A
//! connection is attached to one shard and stays there until it closes, so its
//! state needs no locks. This module owns the lifetime of threads and
//! connections; the caller supplies what happens on a connection.

use super::compio_file::reads_in_flight;
use crate::server::CompioConf;
use compio::driver::op::OpCodeFlag;
use compio::driver::{DriverType, ProactorBuilder};
use compio::net::TcpStream;
use compio::runtime::{JoinHandle, Runtime, RuntimeBuilder};
use curvine_io::{IOError, IOResult};
use socket2::SockRef;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::net::{Shutdown, TcpStream as StdTcpStream};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const START_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a stopping shard waits for its connections to finish.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
/// How long it then waits for those it has force-closed to end.
const FORCED_CLOSE_WAIT: Duration = Duration::from_millis(100);
/// How long a stopping server waits for its shard threads. A shard keeps to the
/// limits above with timers of its own thread, which cannot fire while a call
/// blocks that thread.
pub(super) const STOP_LIMIT: Duration = Duration::from_secs(10);

thread_local!(static STOPPING: CancellationToken = CancellationToken::new());

/// Cancelled when the shard of the calling thread stops. A connection must then
/// finish what it has in hand and return. One still open after the grace period
/// is closed.
pub(super) fn stopping() -> CancellationToken {
    STOPPING.with(Clone::clone)
}

thread_local!(static SHARD_ID: Cell<usize> = const { Cell::new(0) });

/// The index of the shard of the calling thread.
pub(super) fn shard_id() -> usize {
    SHARD_ID.get()
}

/// A connection on its way to a shard.
struct Attachment<C> {
    stream: StdTcpStream,
    context: C,
    permit: OwnedSemaphorePermit,
}

/// A connection handed back because no shard could take it.
pub(super) struct Rejected<C> {
    pub(super) error: IOError,
    pub(super) stream: StdTcpStream,
    pub(super) context: C,
}

/// The running shards.
///
/// Dropping this stops them: their connections are shut down and the threads
/// exit. The drop itself never blocks; use [`ShardsStopped`] to wait.
pub(super) struct CompioShards<C> {
    shards: Vec<Shard<C>>,
    next: AtomicUsize,
}

/// Resolves once every shard thread has finished.
pub(super) struct ShardsStopped(Receiver<Infallible>);

impl ShardsStopped {
    pub(super) async fn wait(mut self) {
        // Nothing is ever sent: this returns when the last shard drops its sender.
        let _ = self.0.recv().await;
    }

    /// [`Self::wait`] for at most `limit`. `false` if a shard thread is still
    /// running then. Needs a Tokio runtime.
    pub(super) async fn wait_at_most(self, limit: Duration) -> bool {
        tokio::time::timeout(limit, self.wait()).await.is_ok()
    }
}

impl<C: Send + 'static> CompioShards<C> {
    /// Start one shard for each CPU that `conf` selects.
    ///
    /// `serve` runs on the owning shard thread for every attached connection,
    /// which is closed when the returned future completes.
    ///
    /// `serve` must not block the thread: no `std::thread::sleep`, blocking I/O,
    /// contended `std::sync` locks or long CPU work. One thread serves every
    /// connection of the shard, so blocking it stalls them all.
    ///
    /// When the shards stop, `serve` is told through [`stopping`] and its
    /// socket is left alone for the grace period.
    ///
    /// `serve` must close the connection by dropping the stream, never with
    /// `TcpStream::close`. That waits until no other handle is left, and the
    /// shard keeps one until `serve` returns, so it would never finish and the
    /// connection would keep its slot.
    pub(super) fn start<S, F>(conf: &CompioConf, serve: S) -> IOResult<(Self, ShardsStopped)>
    where
        S: Fn(TcpStream, C) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        Self::start_with_grace(conf, SHUTDOWN_GRACE, serve)
    }

    fn start_with_grace<S, F>(
        conf: &CompioConf,
        shutdown_grace: Duration,
        serve: S,
    ) -> IOResult<(Self, ShardsStopped)>
    where
        S: Fn(TcpStream, C) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        conf.validate()?;
        let cpus = select_cpus(conf, &allowed_cpus()?)?;
        let (stopped, all_stopped) = channel(1);
        let mut shards = Vec::with_capacity(cpus.len());
        for (id, &cpu) in cpus.iter().enumerate() {
            let config = ShardConfig {
                cpu,
                command_capacity: conf.command_capacity,
                ring_capacity: conf.ring_capacity,
                event_interval: conf.event_interval,
                max_connections: conf.max_connections_per_shard,
                shutdown_grace,
            };
            // Returning early drops `shards`, which stops those already running.
            shards.push(Shard::start(id, config, serve.clone(), stopped.clone())?);
        }
        log::info!("started {} Compio shards on CPUs {cpus:?}", shards.len());
        let shards = Self {
            shards,
            next: AtomicUsize::new(0),
        };
        Ok((shards, ShardsStopped(all_stopped)))
    }

    /// Hand a connection to the next shard in turn, or to another one with room.
    pub(super) fn try_attach(
        &self,
        mut stream: StdTcpStream,
        mut context: C,
    ) -> Result<(), Rejected<C>> {
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        let mut error = IOError::create("no Compio shard is running");
        for offset in 0..self.shards.len() {
            let shard = &self.shards[first.wrapping_add(offset) % self.shards.len()];
            match shard.try_attach(stream, context) {
                Ok(()) => return Ok(()),
                Err(rejected) => {
                    error = rejected.error;
                    stream = rejected.stream;
                    context = rejected.context;
                }
            }
        }
        Err(Rejected {
            error,
            stream,
            context,
        })
    }
}

#[derive(Clone, Copy)]
struct ShardConfig {
    cpu: usize,
    command_capacity: usize,
    ring_capacity: u32,
    event_interval: usize,
    max_connections: usize,
    shutdown_grace: Duration,
}

struct Shard<C> {
    attach: Sender<Attachment<C>>,
    connections: Arc<Semaphore>,
}

impl<C: Send + 'static> Shard<C> {
    fn start<S, F>(
        id: usize,
        config: ShardConfig,
        serve: S,
        stopped: Sender<Infallible>,
    ) -> IOResult<Self>
    where
        S: Fn(TcpStream, C) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        let (attach, attachments) = channel(config.command_capacity.min(Semaphore::MAX_PERMITS));
        let (ready, started) = mpsc::channel();
        thread::Builder::new()
            .name(format!("orpc-compio-{id}"))
            .spawn(move || {
                SHARD_ID.set(id);
                run_shard(config, attachments, serve, ready);
                drop(stopped);
            })
            .map_err(|error| IOError::with_msg(error, "spawn Compio shard"))?;
        // On a timeout, dropping `attach` makes a late-starting thread exit.
        match started.recv_timeout(START_TIMEOUT) {
            Ok(result) => result?,
            Err(RecvTimeoutError::Timeout) => {
                return Err(IOError::create("Compio shard startup timed out"))
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(IOError::create("Compio shard exited during startup"))
            }
        }
        Ok(Self {
            attach,
            connections: Arc::new(Semaphore::new(
                config.max_connections.min(Semaphore::MAX_PERMITS),
            )),
        })
    }

    fn try_attach(&self, stream: StdTcpStream, context: C) -> Result<(), Rejected<C>> {
        let Ok(permit) = self.connections.clone().try_acquire_owned() else {
            return Err(Rejected {
                error: IOError::create("Compio shard connection limit reached"),
                stream,
                context,
            });
        };
        let attachment = Attachment {
            stream,
            context,
            permit,
        };
        self.attach.try_send(attachment).map_err(|error| {
            let (reason, attachment) = match error {
                TrySendError::Full(attachment) => ("Compio shard queue is full", attachment),
                TrySendError::Closed(attachment) => ("Compio shard has stopped", attachment),
            };
            Rejected {
                error: IOError::create(reason),
                stream: attachment.stream,
                context: attachment.context,
            }
        })
    }
}

/// Body of a shard thread. It returns once the attach channel is closed and the
/// connections are gone, or the grace period has passed.
fn run_shard<C, S, F>(
    config: ShardConfig,
    mut attachments: Receiver<Attachment<C>>,
    serve: S,
    ready: mpsc::Sender<IOResult<()>>,
) where
    C: 'static,
    S: Fn(TcpStream, C) -> F + Clone + 'static,
    F: Future<Output = ()> + 'static,
{
    let runtime = match build_runtime(config) {
        Ok(runtime) => runtime,
        Err(error) => {
            let context = "create Compio shard runtime (needs Linux 5.19 or newer)";
            let _ = ready.send(Err(IOError::with_msg(error, context)));
            return;
        }
    };
    if let Err(error) = check_pinned(config.cpu) {
        let _ = ready.send(Err(error));
        return;
    }
    let _ = ready.send(Ok(()));
    runtime.block_on(async move {
        let registry = Rc::new(ConnectionRegistry::default());
        while let Some(attachment) = attachments.recv().await {
            let stream = match into_compio(attachment.stream) {
                Ok(stream) => stream,
                Err(error) => {
                    log::warn!("attach a socket to a Compio shard: {error}");
                    continue;
                }
            };
            // Registered before the task first runs, so shutdown cannot miss it.
            let guard = registry.register(stream.clone(), attachment.permit);
            let id = guard.id;
            let serve = serve.clone();
            let context = attachment.context;
            let task = compio::runtime::spawn(async move {
                let _guard = guard;
                serve(stream, context).await;
            });
            registry.set_task(id, task);
        }

        // The sockets are not shut down yet, so each connection can finish the
        // request it has in hand.
        STOPPING.with(CancellationToken::cancel);
        registry.wait_empty(config.shutdown_grace).await;
        // Completes the pending reads and writes of the connections that are
        // left, so their tasks can finish and release their buffers.
        registry.shutdown_all();
        registry.wait_empty(FORCED_CLOSE_WAIT).await;

        // Dropping the runtime frees the tasks left only if none of them holds a
        // `Runtime`, so they must be gone before that. A cancelled task is
        // dropped when the executor next reaches it, which can take many ticks.
        registry.cancel_all();
        while !registry.is_empty() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    });

    // Cancelling a task does not have to end its file read, for example on a disk
    // that hangs. Dropping the runtime closes the ring, which does not wait for
    // the read either, and then frees its buffer while the kernel can still write
    // to it.
    let reads = reads_in_flight();
    if reads > 0 {
        log::warn!("a Compio shard stopped with {reads} file reads in flight; leaking its runtime");
        std::mem::forget(runtime);
    }
}

fn build_runtime(config: ShardConfig) -> std::io::Result<Runtime> {
    // Where io_uring is blocked, this fails with the system's error. The opcode
    // probe below would only report the opcode as unsupported.
    ProactorBuilder::new()
        .capacity(2)
        .driver_type(DriverType::IoUring)
        .build()?;
    let mut proactor = ProactorBuilder::new();
    proactor
        // A shard reads files on its ring. Without these, Compio would fall back
        // to readiness polling, or run reads on its blocking pool.
        .driver_type(DriverType::IoUring)
        .detect_opcode_support(OpCodeFlag::Read)
        .capacity(config.ring_capacity)
        // Both ring flags need Linux 5.19.
        .coop_taskrun(true)
        .taskrun_flag(true)
        // Only for operations Compio cannot issue on the ring.
        .thread_pool_limit(1);
    RuntimeBuilder::new()
        .with_proactor(proactor)
        .thread_affinity(HashSet::from([config.cpu]))
        .event_interval(config.event_interval)
        // Wakes from other threads. A connection task queues at most one, so with
        // room for every connection a waking thread does not spin. The accepting
        // future is not a task and uses no slot: the extra one is only spare.
        .sync_queue_size(config.max_connections + 1)
        .local_queue_size(config.command_capacity)
        .build()
}

/// Compio ignores a failure to pin the thread, so the result is checked here.
fn check_pinned(cpu: usize) -> IOResult<()> {
    let allowed = allowed_cpus()?;
    if allowed != [cpu] {
        return Err(IOError::create(format!(
            "cannot pin a Compio shard to CPU {cpu}: its thread may run on CPUs {allowed:?}"
        )));
    }
    Ok(())
}

fn into_compio(stream: StdTcpStream) -> std::io::Result<TcpStream> {
    stream.set_nonblocking(true)?;
    TcpStream::from_std(stream)
}

struct Connection {
    /// A clone, so the socket stays valid for as long as it is listed.
    stream: TcpStream,
    /// Dropping the handle cancels the task.
    task: Option<JoinHandle<()>>,
}

/// The open connections of one shard.
#[derive(Default)]
struct ConnectionRegistry {
    next_id: Cell<u64>,
    connections: RefCell<HashMap<u64, Connection>>,
}

impl ConnectionRegistry {
    fn register(
        self: &Rc<Self>,
        stream: TcpStream,
        permit: OwnedSemaphorePermit,
    ) -> ConnectionGuard {
        let id = self.next_id.get();
        self.next_id.set(id.wrapping_add(1));
        let connection = Connection { stream, task: None };
        self.connections.borrow_mut().insert(id, connection);
        ConnectionGuard {
            registry: self.clone(),
            id,
            _permit: permit,
        }
    }

    /// Keep the task of a connection that is registered and has not run yet.
    fn set_task(&self, id: u64, task: JoinHandle<()>) {
        if let Some(connection) = self.connections.borrow_mut().get_mut(&id) {
            connection.task = Some(task);
        }
    }

    fn is_empty(&self) -> bool {
        self.connections.borrow().is_empty()
    }

    /// Cancel the remaining tasks. Each unlists its connection once dropped.
    fn cancel_all(&self) {
        for connection in self.connections.borrow_mut().values_mut() {
            drop(connection.task.take());
        }
    }

    fn shutdown_all(&self) {
        for connection in self.connections.borrow().values() {
            // Fails only if the peer is already gone.
            let _ = SockRef::from(&connection.stream).shutdown(Shutdown::Both);
        }
    }

    /// Returns when no connection is left, or after `limit`.
    async fn wait_empty(&self, limit: Duration) {
        let deadline = Instant::now() + limit;
        while !self.is_empty() && Instant::now() < deadline {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Unlists a connection and frees its slot when its task ends. That includes a
/// panic where panics unwind; release builds abort the process instead.
struct ConnectionGuard {
    registry: Rc<ConnectionRegistry>,
    id: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let connection = self.registry.connections.borrow_mut().remove(&self.id);
        // This runs inside the task, which is ending and needs no cancelling.
        if let Some(task) = connection.and_then(|connection| connection.task) {
            task.detach();
        }
    }
}

/// The CPUs to pin shards to, all within the affinity mask `allowed`.
fn select_cpus(conf: &CompioConf, allowed: &[usize]) -> IOResult<Vec<usize>> {
    if conf.cpus.is_empty() {
        return allowed
            .get(..conf.shards)
            .map(<[usize]>::to_vec)
            .ok_or_else(|| {
                IOError::create(format!(
                    "compio.shards is {}, but the affinity mask has only {} CPUs",
                    conf.shards,
                    allowed.len()
                ))
            });
    }
    if let Some(cpu) = conf.cpus.iter().find(|cpu| !allowed.contains(cpu)) {
        return Err(IOError::create(format!(
            "compio.cpus lists CPU {cpu}, which is outside the affinity mask"
        )));
    }
    Ok(conf.cpus.clone())
}

/// CPUs the calling thread may run on.
pub(super) fn allowed_cpus() -> IOResult<Vec<usize>> {
    // SAFETY: `cpu_set_t` is a plain bit set, and all zeroes is the empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `set` is valid for writes of the size passed.
    let result = unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) };
    if result != 0 {
        return Err(IOError::with_msg(
            std::io::Error::last_os_error(),
            "read CPU affinity",
        ));
    }
    Ok((0..libc::CPU_SETSIZE as usize)
        // SAFETY: `cpu` is below `CPU_SETSIZE`.
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{
        allowed_cpus, select_cpus, shard_id, stopping, CompioShards, Shard, ShardConfig,
        ShardsStopped, SHUTDOWN_GRACE,
    };
    use crate::server::compio_file::CompioLocalFile;
    use crate::server::compio_test_util::ring_runtime;
    use crate::server::CompioConf;
    use compio::buf::BufResult;
    use compio::io::{AsyncRead, AsyncWriteExt};
    use compio::net::TcpStream;
    use std::fs::File;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, TcpListener, TcpStream as StdTcpStream};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::sync::{mpsc, Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    const WAIT: Duration = Duration::from_secs(10);

    fn conf(shards: usize) -> CompioConf {
        CompioConf {
            shards,
            ring_capacity: 64,
            ..Default::default()
        }
    }

    /// A connected `(client, server)` pair.
    fn pair() -> (StdTcpStream, StdTcpStream) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_read_timeout(Some(WAIT)).unwrap();
        (client, listener.accept().unwrap().0)
    }

    fn attach<C: Send + 'static>(shards: &CompioShards<C>, context: C) -> StdTcpStream {
        let (client, server) = pair();
        assert!(shards.try_attach(server, context).is_ok());
        client
    }

    fn rejection<C: Send + 'static>(shards: &CompioShards<C>, context: C) -> String {
        let (_client, server) = pair();
        match shards.try_attach(server, context) {
            Ok(()) => panic!("the connection should have been rejected"),
            Err(rejected) => rejected.error.to_string(),
        }
    }

    fn assert_closed(mut client: StdTcpStream) {
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "unexpected bytes: {rest:?}");
    }

    fn assert_stops(stopped: ShardsStopped) {
        let (done, finished) = mpsc::channel();
        thread::spawn(move || {
            futures::executor::block_on(stopped.wait());
            done.send(()).unwrap();
        });
        finished.recv_timeout(WAIT).expect("shards did not stop");
    }

    /// Echoes until the peer closes or the shard stops.
    async fn echo(stream: TcpStream, _: ()) {
        let stop = stopping();
        let serving = std::pin::pin!(echo_until_closed(stream));
        let stopped = std::pin::pin!(stop.cancelled());
        futures::future::select(serving, stopped).await;
    }

    async fn echo_until_closed(mut stream: TcpStream) {
        let name = thread::current().name().unwrap_or_default().to_string();
        let greeting = format!("{name} {:?}\n", allowed_cpus().unwrap());
        if stream.write_all(greeting.into_bytes()).await.0.is_err() {
            return;
        }
        let mut buffer = Vec::with_capacity(64);
        loop {
            let BufResult(result, received) = stream.read(buffer).await;
            if !matches!(result, Ok(read) if read > 0) {
                return;
            }
            let BufResult(sent, mut received) = stream.write_all(received).await;
            if sent.is_err() {
                return;
            }
            received.clear();
            buffer = received;
        }
    }

    fn read_greeting(client: &mut StdTcpStream) -> String {
        let mut line = Vec::new();
        let mut byte = [0];
        while byte[0] != b'\n' {
            client.read_exact(&mut byte).unwrap();
            line.push(byte[0]);
        }
        String::from_utf8(line).unwrap().trim_end().to_string()
    }

    #[test]
    fn cpus_are_chosen_from_the_affinity_mask() {
        let allowed = [1, 3, 5];
        assert_eq!(select_cpus(&conf(2), &allowed).unwrap(), [1, 3]);
        assert!(select_cpus(&conf(4), &allowed).is_err());

        let mut explicit = conf(1);
        explicit.cpus = vec![5, 1];
        assert_eq!(select_cpus(&explicit, &allowed).unwrap(), [5, 1]);
        explicit.cpus = vec![1, 2];
        let error = select_cpus(&explicit, &allowed).err().unwrap();
        assert!(error.to_string().contains("CPU 2"));
    }

    #[test]
    fn invalid_settings_are_rejected_before_any_thread_starts() {
        let mut invalid = conf(1);
        invalid.ring_capacity = 0;
        assert!(CompioShards::start(&invalid, echo).is_err());
    }

    #[test]
    fn a_ring_that_cannot_be_created_is_reported() {
        if ring_runtime().is_none() {
            return;
        }
        let config = ShardConfig {
            cpu: allowed_cpus().unwrap()[0],
            command_capacity: 4,
            // Above the kernel limit, which `CompioConf` normally enforces.
            ring_capacity: 1 << 20,
            event_interval: 31,
            max_connections: 1,
            shutdown_grace: Duration::ZERO,
        };
        let (stopped, _all_stopped) = tokio::sync::mpsc::channel(1);
        let error = Shard::start(0, config, echo, stopped).err().unwrap();
        assert!(
            error.to_string().contains("create Compio shard runtime"),
            "{error}"
        );
    }

    #[test]
    fn a_shard_that_cannot_be_pinned_does_not_start() {
        if ring_runtime().is_none() {
            return;
        }
        let allowed = allowed_cpus().unwrap();
        let cpu = (0..).find(|cpu| !allowed.contains(cpu)).unwrap();
        let config = ShardConfig {
            cpu,
            command_capacity: 4,
            ring_capacity: 64,
            event_interval: 31,
            max_connections: 1,
            shutdown_grace: Duration::ZERO,
        };
        let (stopped, _all_stopped) = tokio::sync::mpsc::channel(1);
        let error = Shard::start(0, config, echo, stopped).err().unwrap();
        let expected = format!("cannot pin a Compio shard to CPU {cpu}:");
        assert!(error.to_string().contains(&expected), "{error}");
    }

    #[test]
    fn a_connection_is_served_on_a_pinned_shard_thread() {
        if ring_runtime().is_none() {
            return;
        }
        let cpu = *allowed_cpus().unwrap().last().unwrap();
        let mut settings = conf(1);
        settings.cpus = vec![cpu];
        let (shards, stopped) = CompioShards::start(&settings, echo).unwrap();

        let mut client = attach(&shards, ());
        assert_eq!(read_greeting(&mut client), format!("orpc-compio-0 [{cpu}]"));
        client.write_all(b"ping").unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");

        let started = Instant::now();
        drop(shards);
        assert_closed(client);
        assert_stops(stopped);
        // The connection task ended because its socket was shut down.
        assert!(started.elapsed() < SHUTDOWN_GRACE);
    }

    #[test]
    fn each_shard_thread_knows_its_index() {
        if ring_runtime().is_none() || allowed_cpus().unwrap().len() < 2 {
            return;
        }
        let (shards, _stopped) =
            CompioShards::start(&conf(2), |_stream, ids: mpsc::Sender<usize>| async move {
                ids.send(shard_id()).unwrap();
            })
            .unwrap();
        let (ids, served) = mpsc::channel();
        for expected in [0, 1, 0] {
            let _client = attach(&shards, ids.clone());
            assert_eq!(served.recv_timeout(WAIT).unwrap(), expected);
        }
    }

    #[test]
    fn connections_take_turns_across_shards_and_overflow_to_free_ones() {
        if ring_runtime().is_none() || allowed_cpus().unwrap().len() < 2 {
            return;
        }
        let mut settings = conf(2);
        settings.max_connections_per_shard = 2;
        let (shards, _stopped) = CompioShards::start(&settings, echo).unwrap();

        let shard_of = |client: &mut StdTcpStream| read_greeting(client)[..13].to_string();
        let mut clients: Vec<_> = (0..4).map(|_| attach(&shards, ())).collect();
        let served: Vec<_> = clients.iter_mut().map(shard_of).collect();
        assert_eq!(
            served,
            [
                "orpc-compio-0",
                "orpc-compio-1",
                "orpc-compio-0",
                "orpc-compio-1"
            ]
        );
        assert!(rejection(&shards, ()).contains("limit"));

        // Only shard 1 gets room. Every attempt takes a turn, so there are no
        // retries here: one of the next two turns is shard 0's and must overflow.
        drop(clients.remove(3));
        drop(clients.remove(1));
        let deadline = Instant::now() + WAIT;
        while shards.shards[1].connections.available_permits() < 2 {
            assert!(Instant::now() < deadline, "the slots were not released");
            thread::sleep(Duration::from_millis(10));
        }
        let mut overflowed = [attach(&shards, ()), attach(&shards, ())];
        assert_eq!(
            overflowed.each_mut().map(shard_of),
            ["orpc-compio-1", "orpc-compio-1"]
        );
    }

    #[test]
    fn shard_connection_limit_rejects_excess_attachment() {
        if ring_runtime().is_none() {
            return;
        }
        let mut settings = conf(1);
        settings.max_connections_per_shard = 1;
        let (shards, _stopped) = CompioShards::start(&settings, echo).unwrap();

        let mut first = attach(&shards, ());
        read_greeting(&mut first);
        assert!(rejection(&shards, ()).contains("limit"));

        drop(first);
        let deadline = Instant::now() + WAIT;
        loop {
            let (mut client, server) = pair();
            if shards.try_attach(server, ()).is_ok() {
                read_greeting(&mut client);
                break;
            }
            assert!(Instant::now() < deadline, "the slot was not released");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_full_queue_returns_the_connection_and_queued_ones_are_closed_on_stop() {
        if ring_runtime().is_none() {
            return;
        }
        let mut settings = conf(1);
        settings.command_capacity = 1;
        let (entered, is_blocked) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        let gate = Arc::new(Mutex::new(gate));
        let (finished, completions) = mpsc::channel();
        // The connection flagged `true` blocks the shard thread until released.
        let (shards, stopped) =
            CompioShards::start(&settings, move |stream: TcpStream, block: bool| {
                if block {
                    entered.send(()).unwrap();
                    gate.lock().unwrap().recv().unwrap();
                }
                let finished = finished.clone();
                async move {
                    echo(stream, ()).await;
                    finished.send(()).unwrap();
                }
            })
            .unwrap();

        let blocker = attach(&shards, true);
        is_blocked.recv_timeout(WAIT).unwrap();
        let queued = attach(&shards, false);
        assert!(rejection(&shards, false).contains("queue is full"));

        drop(shards);
        release.send(()).unwrap();
        assert_stops(stopped);
        // Both tasks ran to their end; neither was dropped half way.
        assert_eq!(completions.try_iter().count(), 2);
        for mut client in [blocker, queued] {
            // Either may have been greeted before the shutdown reached it.
            client.read_to_end(&mut Vec::new()).unwrap();
        }
    }

    #[test]
    fn waking_a_busy_shard_does_not_wait_for_it() {
        if ring_runtime().is_none() {
            return;
        }
        /// A connection that waits to be woken, or one that keeps its shard busy.
        enum Role {
            Park(futures::channel::oneshot::Receiver<()>),
            Block(mpsc::Receiver<()>),
        }
        let blocked_for = Duration::from_secs(2);
        let mut settings = conf(1);
        settings.command_capacity = 1;
        let (running, runs) = mpsc::channel();
        let serve = move |_stream: TcpStream, role: Role| {
            let running = running.clone();
            async move {
                running.send(()).unwrap();
                match role {
                    Role::Park(woken) => drop(woken.await),
                    Role::Block(release) => drop(release.recv_timeout(blocked_for)),
                }
            }
        };
        let (shards, _stopped) = CompioShards::start(&settings, serve).unwrap();

        // One at a time: the command queue holds a single connection.
        let mut clients = Vec::new();
        let mut wakers = Vec::new();
        for _ in 0..8 {
            let (wake, woken) = futures::channel::oneshot::channel();
            clients.push(attach(&shards, Role::Park(woken)));
            runs.recv_timeout(WAIT).unwrap();
            wakers.push(wake);
        }
        let (release, blocked) = mpsc::channel();
        clients.push(attach(&shards, Role::Block(blocked)));
        runs.recv_timeout(WAIT).unwrap();

        let started = Instant::now();
        for wake in wakers {
            wake.send(()).unwrap();
        }
        let waited = started.elapsed();
        assert!(waited < blocked_for / 2, "waking waited {waited:?}");
        release.send(()).unwrap();
    }

    #[test]
    fn a_panicking_connection_does_not_stop_its_shard() {
        if ring_runtime().is_none() {
            return;
        }
        let mut settings = conf(1);
        settings.max_connections_per_shard = 1;
        let (shards, _stopped) =
            CompioShards::start(&settings, |stream: TcpStream, fail: bool| async move {
                assert!(!fail, "connection task failure under test");
                echo(stream, ()).await
            })
            .unwrap();

        assert_closed(attach(&shards, true));
        let deadline = Instant::now() + WAIT;
        loop {
            let (mut client, server) = pair();
            if shards.try_attach(server, false).is_ok() {
                read_greeting(&mut client);
                break;
            }
            assert!(Instant::now() < deadline, "the slot was not released");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn stopping_gives_up_on_a_connection_that_ignores_the_close() {
        if ring_runtime().is_none() {
            return;
        }
        let grace = Duration::from_millis(200);
        let (shards, stopped) = CompioShards::start_with_grace(
            &conf(1),
            grace,
            |stream: TcpStream, _: ()| async move {
                futures::future::pending::<()>().await;
                drop(stream);
            },
        )
        .unwrap();
        let client = attach(&shards, ());

        let started = Instant::now();
        drop(shards);
        assert_stops(stopped);
        assert!(started.elapsed() >= grace);
        assert_closed(client);
    }

    #[test]
    fn stopping_drops_every_stuck_connection_that_holds_the_runtime() {
        if ring_runtime().is_none() {
            return;
        }
        // More connections than the executor runs in a few ticks.
        const CONNECTIONS: usize = 24;
        let mut settings = conf(1);
        settings.event_interval = 2;
        let (shards, stopped) = CompioShards::start_with_grace(
            &settings,
            Duration::from_millis(100),
            |_stream: TcpStream, context: (mpsc::Sender<()>, Arc<()>)| async move {
                let _runtime = compio::runtime::Runtime::current();
                context.0.send(()).unwrap();
                futures::future::pending::<()>().await;
                drop(context);
            },
        )
        .unwrap();
        let (serving, started) = mpsc::channel();
        let alive = Arc::new(());
        let clients: Vec<_> = (0..CONNECTIONS)
            .map(|_| attach(&shards, (serving.clone(), alive.clone())))
            .collect();
        for _ in 0..CONNECTIONS {
            started.recv_timeout(WAIT).unwrap();
        }

        drop(shards);
        assert_stops(stopped);
        assert_eq!(Arc::strong_count(&alive), 1, "a connection task leaked");
        clients.into_iter().for_each(assert_closed);
    }

    #[test]
    fn waiting_for_a_blocked_shard_thread_ends_at_the_limit() {
        if ring_runtime().is_none() {
            return;
        }
        let (blocked, is_blocked) = mpsc::channel();
        let (unblock, unblocked) = mpsc::channel::<()>();
        let unblocked = Arc::new(Mutex::new(unblocked));
        let serve = move |_: TcpStream, _: ()| {
            let (blocked, unblocked) = (blocked.clone(), unblocked.clone());
            async move {
                blocked.send(()).unwrap();
                // Stands for a system call on a disk that does not answer.
                let _ = unblocked.lock().unwrap().recv();
            }
        };
        let (shards, stopped) =
            CompioShards::start_with_grace(&conf(1), Duration::ZERO, serve).unwrap();
        let _client = attach(&shards, ());
        is_blocked.recv_timeout(WAIT).unwrap();
        drop(shards);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let limit = Duration::from_millis(200);
        assert!(!runtime.block_on(stopped.wait_at_most(limit)));
        drop(unblock);
    }

    #[test]
    fn stopping_force_closes_a_peer_that_does_not_read() {
        if ring_runtime().is_none() {
            return;
        }
        let grace = Duration::from_millis(200);
        let (writing, started_writing) = mpsc::channel();
        let (done, written) = mpsc::channel();
        let (shards, stopped) =
            CompioShards::start_with_grace(&conf(1), grace, move |mut stream: TcpStream, _: ()| {
                let (writing, done) = (writing.clone(), done.clone());
                async move {
                    writing.send(()).unwrap();
                    // More than the socket buffers of both ends hold.
                    let sent = stream.write_all(vec![0; 64 << 20]).await.0;
                    done.send(sent.is_ok()).unwrap();
                }
            })
            .unwrap();
        let _client = attach(&shards, ());
        started_writing.recv_timeout(WAIT).unwrap();

        let started = Instant::now();
        drop(shards);
        assert_stops(stopped);

        assert!(started.elapsed() >= grace);
        // The write ended with an error; it was not just dropped with the shard.
        assert_eq!(written.try_recv(), Ok(false));
    }

    #[test]
    fn stopping_keeps_the_buffer_of_a_file_read_still_in_flight() {
        if ring_runtime().is_none() {
            return;
        }
        for stuck in [true, false] {
            let (events, seen) = mpsc::channel();
            let (shards, stopped) = CompioShards::start_with_grace(
                &conf(1),
                Duration::ZERO,
                move |stream: TcpStream, (file, held): (File, Arc<()>)| {
                    let events = events.clone();
                    async move {
                        // Lives for as long as the runtime.
                        compio::runtime::spawn(async move {
                            futures::future::pending::<()>().await;
                            drop(held);
                        })
                        .detach();
                        let file = CompioLocalFile::new(file);
                        let mut read = Box::pin(async move { file.read_exact(0, 4, 4).await });
                        if stuck {
                            assert!(futures::poll!(read.as_mut()).is_pending());
                            // Never dropped, so never cancelled: like a read that
                            // the kernel cannot cancel.
                            std::mem::forget(read);
                        } else {
                            assert_eq!(&read.await.unwrap()[..], b"data");
                        }
                        events.send(()).unwrap();
                        futures::future::pending::<()>().await;
                        drop(stream);
                    }
                },
            )
            .unwrap();
            // A read of an empty socket stays in flight.
            let (mut source, file) = UnixStream::pair().unwrap();
            let held = Arc::new(());
            let file = File::from(OwnedFd::from(file));
            let _client = attach(&shards, (file, held.clone()));
            if !stuck {
                source.write_all(b"data").unwrap();
            }
            seen.recv_timeout(WAIT).unwrap();

            drop(shards);
            assert_stops(stopped);

            // The detached task goes with the runtime, and so does the buffer.
            let kept = Arc::strong_count(&held) == 2;
            assert_eq!(kept, stuck);
        }
    }
}
