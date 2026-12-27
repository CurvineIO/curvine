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

use crate::handler::{HandlerService, MessageHandler, RpcFrame};
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::server::compio_route::first_protocol;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::server::compio_server;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::server::compio_shard::{CompioShards, ShardsStopped, STOP_LIMIT};
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::server::NetworkBackend;
use crate::server::{ServerConf, ServerMonitor, ServerStateListener};
use curvine_core_error::CommonResult;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_io::IOResult;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_net::net::ConnState;
use curvine_net::net::{InetAddr, NetUtils};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::StateCtl;
use log::*;
use socket2::SockRef;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use std::time::Duration;
use std::{env, thread};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use tokio::task::JoinSet;

pub struct RpcServer<S> {
    rt: Arc<Runtime>,
    service: S,
    conf: ServerConf,
    addr: InetAddr,
    monitor: ServerMonitor,
    stop: Arc<Notify>,
    /// Set while connections are served on Compio shards.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    shards_stopped: Mutex<Option<ShardsStopped>>,
    shutdown_hook: Mutex<Vec<Box<dyn FnOnce() + Send + Sync + 'static>>>,
}

impl<S> RpcServer<S>
where
    S: HandlerService,
    S::Item: MessageHandler,
{
    pub const ORPC_BIND_HOSTNAME: &'static str = "ORPC_BIND_HOSTNAME";

    pub fn new(conf: ServerConf, service: S) -> Self {
        let addr = InetAddr::new(conf.hostname.clone(), conf.port);
        let rt = Arc::new(conf.create_runtime());

        RpcServer {
            rt,
            service,
            conf,
            addr,
            monitor: ServerMonitor::new(),
            stop: Arc::new(Notify::new()),
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            shards_stopped: Mutex::new(None),
            shutdown_hook: Mutex::new(vec![]),
        }
    }

    pub fn with_rt(rt: Arc<Runtime>, conf: ServerConf, service: S) -> Self {
        let addr = InetAddr::new(conf.hostname.clone(), conf.port);

        RpcServer {
            rt,
            service,
            conf,
            addr,
            monitor: ServerMonitor::new(),
            stop: Arc::new(Notify::new()),
            #[cfg(all(feature = "compio-net", target_os = "linux"))]
            shards_stopped: Mutex::new(None),
            shutdown_hook: Mutex::new(vec![]),
        }
    }

    pub fn run_server(server: RpcServer<S>) -> ServerStateListener {
        let rt = server.rt.clone();
        let listener = server.monitor.new_listener();

        rt.spawn(async move { server.start0().await });

        listener
    }

    // Blocking start server
    pub fn block_on_start(&self) {
        self.rt.block_on(self.start0())
    }

    pub fn start(self) -> ServerStateListener {
        Self::run_server(self)
    }

    // Start server asynchronously
    async fn start0(&self) {
        let ctrl_c = tokio::signal::ctrl_c();

        #[cfg(target_os = "linux")]
        {
            use tokio::signal::unix::{signal, SignalKind};
            // kill -p pid will send libc::SIGTERM signal (15).
            let mut unix_sig = signal(SignalKind::terminate()).unwrap();

            tokio::select! {
                res = self.run() => {
                    if let Err(err) = res {
                        error!("failed to accept, cause = {:?}", err);
                    }
                }

                _ = ctrl_c => {
                    info!("Receive ctrl_c signal, shutting down {}", self.conf.name);
                }

                _ = unix_sig.recv()  => {
                      info!("Received SIGTERM, shutting down {} gracefully...", self.conf.name);
                }

                _ = self.stop.notified() => {
                    info!("Receive stop request, shutting down {}", self.conf.name);
                }
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            tokio::select! {
                res = self.run() => {
                    if let Err(err) = res {
                        error!("failed to accept, cause = {:?}", err);
                    }
                }

                _ = ctrl_c => {
                    info!("Receive ctrl_c signal, shutting down {}", self.conf.name);
                }

                _ = self.stop.notified() => {
                    info!("Receive stop request, shutting down {}", self.conf.name);
                }
            }
        }

        self.monitor.advance_shutdown();

        // Leaving `run` dropped the shards; wait for their connections to end
        // before the hooks release what the handlers use. A thread blocked by a
        // disk may never end, and must not keep the hooks from running.
        #[cfg(all(feature = "compio-net", target_os = "linux"))]
        {
            let stopped = self.shards_stopped.lock().unwrap().take();
            if let Some(stopped) = stopped {
                if !stopped.wait_at_most(STOP_LIMIT).await {
                    warn!(
                        "{}: a Compio shard has not stopped after {:?}, shutting down without it",
                        self.conf.name, STOP_LIMIT
                    );
                }
            }
        }

        // Perform a cleanup operation.
        self.do_shutdown_hook().await;

        self.monitor.advance_stop();

        info!("The server has stopped")
    }

    pub async fn run(&self) -> CommonResult<()> {
        self.conf.validate()?;
        // Started before binding, so a server that cannot run them never takes the port.
        #[cfg(all(feature = "compio-net", target_os = "linux"))]
        let shards = match self.conf.network_backend {
            NetworkBackend::Tokio => None,
            NetworkBackend::Compio => match self.start_shards() {
                Ok(shards) => Some(shards),
                Err(e) => {
                    return err_box!(
                        "Rpc server [{}] cannot serve on Compio shards: {}",
                        self.conf.name,
                        e
                    )
                }
            },
        };
        let bind_addr = self.get_bind_addr();
        // Prefer a pre-bound listener from the test port reservation map.
        // This eliminates the TOCTOU race between port discovery and actual bind
        // when parallel test processes (cargo nextest) run simultaneously.
        let listener = match NetUtils::take_held_listener(self.addr.port) {
            Some(std_listener) => {
                std_listener.set_nonblocking(true)?;
                TcpListener::from_std(std_listener)?
            }
            None => TcpListener::bind(&bind_addr).await?,
        };
        info!(
            "Rpc server [{}] start successfully, bind address: {}, hostname: {}, thread_name: {}, io threads: {}, worker threads: {}, network backend: {}",
            self.conf.name,
            bind_addr,
            self.addr.hostname,
            self.rt.thread_name(),
            self.rt.io_threads(),
            self.rt.worker_threads(),
            self.conf.network_backend
        );

        #[cfg(all(feature = "compio-net", target_os = "linux"))]
        if let Some(shards) = shards {
            return self.run_on_shards(listener, &bind_addr, shards).await;
        }

        self.monitor.advance_running();

        loop {
            let (stream, client_addr) = Self::accept(&listener, &bind_addr).await?;
            self.serve_on_tokio(stream, client_addr);
        }
    }

    fn serve_on_tokio(&self, stream: TcpStream, client_addr: SocketAddr) {
        let frame = RpcFrame::with_server(stream, &self.conf);
        let bind_addr = self.bind_addr().clone();
        if self.service.is_stream() {
            let mut handler = self
                .service
                .get_stream_handler(self.rt.clone(), frame, &self.conf);
            self.rt.spawn(async move {
                if let Err(e) = handler.run().await {
                    error!("Connection[{} -> {}]: {}", bind_addr, client_addr, e);
                }
            });
        } else {
            let handler = self
                .service
                .get_buffer_handler(self.rt.clone(), frame, &self.conf);
            self.rt.spawn(async move {
                if let Err(e) = handler.run().await {
                    error!("Connection[{} -> {}]: {}", bind_addr, client_addr, e);
                }
            });
        }
    }

    async fn accept(
        listener: &TcpListener,
        bind_addr: &str,
    ) -> CommonResult<(TcpStream, SocketAddr)> {
        let (stream, client_addr) = loop {
            match listener.accept().await {
                Ok(conn) => break conn,
                Err(e) => {
                    error!(
                        "accept error on {}: {}. Possible system resource exhaustion; \
                        please check open file descriptors/handles limits, \
                        ephemeral port range and usage, process/thread limits, and OS socket backlog limits",
                        bind_addr,
                        e
                    );
                }
            }
        };

        // Set the tcp parameter through socket2.
        let sock_ref = SockRef::from(&stream);
        sock_ref.set_keepalive(true)?;
        sock_ref.set_tcp_nodelay(true)?;
        Ok((stream, client_addr))
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn start_shards(&self) -> IOResult<CompioShards<compio_server::Connection<S::Item>>> {
        if !self.service.is_stream() {
            return err_box!("it handles one request at a time per connection, and this service dispatches concurrently");
        }
        let (shards, stopped) = compio_server::start(&self.conf, self.rt.clone())?;
        *self.shards_stopped.lock().unwrap() = Some(stopped);
        Ok(shards)
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    async fn run_on_shards(
        &self,
        listener: TcpListener,
        bind_addr: &str,
        shards: CompioShards<compio_server::Connection<S::Item>>,
    ) -> CommonResult<()> {
        self.monitor.advance_running();

        let timeout = Duration::from_millis(self.conf.timeout_ms);
        let close_idle = self.conf.close_idle;
        // Connections that have not said yet what they are for.
        let mut undecided = JoinSet::new();
        loop {
            tokio::select! {
                accepted = Self::accept(&listener, bind_addr) => {
                    let (stream, client) = accepted?;
                    undecided.spawn(async move {
                        let first = first_protocol(&stream, timeout, close_idle).await;
                        (stream, client, first)
                    });
                }
                Some(decided) = undecided.join_next() => {
                    let Ok((stream, client, first)) = decided else {
                        continue;
                    };
                    match first {
                        Ok(Some(first)) if self.service.compio_accepts(&first) => {
                            self.serve_on_shard(&shards, stream, client, bind_addr)
                        }
                        Ok(Some(_)) => self.serve_on_tokio(stream, client),
                        Ok(None) => {}
                        Err(e) => error!("Connection[{} -> {}]: {}", bind_addr, client, e),
                    }
                }
            }
        }
    }

    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    fn serve_on_shard(
        &self,
        shards: &CompioShards<compio_server::Connection<S::Item>>,
        stream: TcpStream,
        client: SocketAddr,
        bind_addr: &str,
    ) {
        let conn_state = self.service.has_conn_state().then(|| {
            let local = stream
                .local_addr()
                .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
            ConnState::new(client.into(), local.into())
        });
        let connection = compio_server::Connection {
            handler: self.service.get_message_handler(conn_state),
            client,
        };
        let stream = match stream.into_std() {
            Ok(stream) => stream,
            Err(e) => {
                error!("Connection[{} -> {}]: {}", bind_addr, client, e);
                return;
            }
        };
        if let Err(rejected) = shards.try_attach(stream, connection) {
            warn!(
                "Connection[{} -> {}] refused: {}",
                bind_addr, client, rejected.error
            );
        }
    }

    /// Whether connections are being served on Compio shards.
    #[cfg(all(test, feature = "compio-net", target_os = "linux"))]
    pub(super) fn serves_on_shards(&self) -> bool {
        self.shards_stopped.lock().unwrap().is_some()
    }

    pub fn rt(&self) -> &Runtime {
        &self.rt
    }

    pub fn clone_rt(&self) -> Arc<Runtime> {
        self.rt.clone()
    }

    pub fn service(&self) -> &S {
        &self.service
    }

    pub fn service_mut(&mut self) -> &mut S {
        &mut self.service
    }

    pub fn bind_addr(&self) -> &InetAddr {
        &self.addr
    }

    pub fn wait_shutdown(&self, listener: &mut ServerStateListener) -> CommonResult<()> {
        self.rt.block_on(listener.wait_shutdown())
    }

    pub fn wait_stop(&self, listener: &mut ServerStateListener) -> CommonResult<()> {
        self.rt.block_on(listener.wait_stop())
    }

    pub fn new_state_ctl(&self) -> StateCtl {
        self.monitor.read_ctl()
    }

    /// Stops the server when `notify_one` is called on the returned handle.
    ///
    /// `start` consumes the server, so callers that must shut it down later
    /// take the handle first. A notify issued before the accept loop waits is
    /// kept as a permit, so the stop cannot be lost.
    pub fn stop_handle(&self) -> Arc<Notify> {
        self.stop.clone()
    }

    pub fn new_state_listener(&self) -> ServerStateListener {
        self.monitor.new_listener()
    }

    pub fn add_shutdown_hook<T: FnOnce() + Send + Sync + 'static>(&self, hook: T) {
        let mut state = self.shutdown_hook.lock().unwrap();
        state.push(Box::new(hook));
    }

    async fn do_shutdown_hook(&self) {
        let hooks = {
            let mut state = self.shutdown_hook.lock().unwrap();
            std::mem::take(&mut *state)
        };
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        // Hooks may block on this server's runtime to finish network cleanup.
        // Await their completion instead of joining on an I/O thread, which
        // deadlocks a single-thread runtime needed by those same hooks.
        thread::spawn(move || {
            for func in hooks.into_iter().rev() {
                func()
            }
            let _ = done_tx.send(());
        });
        done_rx.await.expect("server shutdown hook thread panicked");
    }

    fn get_bind_addr(&self) -> String {
        let hostname = env::var(Self::ORPC_BIND_HOSTNAME).unwrap_or(self.addr.hostname.to_string());
        format!("{}:{}", hostname, self.addr.port)
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use crate::handler::MessageHandler;
    use crate::message::Message;
    use curvine_core_error::{CommonErrorExt, CommonResultExt};
    use std::sync::mpsc;
    use std::time::Duration;

    struct Echo;

    impl MessageHandler for Echo {
        type Error = CommonErrorExt;
        type CompioState = ();

        fn handle(&self, message: &Message) -> CommonResultExt<Message> {
            Ok(message.success())
        }
    }

    impl HandlerService for Echo {
        type Item = Echo;

        fn get_message_handler(&self, _: Option<curvine_net::net::ConnState>) -> Self::Item {
            Echo
        }
    }

    #[test]
    fn shutdown_hooks_leave_single_io_thread_available_and_keep_lifo_order() {
        let rt = Arc::new(Runtime::single());
        let server = Arc::new(RpcServer::with_rt(
            rt.clone(),
            ServerConf::with_hostname("127.0.0.1", 0),
            Echo,
        ));
        let order = Arc::new(Mutex::new(Vec::new()));
        let first_order = order.clone();
        server.add_shutdown_hook(move || first_order.lock().unwrap().push(1));
        let second_order = order.clone();
        let hook_rt = rt.clone();
        server.add_shutdown_hook(move || {
            let (send, receive) = mpsc::channel();
            hook_rt.spawn(async move {
                // Real registration cleanup needs the same I/O runtime to
                // keep polling while the synchronous shutdown hook waits.
                tokio::task::yield_now().await;
                send.send(()).unwrap();
            });
            receive
                .recv_timeout(Duration::from_secs(2))
                .expect("shutdown blocked the only I/O thread");
            second_order.lock().unwrap().push(2);
        });

        let task = rt.spawn(async move { server.do_shutdown_hook().await });
        rt.block_on(task).unwrap();
        assert_eq!(*order.lock().unwrap(), [2, 1]);
    }
}
