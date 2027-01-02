// Copyright 2026 OPPO.
// SPDX-License-Identifier: Apache-2.0

//! Local and remote writer lifecycle over real RPC: a connection may return to
//! the pool only after an acknowledged terminal Complete/Cancel, and a local
//! writer keeps its file and lease together in detached blocking tasks.

use curvine_client_core::block::{
    BatchBlockWriter, BatchBlockWriterLocal, BlockReader, BlockReaderRemote, BlockWriter,
    BlockWriterLocal, BlockWriterRemote, ReplicaReplacer,
};
use curvine_client_core::file::{FailureTransition, FsContext};
use curvine_config::ClusterConf;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, RpcCode};
use curvine_io::DataSlice;
use curvine_model::{
    ExtendedBlock, FileBlocks, FileStatus, FileType, LocatedBlock, StorageType, WorkerAddress,
    WriteFileBlocks,
};
use curvine_net::net::{ConnState, NetUtils};
use curvine_proto::{
    BlockReadRequest, BlockReadResponse, BlockWriteRequest, BlockWriteResponse,
    BlocksBatchWriteRequest, BlocksBatchWriteResponse,
};
use curvine_rpc::handler::{HandlerService, MessageHandler};
use curvine_rpc::message::{Message, RequestStatus};
use curvine_rpc::server::{RpcServer, ServerConf};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use futures::poll;
use prost::Message as _;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

type Observed = Arc<Mutex<Vec<(usize, RequestStatus)>>>;

// Error a rejecting fixture replies with.
type RejectError = Arc<dyn Fn() -> curvine_error::FsError + Send + Sync>;

// How a fixture rejects the matched request: with which error, and for how
// many requests (`None` rejects every one; `Some(n)` rejects the next n, then
// serves normally).
#[derive(Clone)]
struct Rejection {
    error: RejectError,
    budget: Option<Arc<AtomicUsize>>,
}

impl Default for Rejection {
    fn default() -> Self {
        Self {
            error: Arc::new(|| curvine_error::FsError::common("rejected by fixture")),
            budget: None,
        }
    }
}

impl Rejection {
    fn take(&self) -> bool {
        match &self.budget {
            None => true,
            Some(left) => left
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok(),
        }
    }
}

struct WriteService {
    reply: Option<RequestStatus>,
    withheld: bool,
    release: Arc<tokio::sync::Semaphore>,
    malformed_open: Arc<AtomicBool>,
    path: String,
    next_connection: AtomicUsize,
    observed: Observed,
    rejection: Rejection,
}

impl HandlerService for WriteService {
    type Item = WriteHandler;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        WriteHandler {
            reply: self.reply,
            withheld: self.withheld,
            release: self.release.clone(),
            malformed_open: self.malformed_open.clone(),
            connection: self.next_connection.fetch_add(1, Ordering::SeqCst),
            path: self.path.clone(),
            observed: self.observed.clone(),
            rejection: self.rejection.clone(),
        }
    }
}

struct WriteHandler {
    reply: Option<RequestStatus>,
    withheld: bool,
    release: Arc<tokio::sync::Semaphore>,
    malformed_open: Arc<AtomicBool>,
    connection: usize,
    path: String,
    observed: Observed,
    rejection: Rejection,
}

impl MessageHandler for WriteHandler {
    type Error = curvine_core_error::CommonErrorExt;

    // A matched terminal request runs asynchronously so the fixture can
    // withhold or reject its reply; everything else stays synchronous.
    fn is_sync(&self, msg: &Message) -> bool {
        self.reply != Some(msg.request_status())
            || !matches!(
                RpcCode::from(msg.code()),
                RpcCode::WriteBlock | RpcCode::ReadBlock | RpcCode::WriteBlocksBatch
            )
    }

    async fn async_handle(&self, msg: Message) -> Result<Message, Self::Error> {
        let response = self.handle(&msg)?;
        if self.withheld {
            let _permit = self.release.acquire().await.unwrap();
            Ok(response)
        } else if self.rejection.take() {
            Ok(msg.error_ext(&(self.rejection.error)()))
        } else {
            Ok(response)
        }
    }

    fn handle(&self, msg: &Message) -> Result<Message, Self::Error> {
        let code = RpcCode::from(msg.code());
        if matches!(
            code,
            RpcCode::WriteBlock | RpcCode::ReadBlock | RpcCode::WriteBlocksBatch
        ) {
            let status = msg.request_status();
            self.observed
                .lock()
                .unwrap()
                .push((self.connection, status));
            if status == RequestStatus::Open {
                let header = match code {
                    RpcCode::WriteBlock => {
                        let request: BlockWriteRequest = msg.parse_header()?;
                        if self.malformed_open.swap(false, Ordering::SeqCst) {
                            vec![0x80]
                        } else {
                            BlockWriteResponse {
                                id: request.block.id,
                                path: Some(self.path.clone()),
                                off: request.off,
                                block_size: request.block_size,
                                storage_type: StorageType::Disk.into(),
                                pipeline_status: None,
                            }
                            .encode_to_vec()
                        }
                    }
                    RpcCode::ReadBlock => {
                        let request: BlockReadRequest = msg.parse_header()?;
                        BlockReadResponse {
                            id: request.id,
                            len: request.len,
                            path: (!self.path.is_empty()).then(|| self.path.clone()),
                            storage_type: StorageType::Disk.into(),
                        }
                        .encode_to_vec()
                    }
                    RpcCode::WriteBlocksBatch => {
                        let request: BlocksBatchWriteRequest = msg.parse_header()?;
                        let responses = request
                            .blocks
                            .into_iter()
                            .map(|b| BlockWriteResponse {
                                id: b.id,
                                path: Some(format!("{}-{}", self.path, b.id)),
                                off: request.off,
                                block_size: request.block_size,
                                storage_type: StorageType::Disk.into(),
                                pipeline_status: None,
                            })
                            .collect();
                        BlocksBatchWriteResponse { responses }.encode_to_vec()
                    }
                    _ => unreachable!(),
                };
                return Ok(msg.success_with_data(
                    Some(bytes::BytesMut::from(header.as_slice())),
                    DataSlice::empty(),
                ));
            }
        }
        Ok(msg.success_with_data(None, DataSlice::empty()))
    }
}

struct TestEnv {
    release: Option<Arc<tokio::sync::Semaphore>>,
    context: Arc<FsContext>,
    worker: WorkerAddress,
    observed: Observed,
    path: PathBuf,
}

impl TestEnv {
    fn new() -> Self {
        Self::build(None, true, false)
    }

    /// `reply` is the terminal status whose reply the fixture withholds (or
    /// rejects); `malformed_open` truncates the first Open reply header.
    fn build(reply: Option<RequestStatus>, withheld: bool, malformed_open: bool) -> Self {
        let path = std::env::temp_dir().join(format!("curvine-local-write-{}", Utils::uuid()));
        let observed = Observed::default();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let has_reply = reply.is_some();
        let rt = Arc::new(Runtime::new("write-lifecycle", 2, 1));
        let port = NetUtils::hold_available_port();
        // Keep the blocked disk executor off the server's message handling.
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 2;
        let server = RpcServer::new(
            server_conf,
            WriteService {
                reply,
                withheld,
                release: release.clone(),
                malformed_open: Arc::new(AtomicBool::new(malformed_open)),
                path: path.to_string_lossy().into_owned(),
                next_connection: AtomicUsize::new(0),
                observed: observed.clone(),
                rejection: Rejection::default(),
            },
        );
        std::thread::spawn(move || server.block_on_start());
        let mut conf = ClusterConf::default();
        conf.client.conn_timeout_ms = 500;
        conf.client.data_timeout_ms = 500;
        conf.client.conn_retry_max_duration_ms = 2000;
        conf.client.conn_retry_min_sleep_ms = 10;
        conf.client.conn_retry_max_sleep_ms = 50;
        Self {
            release: has_reply.then_some(release),
            context: Arc::new(FsContext::with_rt(conf, rt).unwrap()),
            worker: WorkerAddress {
                worker_id: 1,
                hostname: "127.0.0.1".into(),
                ip_addr: "127.0.0.1".into(),
                rpc_port: u32::from(port),
                control_rpc_port: None,
                web_port: 1,
            },
            observed,
            path,
        }
    }

    fn block(len: i64) -> ExtendedBlock {
        ExtendedBlock::new(1, len, StorageType::Disk, FileType::File)
    }

    async fn local(&self) -> FsResult<BlockWriterLocal> {
        BlockWriterLocal::new(
            self.context.clone(),
            Self::block(0),
            self.worker.clone(),
            0,
            64,
        )
        .await
    }

    async fn remote(&self) -> FsResult<BlockWriterRemote> {
        BlockWriterRemote::new(&self.context, Self::block(0), self.worker.clone(), 0, 64).await
    }

    /// Worker connections that carried a request with the given status.
    fn requests(&self, status: RequestStatus) -> Vec<usize> {
        self.observed
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| *s == status)
            .map(|(connection, _)| *connection)
            .collect()
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if let Some(release) = &self.release {
            release.add_permits(1);
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Occupy the single blocking thread so the next blocking operation queues
/// deterministically; Drop releases it even when an assertion fails.
struct BlockingGate(Option<mpsc::Sender<()>>);

impl BlockingGate {
    async fn occupy(rt: &Runtime) -> Self {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        rt.spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        started_rx.await.unwrap();
        Self(Some(release_tx))
    }

    async fn drain(mut self, rt: &Runtime) {
        self.0.take().unwrap().send(()).unwrap();
        rt.spawn_blocking(|| {}).await.unwrap();
    }
}

impl Drop for BlockingGate {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[test]
fn cancelled_local_write_owns_borrowed_input_and_rejects_reuse() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.local().await.unwrap();
        let gate = BlockingGate::occupy(&rt).await;
        let mut input = b"original".to_vec();
        let mut pending = Box::pin(writer.write(DataSlice::mem_slice(&input)));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);
        // Mutate (rather than free) the caller's buffer so a missing ownership
        // copy fails deterministically, without any use-after-free.
        input.fill(b'x');
        gate.drain(&rt).await;

        assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
        assert_eq!(writer.pos(), 0, "unacknowledged write must not move pos");
        assert!(writer.blocking_write(DataSlice::from_str("bad")).is_err());
        assert!(writer.complete().await.is_err());
        assert!(writer.cancel().await.is_err());
        assert_eq!(env.requests(RequestStatus::Open), [0]);
    });
}

#[test]
fn local_writer_tracks_position_and_pools_after_acknowledged_terminal() {
    let env = TestEnv::new();
    env.context.clone_runtime().block_on(async {
        let mut writer = env.local().await.unwrap();
        writer.write(DataSlice::from_str("original")).await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!((writer.pos(), writer.len(), writer.remaining()), (8, 8, 56));
        writer.seek(2).await.unwrap();
        writer.blocking_write(DataSlice::from_str("XX")).unwrap();
        assert_eq!((writer.pos(), writer.len()), (4, 8));
        writer.complete().await.unwrap();
        assert_eq!(std::fs::read(&env.path).unwrap(), b"orXXinal");
        drop(writer);

        // Acknowledged Complete, then Cancel, both restore reuse.
        let mut next = env.local().await.unwrap();
        next.cancel().await.unwrap();
        drop(next);
        let mut third = env.local().await.unwrap();
        third.cancel().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 0, 0]);
    });
}

#[test]
fn dropped_cancelled_local_writer_does_not_lend_its_connection() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.local().await.unwrap();
        let gate = BlockingGate::occupy(&rt).await;
        let mut pending = Box::pin(writer.write(DataSlice::from_str("original")));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);
        drop(writer);

        // The detached task still owns its session; the next writer must open
        // a new RPC connection.
        let next = env.context.acquire_write(&env.worker).await.unwrap();
        let block = ExtendedBlock::new(2, 0, StorageType::Disk, FileType::File);
        let req_id = Utils::req_id();
        next.write_block(&block, 0, 64, req_id, 0, 64, true, Vec::new())
            .await
            .unwrap();
        next.write_commit(&block, 0, 64, req_id, 1, true)
            .await
            .unwrap();
        gate.drain(&rt).await;
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
        assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
    });
}

#[test]
fn cancelled_local_flush_seek_and_complete_reject_reuse() {
    for operation in ["flush", "seek", "complete"] {
        let env = TestEnv::new();
        let rt = env.context.clone_runtime();
        rt.block_on(async {
            let mut writer = env.local().await.unwrap();
            writer.write(DataSlice::from_str("original")).await.unwrap();
            let gate = BlockingGate::occupy(&rt).await;
            let mut pending = Box::pin(async {
                match operation {
                    "flush" => writer.flush().await,
                    "seek" => writer.seek(3).await,
                    "complete" => writer.complete().await,
                    _ => unreachable!(),
                }
            });
            assert!(poll!(&mut pending).is_pending());
            drop(pending);
            gate.drain(&rt).await;

            assert_eq!(writer.pos(), 8, "{operation}: unacknowledged position");
            assert!(writer.blocking_write(DataSlice::from_str("bad")).is_err());
            assert!(writer.flush().await.is_err());
            assert!(writer.seek(1).await.is_err());
            assert!(writer.complete().await.is_err());
            assert!(writer.cancel().await.is_err());
            assert_eq!(env.requests(RequestStatus::Open), [0]);
        });
    }
}

#[test]
fn cancelled_local_open_retires_its_rpc_connection() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let gate = BlockingGate::occupy(&rt).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), env.local())
                .await
                .is_err()
        );
        gate.drain(&rt).await;
        assert_eq!(env.requests(RequestStatus::Open), [0]);
        let mut next = env.local().await.unwrap();
        next.cancel().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
    });
}

#[test]
fn local_open_failure_rolls_back_only_fresh_allocations() {
    for (len, pos, expected) in [
        (8, 0, vec![RequestStatus::Open]),
        (0, 8, vec![RequestStatus::Open]),
        (0, 0, vec![RequestStatus::Open, RequestStatus::Cancel]),
    ] {
        let env = TestEnv::new();
        std::fs::create_dir(&env.path).unwrap();
        let result = env.context.clone_runtime().block_on(BlockWriterLocal::new(
            env.context.clone(),
            TestEnv::block(len),
            env.worker.clone(),
            pos,
            64,
        ));
        std::fs::remove_dir(&env.path).unwrap();
        assert!(result.is_err());
        let observed: Vec<_> = env
            .observed
            .lock()
            .unwrap()
            .iter()
            .map(|(_, s)| *s)
            .collect();
        assert_eq!(
            observed, expected,
            "len={len}, pos={pos}: only a fresh allocation may be cancelled"
        );
    }
}

#[test]
fn failed_local_terminal_rpc_retires_session() {
    // A withheld terminal reply is cancelled in flight; a rejected one errors.
    for (status, withheld) in [
        (RequestStatus::Complete, true),
        (RequestStatus::Cancel, false),
    ] {
        let env = TestEnv::build(Some(status), withheld, false);
        let rt = env.context.clone_runtime();
        rt.block_on(async {
            let mut writer = env.local().await.unwrap();
            writer.write(DataSlice::from_str("original")).await.unwrap();
            let mut pending = Box::pin(async {
                match status {
                    RequestStatus::Complete => writer.complete().await,
                    RequestStatus::Cancel => writer.cancel().await,
                    _ => unreachable!(),
                }
            });
            if withheld {
                // Cancel the in-flight terminal RPC once the server has it.
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        tokio::select! {
                            result = &mut pending => panic!("withheld RPC completed: {result:?}"),
                            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                        }
                        if env.observed.lock().unwrap().contains(&(0, status)) {
                            break;
                        }
                    }
                })
                .await
                .expect("terminal RPC must reach the server before cancellation");
            } else {
                let result = tokio::time::timeout(Duration::from_secs(3), &mut pending)
                    .await
                    .expect("terminal RPC must return an error");
                assert!(result.is_err());
            }
            drop(pending);
            // Every entry point must fail before it can mutate local data.
            assert!(writer.blocking_write(DataSlice::from_str("bad")).is_err());
            assert!(writer.write(DataSlice::from_str("bad")).await.is_err());
            assert!(writer.complete().await.is_err());
            assert!(writer.cancel().await.is_err());
            assert_eq!((writer.pos(), writer.len()), (8, 8));
            assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
            drop(writer);

            // A new owner must not receive the abandoned connection.
            let client = env.context.acquire_write(&env.worker).await.unwrap();
            client
                .write_block(
                    &ExtendedBlock::new(2, 0, StorageType::Disk, FileType::File),
                    0,
                    64,
                    Utils::req_id(),
                    0,
                    64,
                    true,
                    Vec::new(),
                )
                .await
                .unwrap();
            assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
        });
    }
}

#[test]
fn remote_writer_retires_unfinished_and_malformed_opens() {
    let env = TestEnv::new();
    env.context.clone_runtime().block_on(async {
        // Open succeeded and its reply was fully consumed; the lease is held.
        drop(env.remote().await.unwrap());
        let mut next = env.remote().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
        next.cancel().await.unwrap();
        // Acknowledged Cancel returns the connection to the pool for reuse.
        let mut third = env.remote().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1, 1]);
        third.complete().await.unwrap();
    });

    let env = TestEnv::build(None, true, true);
    env.context.clone_runtime().block_on(async {
        assert!(env.remote().await.is_err());
        let mut next = env.remote().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
        // A malformed reply must not trigger a speculative block deletion.
        assert_eq!(env.observed.lock().unwrap().len(), 2);
        next.cancel().await.unwrap();
    });
}

#[test]
fn cancelled_remote_write_rejects_reuse_and_does_not_pool() {
    let env = TestEnv::build(Some(RequestStatus::Running), true, false);
    env.context.clone_runtime().block_on(async {
        let mut writer = env.remote().await.unwrap();
        let mut pending = Box::pin(writer.write(DataSlice::from_str("hello")));
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                tokio::select! {
                    result = &mut pending => panic!("withheld Running RPC completed: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
                if env
                    .observed
                    .lock()
                    .unwrap()
                    .contains(&(0, RequestStatus::Running))
                {
                    break;
                }
            }
        })
        .await
        .expect("Running RPC must reach the server before cancellation");
        drop(pending);

        // InFlightGuard poisoned and closed the connection on cancellation.
        assert!(writer.write(DataSlice::from_str("more")).await.is_err());
        assert!(writer.complete().await.is_err());
        assert!(writer.cancel().await.is_err());
        drop(writer);

        // The next remote writer must open a fresh TCP connection.
        let mut next = env.remote().await.unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);
        next.cancel().await.unwrap();
    });
}

fn spawn_mock_worker(
    worker_id: u32,
    reject_status: Option<RequestStatus>,
) -> (WorkerAddress, Observed) {
    spawn_mock_worker_with(worker_id, reject_status, Rejection::default())
}

fn spawn_mock_worker_with(
    worker_id: u32,
    reject_status: Option<RequestStatus>,
    rejection: Rejection,
) -> (WorkerAddress, Observed) {
    let observed = Observed::default();
    let port = NetUtils::hold_available_port();
    let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
    server_conf.io_threads = 2;
    server_conf.worker_threads = 2;
    let server = RpcServer::new(
        server_conf,
        WriteService {
            reply: reject_status,
            withheld: false,
            release: Arc::new(tokio::sync::Semaphore::new(0)),
            malformed_open: Arc::new(AtomicBool::new(false)),
            path: String::new(),
            next_connection: AtomicUsize::new(0),
            observed: observed.clone(),
            rejection,
        },
    );
    std::thread::spawn(move || server.block_on_start());
    let addr = WorkerAddress {
        worker_id,
        hostname: format!("worker-{worker_id}"),
        ip_addr: "127.0.0.1".into(),
        rpc_port: u32::from(port),
        web_port: 1,
        control_rpc_port: None,
    };
    (addr, observed)
}

fn spawn_withheld_mock_worker(
    worker_id: u32,
    withhold_status: RequestStatus,
) -> (WorkerAddress, Observed, Arc<tokio::sync::Semaphore>) {
    let observed = Observed::default();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let port = NetUtils::hold_available_port();
    let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
    server_conf.io_threads = 2;
    server_conf.worker_threads = 2;
    let server = RpcServer::new(
        server_conf,
        WriteService {
            reply: Some(withhold_status),
            withheld: true,
            release: release.clone(),
            malformed_open: Arc::new(AtomicBool::new(false)),
            path: String::new(),
            next_connection: AtomicUsize::new(0),
            observed: observed.clone(),
            rejection: Rejection::default(),
        },
    );
    std::thread::spawn(move || server.block_on_start());
    let addr = WorkerAddress {
        worker_id,
        hostname: format!("worker-{worker_id}"),
        ip_addr: "127.0.0.1".into(),
        rpc_port: u32::from(port),
        web_port: 1,
        control_rpc_port: None,
    };
    (addr, observed, release)
}

// The #2884 degradation tests assert that one rejected request excludes the
// worker. Their fixture rejects with a generic error, which the worker circuit
// breaker (#2967) counts as transient, so they run with a threshold of 1.
fn remote_test_context() -> Arc<FsContext> {
    remote_test_context_with_threshold(1)
}

fn remote_test_context_with_threshold(threshold: usize) -> Arc<FsContext> {
    let rt = Arc::new(Runtime::new("write-degrade", 2, 2));
    let mut conf = ClusterConf::default();
    conf.client.failed_worker_transient_threshold = threshold;
    conf.client.short_circuit = false;
    conf.client.conn_timeout_ms = 500;
    conf.client.data_timeout_ms = 500;
    conf.client.conn_retry_max_duration_ms = 2000;
    conf.client.conn_retry_min_sleep_ms = 10;
    conf.client.conn_retry_max_sleep_ms = 50;
    Arc::new(FsContext::with_rt(conf, rt).unwrap())
}

fn observed_connections(observed: &Observed, status: RequestStatus) -> Vec<usize> {
    observed
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, s)| *s == status)
        .map(|(conn, _)| *conn)
        .collect()
}

#[test]
fn three_replica_write_survives_one_failed_worker_and_commits_two() {
    let (w1, obs1) = spawn_mock_worker(1, None);
    let (w2, obs2) = spawn_mock_worker(2, None);
    let (w3, obs3) = spawn_mock_worker(3, Some(RequestStatus::Running));
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(100, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone(), w3.clone()]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();

        // First write hits w3 error -> w3 evicted, write succeeds on w1 & w2.
        writer.write(DataSlice::from_str("hello")).await.unwrap();
        assert!(ctx.is_failed_worker(&w3));
        assert!(!ctx.is_failed_worker(&w1));
        assert!(!ctx.is_failed_worker(&w2));

        // Second write + flush + complete only go to surviving w1 & w2.
        writer.write(DataSlice::from_str("world")).await.unwrap();
        writer.flush().await.unwrap();
        let commit = writer.complete().await.unwrap();

        let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        assert_eq!(committed_ids, vec![1, 2]);
        assert_eq!(commit.block_len, 10);
        assert_eq!(observed_connections(&obs3, RequestStatus::Running).len(), 1);
        assert_eq!(
            observed_connections(&obs3, RequestStatus::Complete).len(),
            0
        );

        // Surviving w1 & w2 connections returned to pool; failed w3 did not.
        // Background best-effort Cancel opens a fresh connection on w3 to
        // reclaim its partial Writing replica.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if !observed_connections(&obs3, RequestStatus::Cancel).is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("evicted fresh replica must receive async best-effort Cancel");

        let mut next1 = BlockWriterRemote::new(&ctx, TestEnv::block(0), w1, 0, 64)
            .await
            .unwrap();
        let mut next2 = BlockWriterRemote::new(&ctx, TestEnv::block(0), w2, 0, 64)
            .await
            .unwrap();
        assert_eq!(observed_connections(&obs1, RequestStatus::Open), [0, 0]);
        assert_eq!(observed_connections(&obs2, RequestStatus::Open), [0, 0]);
        assert_eq!(observed_connections(&obs3, RequestStatus::Open), [0, 1]);
        assert_eq!(observed_connections(&obs3, RequestStatus::Cancel), [1]);
        next1.cancel().await.unwrap();
        next2.cancel().await.unwrap();
    });
}

#[test]
fn three_replica_open_degrades_when_one_worker_fails() {
    let (w1, _obs1) = spawn_mock_worker(61, None);
    let (w2, _obs2) = spawn_mock_worker(62, Some(RequestStatus::Open));
    let (w3, _obs3) = spawn_mock_worker(63, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(105, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone(), w3.clone()]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();
        // Open failures are classified like mid-stream ones; the fixture's
        // generic error is transient and this context's threshold is 1.
        assert!(ctx.is_failed_worker(&w2));
        assert!(!ctx.is_failed_worker(&w1));
        assert!(!ctx.is_failed_worker(&w3));

        writer
            .write(DataSlice::from_str("open-degrade"))
            .await
            .unwrap();
        let commit = writer.complete().await.unwrap();
        let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        assert_eq!(committed_ids, vec![61, 63]);

        // Committed reopen must still fail when any replica fails to open.
        let committed = ExtendedBlock::new(106, 64, StorageType::Disk, FileType::File);
        let locate_committed = LocatedBlock::new(committed, vec![w1, w2, w3]);
        assert!(BlockWriter::new(ctx.clone(), locate_committed, 0, 64)
            .await
            .is_err());
    });
}

/// Answers replacement requests (#2966) in order and records the failed ids
/// each one sent.
struct ScriptedReplacer {
    answers: Mutex<VecDeque<FsResult<LocatedBlock>>>,
    requests: Mutex<Vec<Vec<u32>>>,
}

impl ScriptedReplacer {
    fn new(answer: FsResult<LocatedBlock>) -> Self {
        Self::with_answers(vec![answer])
    }

    fn with_answers(answers: Vec<FsResult<LocatedBlock>>) -> Self {
        Self {
            answers: Mutex::new(answers.into()),
            requests: Mutex::new(Vec::new()),
        }
    }
}

impl ReplicaReplacer for ScriptedReplacer {
    async fn replace(&self, _block: &ExtendedBlock, failed: &[u32]) -> FsResult<LocatedBlock> {
        self.requests.lock().unwrap().push(failed.to_vec());
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(FsError::common("no more replacements")))
    }
}

#[test]
fn three_replica_open_replaces_the_failed_worker_and_commits_three() {
    let (w1, _obs1) = spawn_mock_worker(71, None);
    let (w2, obs2) = spawn_mock_worker(72, Some(RequestStatus::Open));
    let (w3, _obs3) = spawn_mock_worker(73, None);
    let (w4, obs4) = spawn_mock_worker(74, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(107, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block.clone(), vec![w1.clone(), w2.clone(), w3.clone()]);
        let replacer = ScriptedReplacer::new(Ok(LocatedBlock::new(
            block,
            vec![w1.clone(), w3.clone(), w4.clone()],
        )));
        let mut writer =
            BlockWriter::open_with_replacer(ctx.clone(), locate, 0, 64, Some(&replacer))
                .await
                .unwrap();
        assert!(ctx.is_failed_worker(&w2));
        assert_eq!(*replacer.requests.lock().unwrap(), vec![vec![72]]);
        let open_ids: Vec<u32> = writer
            .located_block()
            .locs
            .iter()
            .map(|w| w.worker_id)
            .collect();
        assert_eq!(open_ids, vec![71, 73, 74]);

        writer
            .write(DataSlice::from_str("open-replace"))
            .await
            .unwrap();
        let commit = writer.complete().await.unwrap();
        let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        assert_eq!(committed_ids, vec![71, 73, 74]);
        assert_eq!(commit.block_len, 12);
        assert_eq!(
            observed_connections(&obs4, RequestStatus::Complete).len(),
            1,
            "the replacement worker must receive the block"
        );

        // The failed worker saw exactly the rejected Open and no data.
        assert_eq!(observed_connections(&obs2, RequestStatus::Running).len(), 0);
    });
}

#[test]
fn three_replica_open_degrades_when_no_replacement_is_available() {
    let (w1, _obs1) = spawn_mock_worker(81, None);
    let (w2, _obs2) = spawn_mock_worker(82, Some(RequestStatus::Open));
    let (w3, _obs3) = spawn_mock_worker(83, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(108, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone(), w3.clone()]);
        // What the master answers when it has no spare worker.
        let replacer = ScriptedReplacer::new(Err(FsError::no_available_worker(
            "No available worker found",
        )));
        let degraded = || {
            FsContext::get_metrics()
                .write_replica_replacement
                .with_label_values(&["degraded"])
                .get()
        };
        let before = degraded();
        let mut writer =
            BlockWriter::open_with_replacer(ctx.clone(), locate, 0, 64, Some(&replacer))
                .await
                .unwrap();
        assert_eq!(replacer.requests.lock().unwrap().len(), 1);
        assert_eq!(degraded() - before, 1, "no spare worker counts as degraded");

        writer.write(DataSlice::from_str("degrade")).await.unwrap();
        let commit = writer.complete().await.unwrap();
        let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        assert_eq!(committed_ids, vec![81, 83]);
    });
}

#[test]
fn committed_reopen_never_asks_for_a_replacement() {
    let (w1, _obs1) = spawn_mock_worker(91, None);
    let (w2, _obs2) = spawn_mock_worker(92, Some(RequestStatus::Open));
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let committed = ExtendedBlock::new(109, 64, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(committed.clone(), vec![w1.clone(), w2.clone()]);
        let replacer = ScriptedReplacer::new(Ok(LocatedBlock::new(committed, vec![w1])));
        assert!(
            BlockWriter::open_with_replacer(ctx.clone(), locate, 0, 64, Some(&replacer))
                .await
                .is_err()
        );
        assert!(replacer.requests.lock().unwrap().is_empty());
    });
}

#[test]
fn three_replica_complete_survives_one_failed_worker() {
    let (w1, _obs1) = spawn_mock_worker(11, None);
    let (w2, _obs2) = spawn_mock_worker(12, Some(RequestStatus::Complete));
    let (w3, _obs3) = spawn_mock_worker(13, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(101, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone(), w3.clone()]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();

        writer.write(DataSlice::from_str("payload")).await.unwrap();
        let commit = writer.complete().await.unwrap();

        let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        assert_eq!(committed_ids, vec![11, 13]);
        assert_eq!(commit.block_len, 7);
        assert!(ctx.is_failed_worker(&w2));
    });
}

#[test]
fn committed_reopen_does_not_degrade_when_one_replica_fails() {
    let (w1, obs1) = spawn_mock_worker(21, None);
    let (w2, _obs2) = spawn_mock_worker(22, Some(RequestStatus::Running));
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        // len = 64 signals a committed block reopen; dropping a replica would
        // risk stale reads because Master only appends locations on commit.
        let block = ExtendedBlock::new(102, 64, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1, w2.clone()]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();

        let err = writer
            .write(DataSlice::from_str("overwrite"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("failed to write block on"));
        assert!(ctx.is_failed_worker(&w2));

        // Strict failure must be latched: subsequent mutating ops and complete()
        // must fail rather than succeeding against surviving replicas only.
        assert!(writer
            .write(DataSlice::from_str("after-err"))
            .await
            .is_err());
        assert!(writer.flush().await.is_err());
        assert!(writer.seek(0).await.is_err());
        assert!(writer.complete().await.is_err());

        // Best-effort cleanup of surviving replica remains usable.
        writer.cancel().await.unwrap();
        assert_eq!(observed_connections(&obs1, RequestStatus::Cancel), [0]);
    });
}

#[test]
fn cancelled_write_after_one_replica_acks_latches_writer_unusable() {
    let (w1, obs1) = spawn_mock_worker(31, None);
    let (w2, obs2, _release2) = spawn_withheld_mock_worker(32, RequestStatus::Running);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(103, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1, w2]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();

        {
            let mut pending = Box::pin(writer.write(DataSlice::from_str("chunk")));
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    tokio::select! {
                        result = &mut pending => panic!("withheld write completed: {result:?}"),
                        _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                    }
                    let w1_acked = obs1.lock().unwrap().contains(&(0, RequestStatus::Running));
                    let w2_seen = obs2.lock().unwrap().contains(&(0, RequestStatus::Running));
                    if w1_acked && w2_seen {
                        break;
                    }
                }
            })
            .await
            .expect("both replicas must receive Running before cancellation");
        }

        // Retrying write() or calling complete() must be rejected so the chunk
        // cannot be duplicated on w1 while evicting w2.
        let retry_err = writer
            .write(DataSlice::from_str("chunk"))
            .await
            .unwrap_err();
        assert!(retry_err.to_string().contains("unusable"));
        assert!(writer.complete().await.is_err());
        assert_eq!(observed_connections(&obs1, RequestStatus::Running).len(), 1);
    });
}

#[test]
fn degraded_commit_prunes_cached_locations_for_seek_back_reopen() {
    let (w1, obs1) = spawn_mock_worker(41, None);
    let (w2, obs2) = spawn_mock_worker(42, Some(RequestStatus::Running));
    let (w3, obs3) = spawn_mock_worker(43, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let mut status = FileStatus::with_name(1, "seek-back".into(), false);
        status.block_size = 64;
        let mut file_blocks = WriteFileBlocks::new(FileBlocks::new(status, vec![]));

        let b0 = ExtendedBlock::new(201, 0, StorageType::Disk, FileType::File);
        let lb0 = LocatedBlock::new(b0, vec![w1.clone(), w2.clone(), w3.clone()]);
        file_blocks.add_block(lb0.clone()).unwrap();

        let mut writer0 = BlockWriter::new(ctx.clone(), lb0, 0, 64).await.unwrap();
        writer0.write(DataSlice::from_str("block0")).await.unwrap();
        let commit0 = writer0.complete().await.unwrap();
        assert_eq!(
            commit0
                .locations
                .iter()
                .map(|l| l.worker_id)
                .collect::<Vec<_>>(),
            vec![41, 43]
        );
        file_blocks.add_commit(commit0).unwrap();

        // Advance to block 1.
        let b1 = ExtendedBlock::new(202, 0, StorageType::Disk, FileType::File);
        let lb1 = LocatedBlock::new(b1, vec![w1.clone(), w3.clone()]);
        file_blocks.add_block(lb1.clone()).unwrap();
        let mut writer1 = BlockWriter::new(ctx.clone(), lb1, 0, 64).await.unwrap();
        writer1.write(DataSlice::from_str("block1")).await.unwrap();
        let commit1 = writer1.complete().await.unwrap();
        file_blocks.add_commit(commit1).unwrap();

        // Seek back to block 0: cached LocatedBlock must have pruned evicted w2.
        let (off, reopen_lb0) = file_blocks.get_block(0).unwrap();
        assert_eq!(off, 0);
        assert_eq!(
            reopen_lb0
                .locs
                .iter()
                .map(|l| l.worker_id)
                .collect::<Vec<_>>(),
            vec![41, 43]
        );
        // Wait for the detached best-effort Cancel spawned on w2 eviction to
        // land before snapshotting w2's Open count for the seek-back reopen.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if !observed_connections(&obs2, RequestStatus::Cancel).is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("timed out waiting for best-effort cancel on evicted worker");

        let w2_opens_before = observed_connections(&obs2, RequestStatus::Open).len();
        let mut reopen = BlockWriter::new(ctx.clone(), reopen_lb0, off, 64)
            .await
            .unwrap();
        reopen.write(DataSlice::from_str("patch")).await.unwrap();
        let commit_reopen = reopen.complete().await.unwrap();
        assert_eq!(
            commit_reopen
                .locations
                .iter()
                .map(|l| l.worker_id)
                .collect::<Vec<_>>(),
            vec![41, 43]
        );
        assert_eq!(
            observed_connections(&obs2, RequestStatus::Open).len(),
            w2_opens_before
        );
        assert!(observed_connections(&obs1, RequestStatus::Complete).len() >= 3);
        assert!(observed_connections(&obs3, RequestStatus::Complete).len() >= 3);
    });
}

#[test]
fn out_of_range_seek_preserves_healthy_replicas_and_workers() {
    let (w1, _obs1) = spawn_mock_worker(51, None);
    let (w2, _obs2) = spawn_mock_worker(52, None);
    let ctx = remote_test_context();

    ctx.clone_runtime().block_on(async {
        let block = ExtendedBlock::new(104, 0, StorageType::Disk, FileType::File);
        let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone()]);
        let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();

        let err = writer.seek(65).await.unwrap_err();
        assert!(err.to_string().contains("exceeds block capacity"));
        assert!(!ctx.is_failed_worker(&w1));
        assert!(!ctx.is_failed_worker(&w2));

        // Writer remains healthy and commits both replicas.
        writer.write(DataSlice::from_str("ok")).await.unwrap();
        let commit = writer.complete().await.unwrap();
        assert_eq!(
            commit
                .locations
                .iter()
                .map(|l| l.worker_id)
                .collect::<Vec<_>>(),
            vec![51, 52]
        );
    });
}

#[test]
fn cancelled_local_and_remote_reader_complete_retires_connection() {
    let env = TestEnv::build(Some(RequestStatus::Complete), true, false);
    std::fs::write(&env.path, vec![1u8; 64]).unwrap();

    let mut local_worker = env.worker.clone();
    local_worker.hostname = env.context.conf().client.hostname.clone();
    assert!(
        env.context.is_local_worker(&local_worker),
        "first reader must exercise BlockReaderLocal"
    );

    env.context.clone_runtime().block_on(async {
        let mut local_reader = BlockReader::new(
            env.context.clone(),
            LocatedBlock::new(TestEnv::block(64), vec![local_worker]),
            0,
        )
        .await
        .unwrap();

        let mut pending = Box::pin(local_reader.complete());
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                tokio::select! {
                    result = &mut pending => panic!("withheld Complete RPC completed: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
                if env
                    .observed
                    .lock()
                    .unwrap()
                    .contains(&(0, RequestStatus::Complete))
                {
                    break;
                }
            }
        })
        .await
        .expect("Complete RPC must reach the server before cancellation");
        drop(pending);

        // Cancelled complete() must close the socket rather than pooling it,
        // and the local reader session is no longer reusable for read().
        assert!(local_reader.read().await.is_err());
        drop(local_reader);

        // Next reader must open a fresh TCP connection (connection 1).
        let mut remote_reader =
            BlockReaderRemote::new(&env.context, TestEnv::block(64), env.worker.clone(), 0, 64)
                .await
                .unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1]);

        let mut pending_remote = Box::pin(remote_reader.complete());
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                tokio::select! {
                    result = &mut pending_remote => panic!("withheld Complete RPC completed: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
                if env
                    .observed
                    .lock()
                    .unwrap()
                    .contains(&(1, RequestStatus::Complete))
                {
                    break;
                }
            }
        })
        .await
        .expect("remote Complete RPC must reach the server before cancellation");
        drop(pending_remote);

        assert!(remote_reader.complete().await.is_err());
        drop(remote_reader);

        let probe =
            BlockReaderRemote::new(&env.context, TestEnv::block(64), env.worker.clone(), 0, 64)
                .await
                .unwrap();
        assert_eq!(env.requests(RequestStatus::Open), [0, 1, 2]);
        drop(probe);
    });
}

#[test]
fn cancelled_batch_local_writer_slot_rejects_reuse() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    let blocks = vec![
        ExtendedBlock::new(201, 0, StorageType::Disk, FileType::File),
        ExtendedBlock::new(202, 0, StorageType::Disk, FileType::File),
    ];

    rt.block_on(async {
        let mut batch =
            BatchBlockWriterLocal::new(env.context.clone(), blocks, env.worker.clone(), 0)
                .await
                .unwrap();
        let p1 = Path::from_str("/a").unwrap();
        let p2 = Path::from_str("/b").unwrap();

        let gate = BlockingGate::occupy(&rt).await;
        {
            let files = [(&p1, "hello"), (&p2, "world")];
            let mut pending = Box::pin(batch.write(&files));
            assert!(poll!(pending.as_mut()).is_pending());
        }
        drop(gate);

        let err = batch
            .write(&[(&p1, "more"), (&p2, "data")])
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("unavailable after a cancelled or failed operation"));

        let err = batch.flush().await.unwrap_err();
        assert!(err
            .to_string()
            .contains("unavailable after a cancelled or failed operation"));

        let _ = batch.cancel().await;
    });

    for id in [201, 202] {
        let _ = std::fs::remove_file(format!("{}-{id}", env.path.display()));
    }
}

// Worker circuit breaker (#2967): mid-stream replica errors are classified
// before they exclude a worker from later block allocations.

fn rejection(error: RejectError, budget: Option<usize>) -> (Rejection, Option<Arc<AtomicUsize>>) {
    let budget = budget.map(|n| Arc::new(AtomicUsize::new(n)));
    (
        Rejection {
            error,
            budget: budget.clone(),
        },
        budget,
    )
}

fn transient() -> RejectError {
    Arc::new(|| curvine_error::FsError::common("transient hiccup"))
}

// Write one fresh two-replica block on `w1` and `w2` and commit it. Returns the
// committed worker ids.
async fn write_block(
    ctx: &Arc<FsContext>,
    id: i64,
    w1: &WorkerAddress,
    w2: &WorkerAddress,
) -> Vec<u32> {
    let block = ExtendedBlock::new(id, 0, StorageType::Disk, FileType::File);
    let locate = LocatedBlock::new(block, vec![w1.clone(), w2.clone()]);
    let mut writer = BlockWriter::new(ctx.clone(), locate, 0, 64).await.unwrap();
    writer.write(DataSlice::from_str("breaker")).await.unwrap();
    let commit = writer.complete().await.unwrap();
    commit.locations.iter().map(|l| l.worker_id).collect()
}

#[test]
fn single_transient_write_error_does_not_exclude_worker() {
    let (w1, _obs1) = spawn_mock_worker(201, None);
    let (reject, _) = rejection(transient(), Some(1));
    let (w2, _obs2) = spawn_mock_worker_with(202, Some(RequestStatus::Running), reject);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        // The replica still leaves this block's pipeline...
        assert_eq!(write_block(&ctx, 300, &w1, &w2).await, vec![201]);
        // ...but the worker stays allocatable.
        assert!(!ctx.is_failed_worker(&w2));
        assert!(ctx.exclude_workers().is_empty());
    });
}

#[test]
fn repeated_transient_write_errors_trip_the_breaker() {
    let (w1, _obs1) = spawn_mock_worker(211, None);
    let (reject, _) = rejection(transient(), None);
    let (w2, _obs2) = spawn_mock_worker_with(212, Some(RequestStatus::Running), reject);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        for (i, id) in (310..313).enumerate() {
            assert_eq!(write_block(&ctx, id, &w1, &w2).await, vec![211]);
            let tripped = i == 2;
            assert_eq!(ctx.is_failed_worker(&w2), tripped, "after error {}", i + 1);
        }
        assert_eq!(ctx.exclude_workers(), vec![212]);
        assert!(!ctx.is_failed_worker(&w1));
    });
}

#[test]
fn hard_write_error_trips_the_breaker_immediately() {
    let (w1, _obs1) = spawn_mock_worker(221, None);
    let (reject, _) = rejection(
        Arc::new(|| curvine_error::FsError::disk_out_of_space("no space left on any dir")),
        Some(1),
    );
    let (w2, _obs2) = spawn_mock_worker_with(222, Some(RequestStatus::Running), reject);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        assert_eq!(write_block(&ctx, 320, &w1, &w2).await, vec![221]);
        assert!(ctx.is_failed_worker(&w2));
        assert_eq!(ctx.exclude_workers(), vec![222]);
    });
}

#[test]
fn successful_complete_resets_the_transient_count() {
    let (w1, _obs1) = spawn_mock_worker(231, None);
    let (reject, budget) = rejection(transient(), Some(2));
    let budget = budget.unwrap();
    let (w2, _obs2) = spawn_mock_worker_with(232, Some(RequestStatus::Running), reject);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        // Two transient errors: one short of the threshold.
        assert_eq!(write_block(&ctx, 330, &w1, &w2).await, vec![231]);
        assert_eq!(write_block(&ctx, 331, &w1, &w2).await, vec![231]);
        assert!(!ctx.is_failed_worker(&w2));

        // The budget is spent, so w2 commits the next block and its count resets.
        assert_eq!(write_block(&ctx, 332, &w1, &w2).await, vec![231, 232]);

        // Two more errors would trip a breaker that had kept counting.
        budget.store(2, Ordering::SeqCst);
        assert_eq!(write_block(&ctx, 333, &w1, &w2).await, vec![231]);
        assert_eq!(write_block(&ctx, 334, &w1, &w2).await, vec![231]);
        assert!(!ctx.is_failed_worker(&w2));
    });
}

#[test]
fn request_level_write_errors_never_exclude_the_worker() {
    let (w1, _obs1) = spawn_mock_worker(241, None);
    let (reject, _) = rejection(
        Arc::new(|| curvine_error::FsError::block_not_found(340)),
        None,
    );
    let (w2, _obs2) = spawn_mock_worker_with(242, Some(RequestStatus::Running), reject);
    // Even a threshold of 1 must not exclude a worker for a request-level error.
    let ctx = remote_test_context_with_threshold(1);

    ctx.clone_runtime().block_on(async {
        for id in 340..345 {
            assert_eq!(write_block(&ctx, id, &w1, &w2).await, vec![241]);
            assert!(!ctx.is_failed_worker(&w2));
        }
        assert!(ctx.exclude_workers().is_empty());
    });
}

#[test]
fn connection_refused_trips_the_breaker_immediately() {
    // A port nothing listens on: connecting is refused. The socket stays bound,
    // without listening, until the test ends, so no mock worker that another
    // test starts meanwhile can take the port before the client connects.
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = held.local_addr().unwrap().port();
    let dead = WorkerAddress {
        worker_id: 252,
        hostname: "worker-252".into(),
        ip_addr: "127.0.0.1".into(),
        rpc_port: u32::from(port),
        control_rpc_port: None,
        web_port: 1,
    };
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        let err: curvine_error::FsError = ctx.block_client(&dead).await.err().unwrap().into();
        assert_eq!(
            ctx.record_worker_failure(&dead, &err),
            FailureTransition::TrippedHard,
            "{err}"
        );
        assert!(ctx.is_failed_worker(&dead));
        assert_eq!(ctx.exclude_workers(), vec![252]);
    });
    drop(held);
}

#[test]
fn request_level_open_error_does_not_exclude_the_worker() {
    let (w1, _obs1) = spawn_mock_worker(261, None);
    let (reject, _) = rejection(
        Arc::new(|| {
            curvine_error::FsError::BlockIsWriting(curvine_core_error::ErrorImpl::with_source(
                "block 360 is already being written".into(),
            ))
        }),
        None,
    );
    let (w2, _obs2) = spawn_mock_worker_with(262, Some(RequestStatus::Open), reject);
    // Even a threshold of 1 must not exclude a worker for a request-level
    // error at Open.
    let ctx = remote_test_context_with_threshold(1);

    ctx.clone_runtime().block_on(async {
        // The open degrades past w2, but w2 stays allocatable.
        assert_eq!(write_block(&ctx, 360, &w1, &w2).await, vec![261]);
        assert!(!ctx.is_failed_worker(&w2));
        assert!(ctx.exclude_workers().is_empty());
    });
}

// Open a one-block batch on `workers`, write it and complete it.
async fn write_batch(ctx: &Arc<FsContext>, id: i64, workers: &[&WorkerAddress]) -> FsResult<()> {
    let block = ExtendedBlock::new(id, 0, StorageType::Disk, FileType::File);
    let locate = LocatedBlock::new(block, workers.iter().map(|w| (*w).clone()).collect());
    let mut batch = BatchBlockWriter::new(ctx.clone(), vec![locate]).await?;
    let path = Path::from_str(format!("/batch-{id}")).unwrap();
    batch.write(&[(&path, "batch")]).await?;
    batch.complete().await?;
    Ok(())
}

#[test]
fn batch_write_errors_are_classified_by_the_breaker() {
    let (w1, _obs1) = spawn_mock_worker(271, None);
    let (reject, _) = rejection(transient(), Some(1));
    let (transient_worker, _) = spawn_mock_worker_with(272, Some(RequestStatus::Running), reject);
    let (reject, _) = rejection(
        Arc::new(|| curvine_error::FsError::disk_out_of_space("no space left on any dir")),
        None,
    );
    let (hard_worker, _) = spawn_mock_worker_with(273, Some(RequestStatus::Running), reject);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        // One transient batch write error is below the threshold.
        assert!(write_batch(&ctx, 370, &[&w1, &transient_worker])
            .await
            .is_err());
        assert!(!ctx.is_failed_worker(&transient_worker));
        assert!(ctx.exclude_workers().is_empty());
        // The rejection budget is spent, so the next batch completes on it.
        write_batch(&ctx, 371, &[&w1, &transient_worker])
            .await
            .unwrap();

        // A hard batch write error trips the breaker at once.
        assert!(write_batch(&ctx, 372, &[&w1, &hard_worker]).await.is_err());
        assert!(ctx.is_failed_worker(&hard_worker));
        assert_eq!(ctx.exclude_workers(), vec![273]);
        assert!(!ctx.is_failed_worker(&w1));
        assert!(!ctx.is_failed_worker(&transient_worker));
    });
}

// Replacement workers (#2966) go through the same breaker as the original
// replicas (#2967): their open errors are classified, not hard-excluded.

// Write fresh block `id` opened on `[w1, w2, w3]` while a scripted master
// answers the first replacement request with `[w1, w3, w4]` and the second
// with `[w1, w3, w5]`. Returns the failed ids sent with each request, the
// replicas the writer opened and the replicas that committed the block.
async fn write_with_two_replacements(
    ctx: &Arc<FsContext>,
    id: i64,
    [w1, w2, w3, w4, w5]: [&WorkerAddress; 5],
) -> (Vec<Vec<u32>>, Vec<u32>, Vec<u32>) {
    let block = ExtendedBlock::new(id, 0, StorageType::Disk, FileType::File);
    let replicas = |workers: [&WorkerAddress; 3]| {
        LocatedBlock::new(block.clone(), workers.into_iter().cloned().collect())
    };
    let replacer = ScriptedReplacer::with_answers(vec![
        Ok(replicas([w1, w3, w4])),
        Ok(replicas([w1, w3, w5])),
    ]);
    let locate = replicas([w1, w2, w3]);
    let mut writer = BlockWriter::open_with_replacer(ctx.clone(), locate, 0, 64, Some(&replacer))
        .await
        .unwrap();
    let open_ids: Vec<u32> = writer
        .located_block()
        .locs
        .iter()
        .map(|w| w.worker_id)
        .collect();
    writer.write(DataSlice::from_str("replaced")).await.unwrap();
    let commit = writer.complete().await.unwrap();
    let committed_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
    let requests = replacer.requests.lock().unwrap().clone();
    (requests, open_ids, committed_ids)
}

/// A request-level open error on a replacement worker drops it from the block
/// but leaves it allocatable. The original replica w2 also fails its open with
/// `BlockIsWriting`, so routing either call site (the open callback or the
/// replacement `on_failure`) back to `add_failed_worker` fails this test.
#[test]
fn request_level_open_error_on_a_replacement_worker_does_not_exclude_it() {
    let (reject, _) = rejection(
        Arc::new(|| {
            FsError::BlockIsWriting(curvine_core_error::ErrorImpl::with_source(
                "block 380 is already being written".into(),
            ))
        }),
        None,
    );
    let (w1, _obs1) = spawn_mock_worker(281, None);
    let (w2, _obs2) = spawn_mock_worker_with(282, Some(RequestStatus::Open), reject.clone());
    let (w3, _obs3) = spawn_mock_worker(283, None);
    let (w4, _obs4) = spawn_mock_worker_with(284, Some(RequestStatus::Open), reject);
    let (w5, _obs5) = spawn_mock_worker(285, None);
    // Even a threshold of 1 must not exclude a worker for a request-level error.
    let ctx = remote_test_context_with_threshold(1);

    ctx.clone_runtime().block_on(async {
        let (requests, open_ids, committed_ids) =
            write_with_two_replacements(&ctx, 380, [&w1, &w2, &w3, &w4, &w5]).await;
        // w2 failed the open, then w4, the first replacement; w5 took the slot.
        // The second request still lists w2, whose breaker stays closed.
        assert_eq!(requests, vec![vec![282], vec![282, 284]]);
        assert_eq!(open_ids, vec![281, 283, 285]);
        assert_eq!(committed_ids, vec![281, 283, 285]);
        assert!(
            !ctx.is_failed_worker(&w2),
            "original replica w2 must stay allocatable"
        );
        assert!(
            !ctx.is_failed_worker(&w4),
            "replacement w4 must stay allocatable"
        );
        assert!(ctx.exclude_workers().is_empty());
    });
}

/// A hard open error on a replacement worker still trips its breaker at once.
#[test]
fn hard_open_error_on_a_replacement_worker_trips_the_breaker() {
    let (w1, _obs1) = spawn_mock_worker(291, None);
    // Rejects the open with the fixture's generic, transient error.
    let (w2, _obs2) = spawn_mock_worker(292, Some(RequestStatus::Open));
    let (w3, _obs3) = spawn_mock_worker(293, None);
    let (reject, _) = rejection(
        Arc::new(|| FsError::disk_out_of_space("no space left on any dir")),
        None,
    );
    let (w4, _obs4) = spawn_mock_worker_with(294, Some(RequestStatus::Open), reject);
    let (w5, _obs5) = spawn_mock_worker(295, None);
    // One transient error stays below this threshold, so only the hard class
    // can exclude after a single failure.
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        let (requests, open_ids, committed_ids) =
            write_with_two_replacements(&ctx, 390, [&w1, &w2, &w3, &w4, &w5]).await;
        assert_eq!(requests, vec![vec![292], vec![292, 294]]);
        assert_eq!(open_ids, vec![291, 293, 295]);
        assert_eq!(committed_ids, vec![291, 293, 295]);
        assert!(
            !ctx.is_failed_worker(&w2),
            "one transient error is below the threshold"
        );
        assert!(
            ctx.is_failed_worker(&w4),
            "a hard error must exclude replacement w4"
        );
        assert_eq!(ctx.exclude_workers(), vec![294]);
    });
}

/// A transient open error on a replacement worker counts toward its threshold
/// like one on an original replica, and one such error excludes neither.
#[test]
fn transient_open_error_on_a_replacement_worker_counts_toward_the_threshold() {
    let (w1, _obs1) = spawn_mock_worker(301, None);
    // w2 and w4 reject the open with the fixture's generic, transient error.
    let (w2, _obs2) = spawn_mock_worker(302, Some(RequestStatus::Open));
    let (w3, _obs3) = spawn_mock_worker(303, None);
    let (w4, _obs4) = spawn_mock_worker(304, Some(RequestStatus::Open));
    let (w5, _obs5) = spawn_mock_worker(305, None);
    let ctx = remote_test_context_with_threshold(3);

    ctx.clone_runtime().block_on(async {
        let (requests, open_ids, committed_ids) =
            write_with_two_replacements(&ctx, 400, [&w1, &w2, &w3, &w4, &w5]).await;
        assert_eq!(requests, vec![vec![302], vec![302, 304]]);
        assert_eq!(open_ids, vec![301, 303, 305]);
        assert_eq!(committed_ids, vec![301, 303, 305]);
        assert!(ctx.exclude_workers().is_empty());
        // Each open failure was counted once: the next transient error on
        // either worker is its second, still below the threshold of 3.
        for (name, worker) in [("original replica w2", &w2), ("replacement w4", &w4)] {
            assert_eq!(
                ctx.record_worker_failure(worker, &FsError::common("transient hiccup")),
                FailureTransition::Counted { consecutive: 2 },
                "{name}"
            );
        }
    });
}
