// Copyright 2026 OPPO.
// SPDX-License-Identifier: Apache-2.0

//! Local and remote writer lifecycle over real RPC: a connection may return to
//! the pool only after an acknowledged terminal Complete/Cancel, and a local
//! writer keeps its file and lease together in detached blocking tasks.

use curvine_client_core::block::{BlockWriterLocal, BlockWriterRemote};
use curvine_client_core::file::FsContext;
use curvine_config::ClusterConf;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, FileType, StorageType, WorkerAddress};
use curvine_net::net::{ConnState, NetUtils};
use curvine_proto::{BlockWriteRequest, BlockWriteResponse};
use curvine_rpc::handler::{HandlerService, MessageHandler};
use curvine_rpc::message::{Message, RequestStatus};
use curvine_rpc::server::{RpcServer, ServerConf};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use futures::poll;
use prost::Message as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

type Observed = Arc<Mutex<Vec<(usize, RequestStatus)>>>;

struct WriteService {
    reply: Option<RequestStatus>,
    withheld: bool,
    release: Arc<tokio::sync::Semaphore>,
    malformed_open: Arc<AtomicBool>,
    path: String,
    next_connection: AtomicUsize,
    observed: Observed,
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
}

impl MessageHandler for WriteHandler {
    type Error = curvine_core_error::CommonErrorExt;

    // A matched terminal request runs asynchronously so the fixture can
    // withhold or reject its reply; everything else stays synchronous.
    fn is_sync(&self, msg: &Message) -> bool {
        self.reply != Some(msg.request_status()) || RpcCode::from(msg.code()) != RpcCode::WriteBlock
    }

    async fn async_handle(&self, msg: Message) -> Result<Message, Self::Error> {
        let response = self.handle(&msg)?;
        if self.withheld {
            let _permit = self.release.acquire().await.unwrap();
            Ok(response)
        } else {
            Ok(msg.error_ext(&curvine_error::FsError::common("rejected by fixture")))
        }
    }

    fn handle(&self, msg: &Message) -> Result<Message, Self::Error> {
        if RpcCode::from(msg.code()) == RpcCode::WriteBlock {
            let status = msg.request_status();
            self.observed
                .lock()
                .unwrap()
                .push((self.connection, status));
            if status == RequestStatus::Open {
                let request: BlockWriteRequest = msg.parse_header()?;
                let header = if self.malformed_open.swap(false, Ordering::SeqCst) {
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
