// Copyright 2026 OPPO.
// SPDX-License-Identifier: Apache-2.0

//! Exercise Local writer cancellation through its public API, with real RPC
//! opens and real file writes. One occupied blocking thread queues the operation
//! deterministically, without filesystem stalls, sleeps, or unsafe fault injection.

use curvine_client_core::block::BlockWriterLocal;
use curvine_client_core::file::FsContext;
use curvine_config::ClusterConf;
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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

#[derive(Clone)]
struct CommitReply {
    status: RequestStatus,
    withheld: bool,
    release: Arc<tokio::sync::Semaphore>,
}

struct LocalService {
    commit_reply: Option<CommitReply>,
    next_connection: AtomicUsize,
    path: String,
    observed: Arc<Mutex<Vec<(usize, RequestStatus)>>>,
}

impl HandlerService for LocalService {
    type Item = LocalHandler;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        LocalHandler {
            commit_reply: self.commit_reply.clone(),
            connection: self.next_connection.fetch_add(1, Ordering::SeqCst),
            path: self.path.clone(),
            observed: self.observed.clone(),
        }
    }
}

struct LocalHandler {
    commit_reply: Option<CommitReply>,
    connection: usize,
    path: String,
    observed: Arc<Mutex<Vec<(usize, RequestStatus)>>>,
}

impl MessageHandler for LocalHandler {
    type Error = curvine_core_error::CommonErrorExt;

    fn is_sync(&self, msg: &Message) -> bool {
        !self.commit_reply.as_ref().is_some_and(|reply| {
            RpcCode::from(msg.code()) == RpcCode::WriteBlock && msg.request_status() == reply.status
        })
    }

    async fn async_handle(&self, msg: Message) -> Result<Message, Self::Error> {
        // Record receipt before withholding the reply, so cancellation tests
        // prove that flush finished and the terminal RPC reached the server.
        let response = self.handle(&msg)?;
        let reply = self.commit_reply.as_ref().unwrap();
        if reply.withheld {
            let _permit = reply.release.acquire().await.unwrap();
            Ok(response)
        } else {
            Ok(msg.error_ext(&curvine_error::FsError::common(
                "commit rejected by fixture",
            )))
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
                let response = BlockWriteResponse {
                    id: request.block.id,
                    path: Some(self.path.clone()),
                    off: request.off,
                    block_size: request.block_size,
                    storage_type: StorageType::Disk.into(),
                    pipeline_status: None,
                };
                return Ok(msg.success_with_data(
                    Some(bytes::BytesMut::from(response.encode_to_vec().as_slice())),
                    DataSlice::empty(),
                ));
            }
        }
        Ok(msg.success_with_data(None, DataSlice::empty()))
    }
}

struct TestEnv {
    commit_reply: Option<CommitReply>,
    context: Arc<FsContext>,
    worker: WorkerAddress,
    observed: Arc<Mutex<Vec<(usize, RequestStatus)>>>,
    path: PathBuf,
}

impl TestEnv {
    fn new() -> Self {
        Self::with_commit_reply(None)
    }

    fn with_commit_reply(commit_reply: Option<CommitReply>) -> Self {
        let path = std::env::temp_dir().join(format!("curvine-local-write-{}", Utils::uuid()));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let rt = Arc::new(Runtime::new("local-write-lifecycle", 2, 1));
        let port = NetUtils::hold_available_port();
        // Isolate the blocked disk executor from the RPC server executor.
        // Otherwise the gate would also stall the server's message handling.
        let mut server_conf = ServerConf::with_hostname("127.0.0.1", port);
        server_conf.io_threads = 2;
        server_conf.worker_threads = 2;
        let server = RpcServer::new(
            server_conf,
            LocalService {
                commit_reply: commit_reply.clone(),
                next_connection: AtomicUsize::new(0),
                path: path.to_string_lossy().into_owned(),
                observed: observed.clone(),
            },
        );
        std::thread::spawn(move || server.block_on_start());
        let mut conf = ClusterConf::default();
        conf.client.conn_timeout_ms = 500;
        if commit_reply.is_some() {
            conf.client.data_timeout_ms = 500;
        }
        conf.client.conn_retry_max_duration_ms = 2000;
        conf.client.conn_retry_min_sleep_ms = 10;
        conf.client.conn_retry_max_sleep_ms = 50;
        Self {
            commit_reply,
            context: Arc::new(FsContext::with_rt(conf, rt).unwrap()),
            worker: WorkerAddress {
                worker_id: 1,
                hostname: "127.0.0.1".into(),
                ip_addr: "127.0.0.1".into(),
                rpc_port: u32::from(port),
                web_port: 1,
            },
            observed,
            path,
        }
    }

    async fn writer(&self) -> BlockWriterLocal {
        BlockWriterLocal::new(
            self.context.clone(),
            ExtendedBlock::new(1, 0, StorageType::Disk, FileType::File),
            self.worker.clone(),
            0,
            64,
        )
        .await
        .unwrap()
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if let Some(reply) = &self.commit_reply {
            reply.release.add_permits(1);
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Always release the occupied thread on assertion failure as well.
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
        // A single blocking thread executes the queued write before this fence.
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
fn cancelled_local_write_rejects_reuse() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        let gate = BlockingGate::occupy(&rt).await;
        let mut pending = Box::pin(writer.write(DataSlice::from_str("original")));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);

        let reuse = writer.blocking_write(DataSlice::from_str("replacement"));
        // Drain while the original writer is alive: the red run must not cause UAF.
        gate.drain(&rt).await;
        assert!(reuse.is_err(), "cancelled local writer must reject reuse");
        assert_eq!(
            writer.pos(),
            0,
            "unacknowledged write must not update position"
        );
    });
}

#[test]
fn cancelled_local_write_owns_borrowed_input_and_cannot_commit() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        let gate = BlockingGate::occupy(&rt).await;
        let mut input = b"original".to_vec();
        let mut pending = Box::pin(writer.write(DataSlice::mem_slice(&input)));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);
        // Mutate (rather than free) the caller's buffer before the queued task
        // starts, so a missing ownership copy fails deterministically without UAF.
        input.fill(b'x');
        gate.drain(&rt).await;

        assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
        assert!(writer.complete().await.is_err());
        assert!(writer.cancel().await.is_err());
        assert_eq!(
            env.observed.lock().unwrap().as_slice(),
            &[(0, RequestStatus::Open)]
        );
    });
}

#[test]
fn cancelled_local_flush_seek_and_complete_reject_reuse() {
    for operation in ["flush", "seek", "complete"] {
        let env = TestEnv::new();
        let rt = env.context.clone_runtime();
        rt.block_on(async {
            let mut writer = env.writer().await;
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
            assert_eq!(writer.len(), 8);
            assert!(writer.blocking_write(DataSlice::from_str("bad")).is_err());
            assert!(writer.flush().await.is_err());
            assert!(writer.seek(1).await.is_err());
            assert!(writer.complete().await.is_err());
            assert!(writer.cancel().await.is_err());
            assert_eq!(
                env.observed.lock().unwrap().as_slice(),
                &[(0, RequestStatus::Open)]
            );
        });
    }
}

#[test]
fn dropped_cancelled_local_writer_does_not_lend_its_connection() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        let gate = BlockingGate::occupy(&rt).await;
        let mut pending = Box::pin(writer.write(DataSlice::from_str("original")));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);
        drop(writer);

        // The old blocking task still owns its file and RPC session. Acquire
        // the next writer's RPC session without queueing another local file
        // open on the intentionally occupied disk executor.
        let next_client = env.context.acquire_write(&env.worker).await.unwrap();
        let next_block = ExtendedBlock::new(2, 0, StorageType::Disk, FileType::File);
        let req_id = Utils::req_id();
        next_client
            .write_block(&next_block, 0, 64, req_id, 0, 64, true, Vec::new())
            .await
            .unwrap();
        next_client
            .write_commit(&next_block, 0, 64, req_id, 1, true)
            .await
            .unwrap();
        gate.drain(&rt).await;
        let observed = env.observed.lock().unwrap();
        let connections: Vec<_> = observed
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(connections.len(), 2);
        assert_ne!(connections[0], connections[1]);
        assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
    });
}

#[test]
fn local_writer_updates_position_and_commits_after_successful_operations() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        writer.write(DataSlice::from_str("original")).await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!((writer.pos(), writer.len(), writer.remaining()), (8, 8, 56));
        writer.seek(2).await.unwrap();
        assert_eq!((writer.pos(), writer.len()), (2, 8));
        writer.blocking_write(DataSlice::from_str("XX")).unwrap();
        assert_eq!((writer.pos(), writer.len()), (4, 8));
        writer.complete().await.unwrap();
        assert_eq!(std::fs::read(&env.path).unwrap(), b"orXXinal");
        drop(writer);

        // A successfully completed session remains poolable.
        let mut next_writer = env.writer().await;
        next_writer.cancel().await.unwrap();
        drop(next_writer);
        // Acknowledged Cancel, not merely Complete, also restores reuse.
        let mut third_writer = env.writer().await;
        third_writer.cancel().await.unwrap();
        let observed = env.observed.lock().unwrap();
        let connections: Vec<_> = observed
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(connections, [0, 0, 0]);
        assert!(observed
            .iter()
            .any(|(_, status)| *status == RequestStatus::Complete));
    });
}

#[test]
fn cancelled_local_open_does_not_return_an_unfinished_session() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let gate = BlockingGate::occupy(&rt).await;
        let result = tokio::time::timeout(Duration::from_millis(100), env.writer()).await;
        let cancelled = result.is_err();
        drop(result);
        gate.drain(&rt).await;
        assert!(
            cancelled,
            "local file open must run in the blocked disk executor"
        );
        assert_eq!(
            env.observed.lock().unwrap().as_slice(),
            &[(0, RequestStatus::Open)]
        );

        let mut next_writer = env.writer().await;
        next_writer.cancel().await.unwrap();
        let observed = env.observed.lock().unwrap();
        let connections: Vec<_> = observed
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(
            connections,
            [0, 1],
            "cancelled Open must not return to the pool"
        );
    });
}

#[test]
fn local_open_failure_preserves_committed_replicas() {
    for (len, pos) in [(8, 0), (0, 8)] {
        let env = TestEnv::new();
        std::fs::create_dir(&env.path).unwrap();
        let rt = env.context.clone_runtime();
        let result = rt.block_on(BlockWriterLocal::new(
            env.context.clone(),
            ExtendedBlock::new(1, len, StorageType::Disk, FileType::File),
            env.worker.clone(),
            pos,
            64,
        ));
        std::fs::remove_dir(&env.path).unwrap();
        assert!(result.is_err());
        assert_eq!(
            env.observed.lock().unwrap().as_slice(),
            &[(0, RequestStatus::Open)],
            "a failed local reopen must not send Cancel for committed state",
        );
    }
}

#[test]
fn fresh_local_open_failure_cancels_worker_once() {
    let env = TestEnv::new();
    std::fs::create_dir(&env.path).unwrap();
    let rt = env.context.clone_runtime();
    let result = rt.block_on(BlockWriterLocal::new(
        env.context.clone(),
        ExtendedBlock::new(1, 0, StorageType::Disk, FileType::File),
        env.worker.clone(),
        0,
        64,
    ));
    std::fs::remove_dir(&env.path).unwrap();
    assert!(result.is_err());
    assert_eq!(
        env.observed.lock().unwrap().as_slice(),
        &[(0, RequestStatus::Open), (0, RequestStatus::Cancel)]
    );
}

#[derive(Clone, Copy)]
enum CommitFailure {
    Cancelled,
    TimedOut,
    Rejected,
}

fn failed_terminal_rpc_retires_local_session(status: RequestStatus, failure: CommitFailure) {
    let env = TestEnv::with_commit_reply(Some(CommitReply {
        status,
        withheld: !matches!(failure, CommitFailure::Rejected),
        release: Arc::new(tokio::sync::Semaphore::new(0)),
    }));
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        writer.write(DataSlice::from_str("original")).await.unwrap();
        let mut pending = Box::pin(async {
            match status {
                RequestStatus::Complete => writer.complete().await,
                RequestStatus::Cancel => writer.cancel().await,
                _ => unreachable!(),
            }
        });
        if matches!(failure, CommitFailure::Cancelled) {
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
            drop(pending);
        } else {
            let result = tokio::time::timeout(Duration::from_secs(3), &mut pending)
                .await
                .expect("terminal RPC must time out or return an error");
            assert!(result.is_err(), "terminal RPC unexpectedly succeeded");
            drop(pending);
        }
        assert!(env.observed.lock().unwrap().contains(&(0, status)));
        // The file lives outside the poisoned RPC socket. Both local write
        // entry points must fail before they can mutate it after lease loss.
        assert!(writer.blocking_write(DataSlice::from_str("bad")).is_err());
        assert!(writer.write(DataSlice::from_str("bad")).await.is_err());
        assert!(writer.flush().await.is_err());
        assert!(writer.seek(0).await.is_err());
        assert!(writer.complete().await.is_err());
        assert!(writer.cancel().await.is_err());
        assert_eq!((writer.pos(), writer.len()), (8, 8));
        assert_eq!(std::fs::read(&env.path).unwrap(), b"original");
        drop(writer);
        // The fixture's terminal reply remains withheld during acquisition.
        // A new owner must not be given the abandoned connection.
        let mut client = env.context.acquire_write(&env.worker).await.unwrap();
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
        client.clear_pool();
        let observed = env.observed.lock().unwrap();
        let connections: Vec<_> = observed
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(connections, [0, 1]);
        assert_eq!(observed.iter().filter(|(_, s)| *s == status).count(), 1);
    });
}

#[test]
fn cancelled_local_complete_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Complete, CommitFailure::Cancelled);
}

#[test]
fn cancelled_local_cancel_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Cancel, CommitFailure::Cancelled);
}

#[test]
fn timed_out_local_complete_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Complete, CommitFailure::TimedOut);
}

#[test]
fn timed_out_local_cancel_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Cancel, CommitFailure::TimedOut);
}

#[test]
fn rejected_local_complete_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Complete, CommitFailure::Rejected);
}

#[test]
fn rejected_local_cancel_rpc_rejects_reuse() {
    failed_terminal_rpc_retires_local_session(RequestStatus::Cancel, CommitFailure::Rejected);
}

#[test]
fn dropped_unfinished_local_writer_retires_idle_rpc_connection() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let writer = env.writer().await;
        drop(writer);
        let mut next = env.writer().await;
        next.cancel().await.unwrap();
        let connections: Vec<_> = env
            .observed
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(connections, [0, 1]);
    });
}

#[test]
fn cancelled_local_io_after_terminal_ack_does_not_reuse_old_ack() {
    let env = TestEnv::new();
    let rt = env.context.clone_runtime();
    rt.block_on(async {
        let mut writer = env.writer().await;
        writer.complete().await.unwrap();
        let gate = BlockingGate::occupy(&rt).await;
        let mut pending = Box::pin(writer.write(DataSlice::from_str("original")));
        assert!(poll!(&mut pending).is_pending());
        drop(pending);
        drop(writer);
        gate.drain(&rt).await;
        let mut next = env.writer().await;
        next.cancel().await.unwrap();
        let connections: Vec<_> = env
            .observed
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, status)| *status == RequestStatus::Open)
            .map(|(connection, _)| *connection)
            .collect();
        assert_eq!(
            connections,
            [0, 1],
            "a terminal ack does not cover later local I/O"
        );
    });
}
