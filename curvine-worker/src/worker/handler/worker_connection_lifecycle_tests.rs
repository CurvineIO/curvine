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

//! Exercise the production RpcServer -> StreamHandler -> WorkerHandler ownership
//! chain with real TCP and BlockStore leases. Buffered receive only; splice
//! payload I/O and SPDK teardown need separate validation.

use crate::worker::block::BlockStore;
use crate::worker::{Worker, WorkerService};
use bytes::BytesMut;
use curvine_config::{ClusterConf, WorkerConf};
use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, FileType, ProtoUtils, StorageType};
use curvine_net::net::NetUtils;
use curvine_proto::BlockWriteRequest;
use curvine_rpc::handler::{Frame, HandlerService, RpcFrame};
use curvine_rpc::message::{Builder, Message, RequestStatus, PROTOCOL_USIZE};
use curvine_rpc::server::{RpcServer, ServerConf};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{AsyncRuntime, JoinHandle, RpcRuntime};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

const DEADLINE: Duration = Duration::from_millis(100);
const WATCHDOG: Duration = Duration::from_secs(3);

// Abort the accept loop even when an assertion panics. Connection tasks end
// when their peer drops or their receive deadline fires.
struct ServerTask(JoinHandle<()>);

impl Drop for ServerTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn with_worker_server<F: Future<Output = ()>>(
    name: &str,
    close_idle: bool,
    test: impl FnOnce(u16, BlockStore) -> F,
) {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            io_threads: 1,
            worker_threads: 1,
            scheduler_threads: 1,
            executor_threads: 1,
            dir_reserved: "0".to_string(),
            data_dir: vec![format!(
                "[MEM:64KB]../testing/worker-connection-{name}-{}",
                Utils::uuid()
            )],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    // Initialize metrics/config explicitly; Worker starts no listeners here.
    let _worker = Worker::with_conf(conf.clone()).unwrap();
    let rt = Arc::new(AsyncRuntime::new("worker-connection-test", 1, 1));
    let service = WorkerService::with_conf(&conf, rt.clone(), "test-session".to_string()).unwrap();
    let store = service.get_message_handler(None).store.clone();
    let port = NetUtils::hold_available_port();
    let server = RpcServer::with_rt(
        rt.clone(),
        ServerConf {
            timeout_ms: DEADLINE.as_millis() as u64,
            close_idle,
            enable_splice: false,
            ..ServerConf::with_hostname("127.0.0.1", port)
        },
        service,
    );
    let mut listener = server.new_state_listener();
    rt.block_on(async {
        let mut task = ServerTask(rt.spawn(async move { server.run().await.unwrap() }));
        timeout(WATCHDOG, listener.wait_running())
            .await
            .expect("RpcServer must bind")
            .unwrap();
        test(port, store).await;
        task.0.abort();
        let result = timeout(WATCHDOG, &mut task.0).await.unwrap();
        assert!(result.unwrap_err().is_cancelled());
    });
}

fn block() -> ExtendedBlock {
    ExtendedBlock::new(1964, 0, StorageType::Mem, FileType::File)
}

fn write_frame(status: RequestStatus, seq_id: i32, data: DataSlice) -> Message {
    Builder::new()
        .code(RpcCode::WriteBlock)
        .request(status)
        .req_id(1964)
        .seq_id(seq_id)
        .proto_header(BlockWriteRequest {
            block: ProtoUtils::extend_block_to_pb(block()),
            off: 0,
            block_size: 1024,
            short_circuit: false,
            client_name: "connection-lifecycle-test".to_string(),
            chunk_size: 1024,
            pipeline_stream: Vec::new(),
            component_info: None,
        })
        .data(data)
        .build()
}

async fn exchange(peer: &mut RpcFrame, request: Message) {
    let (req_id, seq_id) = (request.req_id(), request.seq_id());
    timeout(WATCHDOG, peer.send(request))
        .await
        .unwrap()
        .unwrap();
    let reply = timeout(WATCHDOG, peer.receive()).await.unwrap().unwrap();
    assert!(!reply.is_empty(), "connection must still be usable");
    assert_eq!((reply.req_id(), reply.seq_id()), (req_id, seq_id));
    reply.check_error_ext::<curvine_error::FsError>().unwrap();
}

async fn open(port: u16, store: &BlockStore) -> RpcFrame {
    let stream = timeout(WATCHDOG, TcpStream::connect(("127.0.0.1", port)))
        .await
        .unwrap()
        .unwrap();
    stream.set_nodelay(true).unwrap();
    let mut peer = RpcFrame::with_client(stream, 4096);
    exchange(
        &mut peer,
        write_frame(RequestStatus::Open, 1, DataSlice::Empty),
    )
    .await;
    assert_open(store);
    peer
}

fn assert_open(store: &BlockStore) {
    assert_writer_active(store);
    assert_pending(store);
}

fn assert_writer_active(store: &BlockStore) {
    let result = store.replication_write_lease(block().id, "probe");
    assert!(
        matches!(result, Err(ref error) if error.to_string().contains("active writer")),
        "the successful Open must hold an ordinary write lease"
    );
}

fn assert_pending(store: &BlockStore) {
    let meta = store
        .get_raw_block_opt(block().id)
        .unwrap()
        .expect("disconnect must preserve the pending block, not abort/delete it");
    assert!(!meta.is_final(), "disconnect must not silently commit");
    let writer = store.open_writer(&meta, 0).unwrap();
    assert_eq!(writer.device_len(), 0, "an incomplete frame writes no data");
}

async fn assert_lease_released(store: &BlockStore) {
    timeout(WATCHDOG, async {
        loop {
            match store.replication_write_lease(block().id, "probe") {
                Ok((_scoped, lease)) => {
                    drop(lease);
                    break;
                }
                Err(error) => {
                    assert!(error.to_string().contains("active writer"), "{error}");
                    sleep(Duration::from_millis(5)).await;
                }
            }
        }
    })
    .await
    .expect("the connection task must drop WorkerHandler and release its lease");
}

async fn assert_eof(peer: &mut RpcFrame) {
    let mut byte = [0];
    let len = timeout(WATCHDOG, peer.io_mut().read(&mut byte))
        .await
        .expect("the half-frame deadline must close the TCP connection")
        .unwrap();
    assert_eq!(len, 0, "the server must close without an unsolicited reply");
}

async fn assert_reconnect_works(port: u16, store: &BlockStore) {
    // Re-open the same pending block: lease and admission must be usable after
    // teardown, not merely observed through a detached drop spy.
    let mut peer = open(port, store).await;
    exchange(
        &mut peer,
        write_frame(RequestStatus::Cancel, 2, DataSlice::Empty),
    )
    .await;
    assert_lease_released(store).await;
    assert!(store.get_raw_block_opt(block().id).unwrap().is_none());
}

fn half_frame_releases_lease(name: &str, prefix: usize, close_idle: bool) {
    with_worker_server(name, close_idle, |port, store| async move {
        let mut peer = open(port, &store).await;
        let mut wire = BytesMut::new();
        write_frame(
            RequestStatus::Running,
            2,
            DataSlice::Buffer(BytesMut::zeroed(16)),
        )
        .encode(&mut wire)
        .unwrap();
        assert!(prefix > 0 && prefix < wire.len());
        peer.io_mut().write_all(&wire[..prefix]).await.unwrap();
        assert_eof(&mut peer).await;
        assert_lease_released(&store).await;
        assert_pending(&store);
        assert_reconnect_works(port, &store).await;
    });
}

#[test]
fn half_frame_timeout_releases_worker_write_lease() {
    for (name, prefix, close_idle) in [
        ("half-protocol", 1, false),
        ("missing-header", PROTOCOL_USIZE, false),
        ("half-header", PROTOCOL_USIZE + 1, false),
        ("half-frame-close-idle", 1, true),
    ] {
        half_frame_releases_lease(name, prefix, close_idle);
    }
}

#[test]
fn peer_eof_releases_worker_write_lease_without_committing() {
    with_worker_server("peer-eof", false, |port, store| async move {
        drop(open(port, &store).await);
        assert_lease_released(&store).await;
        assert_pending(&store);
        assert_reconnect_works(port, &store).await;
    });
}

#[test]
fn close_idle_releases_worker_write_lease_without_committing() {
    with_worker_server("close-idle", true, |port, store| async move {
        let mut peer = open(port, &store).await;
        assert_eof(&mut peer).await;
        assert_lease_released(&store).await;
        assert_pending(&store);
        assert_reconnect_works(port, &store).await;
    });
}

#[test]
fn idle_connection_keeps_lease_until_successful_cancel() {
    with_worker_server("idle-cancel", false, |port, store| async move {
        let mut peer = open(port, &store).await;
        sleep(DEADLINE * 3).await;
        assert_open(&store);
        exchange(
            &mut peer,
            write_frame(RequestStatus::Cancel, 2, DataSlice::Empty),
        )
        .await;
        assert_lease_released(&store).await;
        assert!(store.get_raw_block_opt(block().id).unwrap().is_none());
    });
}

#[test]
fn successful_complete_releases_worker_write_lease_while_connection_stays_open() {
    with_worker_server("complete", false, |port, store| async move {
        let mut peer = open(port, &store).await;
        exchange(
            &mut peer,
            write_frame(RequestStatus::Complete, 2, DataSlice::Empty),
        )
        .await;
        assert_lease_released(&store).await;
        assert!(store
            .get_raw_block_opt(block().id)
            .unwrap()
            .unwrap()
            .is_final());
        // A new Open on the same TCP connection creates a fresh handler.
        exchange(
            &mut peer,
            write_frame(RequestStatus::Open, 3, DataSlice::Empty),
        )
        .await;
        assert_open(&store);
        exchange(
            &mut peer,
            write_frame(RequestStatus::Cancel, 4, DataSlice::Empty),
        )
        .await;
        assert_lease_released(&store).await;
    });
}

#[test]
fn rdma_inv07_mid_write_fault_resumes_over_tcp_and_read_falls_back() {
    use curvine_client_core::block::{BlockReader, BlockWriter};
    use curvine_client_core::file::FsContext;
    use curvine_model::{LocatedBlock, WorkerAddress};

    let mut conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            io_threads: 1,
            worker_threads: 1,
            scheduler_threads: 1,
            executor_threads: 1,
            dir_reserved: "0".to_string(),
            data_dir: vec![format!(
                "[MEM:8MB]../testing/worker-rdma-inv07-{}",
                Utils::uuid()
            )],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    conf.worker.rdma.enabled = true;
    conf.worker.rdma.backend = "tcp-rma".to_string();
    conf.worker.rdma.chunk_size = "256KB".to_string();
    conf.worker.rdma.mr_pool = "4MB".to_string();
    conf.worker.rdma.hugepage = false;
    conf.worker.rdma.fallback = "fail".to_string();

    let _worker = Worker::with_conf(conf.clone()).unwrap();
    let rt = Arc::new(AsyncRuntime::new("worker-rdma-inv07", 2, 2));
    let service =
        WorkerService::with_conf(&conf, rt.clone(), "rdma-inv07-sess".to_string()).unwrap();
    let handler_view = service.get_message_handler(None);
    let plane = handler_view.rdma_plane.clone().unwrap();
    let fault_hook = plane.tcp_rma_fault_hook().unwrap().clone();
    let port = NetUtils::hold_available_port();
    let server = RpcServer::with_rt(
        rt.clone(),
        ServerConf {
            timeout_ms: 5000,
            close_idle: false,
            enable_splice: false,
            ..ServerConf::with_hostname("127.0.0.1", port)
        },
        service,
    );
    let mut listener = server.new_state_listener();
    let rt_handle = rt.clone();
    rt.block_on(async move {
        let _task = ServerTask(rt_handle.spawn(async move {
            server.run().await.unwrap();
        }));
        timeout(WATCHDOG, listener.wait_running())
            .await
            .unwrap()
            .unwrap();

        let mut client_conf = ClusterConf::default();
        client_conf.client.short_circuit = false;
        client_conf.client.enable_block_conn_pool = true;
        client_conf.client.block_size = 2 * 1024 * 1024;
        client_conf.client.write_chunk_size = 128 * 1024;
        client_conf.client.read_chunk_size = 128 * 1024;
        client_conf.client.write_pipeline_depth = 2;
        client_conf.client.read_pipeline_depth = 2;
        client_conf.client.rdma.enabled = true;
        client_conf.client.rdma.backend = "tcp-rma".to_string();
        client_conf.client.rdma.chunk_size = "256KB".to_string();
        client_conf.client.rdma.mr_pool = "4MB".to_string();
        client_conf.client.rdma.hugepage = false;
        client_conf.client.rdma.fallback = "tcp".to_string();
        client_conf.client.rdma.small_io_write = "64KB".to_string();
        client_conf.client.rdma.small_io_read = "32KB".to_string();

        let fs_ctx = Arc::new(FsContext::with_rt(client_conf, rt_handle.clone()).unwrap());
        let worker_addr = WorkerAddress {
            worker_id: 1,
            hostname: "127.0.0.1".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            rpc_port: port.into(),
            web_port: 8998,
        };

        // Case A: Mid-write worker RDMA_READ fault -> QueryWriteProgress -> TCP resume -> clean Commit!
        let blk1 = ExtendedBlock::new(991001, 0, StorageType::Mem, FileType::File);
        let locate1 = LocatedBlock::new(blk1.clone(), vec![worker_addr.clone()]);
        let chunk_size = 128 * 1024usize;
        let num_chunks = 5usize;
        let payload1: Vec<u8> = (0..(chunk_size * num_chunks))
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect();

        let mut writer = BlockWriter::new(fs_ctx.clone(), locate1, 0, 2 * 1024 * 1024)
            .await
            .unwrap();
        // Write first chunk and flush so Worker ProgressRing advances `durable_pos` to chunk_size.
        writer
            .write(DataSlice::mem_slice(&payload1[..chunk_size]))
            .await
            .unwrap();
        writer.flush().await.unwrap();

        // Inject QP fatal error on Worker's next RDMA_READ pull from client MR!
        fault_hook.inject_next_read_fatal();
        for c in 1..num_chunks {
            let start = c * chunk_size;
            let end = start + chunk_size;
            writer
                .write(DataSlice::mem_slice(&payload1[start..end]))
                .await
                .unwrap();
        }
        let commit = writer.complete().await.unwrap();
        assert_eq!(commit.block_len, payload1.len() as i64);

        // Wait past circuit cooldown? No — test circuit breaker open reads cleanly via TCP first,
        // and verify zero corruption on readback.
        let mut read_blk1 = blk1.clone();
        read_blk1.len = payload1.len() as i64;
        let mut reader = BlockReader::new(
            fs_ctx.clone(),
            LocatedBlock::new(read_blk1, vec![worker_addr.clone()]),
            0,
        )
        .await
        .unwrap();
        let mut got1 = Vec::with_capacity(payload1.len());
        while reader.has_remaining() {
            let s = reader.read().await.unwrap();
            if s.is_empty() {
                break;
            }
            got1.extend_from_slice(s.as_slice());
        }
        reader.complete().await.unwrap();
        assert_eq!(got1, payload1);

        // Case B: Mid-read worker RDMA_WRITE_WITH_IMM fault -> Client BlockReaderRdma TCP fallback!
        // Open a fresh FsContext (untripped circuit) using same server.
        let fs_ctx2 =
            Arc::new(FsContext::with_rt(fs_ctx.cluster_conf(), rt_handle.clone()).unwrap());
        let blk2 = ExtendedBlock::new(991002, 0, StorageType::Mem, FileType::File);
        let payload2: Vec<u8> = (0..(chunk_size * 4))
            .map(|i| ((i * 29 + 3) % 251) as u8)
            .collect();
        let mut writer2 = BlockWriter::new(
            fs_ctx2.clone(),
            LocatedBlock::new(blk2.clone(), vec![worker_addr.clone()]),
            0,
            2 * 1024 * 1024,
        )
        .await
        .unwrap();
        for chunk in payload2.chunks(chunk_size) {
            writer2.write(DataSlice::mem_slice(chunk)).await.unwrap();
        }
        writer2.complete().await.unwrap();

        let mut read_blk2 = blk2;
        read_blk2.len = payload2.len() as i64;
        let mut reader2 = BlockReader::new(
            fs_ctx2.clone(),
            LocatedBlock::new(read_blk2, vec![worker_addr.clone()]),
            0,
        )
        .await
        .unwrap();
        // Inject fault on Worker's RDMA_WRITE_WITH_IMM for a read chunk.
        fault_hook.inject_next_write_fatal();
        let mut got2 = Vec::with_capacity(payload2.len());
        while reader2.has_remaining() {
            let s = reader2.read().await.unwrap();
            if s.is_empty() {
                break;
            }
            got2.extend_from_slice(s.as_slice());
        }
        reader2.complete().await.unwrap();
        assert_eq!(got2, payload2);

        // Case C (P0 #1 & #2): Write [0..256KB], seek(0), pipeline [seq 0, seq 1] with
        // fault on second chunk -> no StreamHandler deadlock, ProgressRing tracks post-seek
        // cursor (128KB), TCP resume finishes cleanly with zero stale pre-seek bytes.
        let fs_ctx3 =
            Arc::new(FsContext::with_rt(fs_ctx.cluster_conf(), rt_handle.clone()).unwrap());
        let blk3 = ExtendedBlock::new(991003, 0, StorageType::Mem, FileType::File);
        let pre_seek: Vec<u8> = vec![0xAA; chunk_size * 2];
        let post_seek: Vec<u8> = (0..(chunk_size * 2))
            .map(|i| ((i * 7 + 19) % 251) as u8)
            .collect();
        let mut writer3 = BlockWriter::new(
            fs_ctx3.clone(),
            LocatedBlock::new(blk3.clone(), vec![worker_addr.clone()]),
            0,
            2 * 1024 * 1024,
        )
        .await
        .unwrap();
        for c in pre_seek.chunks(chunk_size) {
            writer3.write(DataSlice::mem_slice(c)).await.unwrap();
        }
        writer3.seek(0).await.unwrap();
        // Chunk 0 after seek: allow to succeed; Chunk 1 after seek: inject fault!
        writer3
            .write(DataSlice::mem_slice(&post_seek[..chunk_size]))
            .await
            .unwrap();
        writer3.flush().await.unwrap();
        fault_hook.inject_next_read_fatal();
        writer3
            .write(DataSlice::mem_slice(&post_seek[chunk_size..]))
            .await
            .unwrap();
        writer3.complete().await.unwrap();

        let mut read_blk3 = blk3;
        read_blk3.len = post_seek.len() as i64;
        let mut reader3 = BlockReader::new(
            fs_ctx3,
            LocatedBlock::new(read_blk3, vec![worker_addr.clone()]),
            0,
        )
        .await
        .unwrap();
        let mut got3 = Vec::with_capacity(post_seek.len());
        while reader3.has_remaining() {
            let s = reader3.read().await.unwrap();
            if s.is_empty() {
                break;
            }
            got3.extend_from_slice(s.as_slice());
        }
        reader3.complete().await.unwrap();
        assert_eq!(got3, post_seek);

        // Case D (P0 #1 + P1 #3): fallback="fail" pipelined pre-turn failure rejects blind Complete!
        let mut fail_conf = fs_ctx.cluster_conf();
        fail_conf.client.rdma.fallback = "fail".to_string();
        fail_conf.client.write_pipeline_depth = 4;
        let fs_ctx_fail = Arc::new(FsContext::with_rt(fail_conf, rt_handle).unwrap());
        let blk4 = ExtendedBlock::new(991004, 0, StorageType::Mem, FileType::File);
        let mut writer4 = BlockWriter::new(
            fs_ctx_fail,
            LocatedBlock::new(blk4, vec![worker_addr]),
            0,
            2 * 1024 * 1024,
        )
        .await
        .unwrap();
        fault_hook.inject_next_read_fatal();
        writer4
            .write(DataSlice::mem_slice(&post_seek[..chunk_size]))
            .await
            .unwrap();
        writer4
            .write(DataSlice::mem_slice(&post_seek[chunk_size..]))
            .await
            .unwrap();
        // Pipelined drain inside complete() must return error cleanly (no deadlock, no blind commit).
        assert!(writer4.complete().await.is_err());
        assert!(writer4.seek(0).await.is_err());
        assert!(writer4.flush().await.is_err());
        writer4.cancel().await.unwrap();
    });
}
