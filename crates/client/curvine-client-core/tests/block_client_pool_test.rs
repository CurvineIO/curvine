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

use curvine_client_core::block::{BlockClient, BlockClientPool};
use curvine_client_core::file::FsContext;
use curvine_config::ClusterConf;
use curvine_fs_api::RpcCode;
use curvine_model::{ExtendedBlock, FileType, StorageType, WorkerAddress};
use curvine_rpc::handler::{Frame, RpcFrame};
use curvine_rpc::message::{Builder, RequestStatus};
use curvine_rpc::test::SimpleServer;
use curvine_runtime::runtime::Runtime;
use once_cell::sync::Lazy;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

// Global test server address, shared across all tests
// Server is started once and kept running in background thread
static TEST_SERVER: Lazy<(WorkerAddress, Arc<Runtime>)> = Lazy::new(|| {
    let server = SimpleServer::default(); // Uses random port
    let bind_addr = server.bind_addr();
    let worker_addr = WorkerAddress {
        worker_id: 1,
        hostname: bind_addr.hostname.clone(),
        ip_addr: bind_addr.hostname.clone(),
        rpc_port: bind_addr.port as u32,
        web_port: 8000,
    };
    let rt = server.new_rt();
    server.start(0); // Start server immediately (consumes server)
    (worker_addr, rt)
});

fn create_test_pool(enable: bool, idle_time_ms: u64) -> Arc<BlockClientPool> {
    Arc::new(BlockClientPool::new(enable, 10, idle_time_ms))
}

fn get_test_server_addr() -> WorkerAddress {
    TEST_SERVER.0.clone()
}

fn create_test_context() -> FsContext {
    let mut conf = ClusterConf::default();
    conf.client.enable_block_conn_pool = true;
    conf.client.block_conn_idle_size = 10;
    conf.client.block_conn_idle_time_ms = 30_000;

    let rt = TEST_SERVER.1.clone();
    FsContext::with_rt(conf, rt).unwrap()
}

async fn wait_for_test_server_ready() {
    let worker_addr = get_test_server_addr();
    let context = create_test_context();
    for _ in 0..50 {
        if context.block_client(&worker_addr).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("Server failed to start within 5 seconds");
}

#[tokio::test]
async fn test_writer_uses_pool() {
    wait_for_test_server_ready().await;
    let worker_addr = get_test_server_addr();
    let pool = create_test_pool(true, 30000);
    let context = Arc::new(create_test_context());

    // First acquire should create a new connection
    let client1 = pool.acquire_write(&context, &worker_addr).await;
    assert!(client1.is_ok());

    // Connection should have pool set
    let client1 = client1.unwrap();
    assert!(client1.pool().is_some());

    // Release connection back to pool
    pool.release(client1);

    // Second acquire should get connection from pool
    let client2 = pool.acquire_write(&context, &worker_addr).await;
    assert!(client2.is_ok());

    // Verify connection count (connection taken from pool, idle count is 0)
    assert_eq!(pool.idle_conn(), 0);
}

#[tokio::test]
async fn test_reader_uses_pool() {
    wait_for_test_server_ready().await;
    let worker_addr = get_test_server_addr();
    let pool = create_test_pool(true, 30000);
    let context = Arc::new(create_test_context());

    // First acquire should create a new connection
    let client1 = pool.acquire_read(&context, &worker_addr).await;
    assert!(client1.is_ok());

    // Connection should have pool set
    let client1 = client1.unwrap();
    assert!(client1.pool().is_some());

    // Release connection back to pool
    pool.release(client1);

    // Second acquire should get connection from pool
    let client2 = pool.acquire_read(&context, &worker_addr).await;
    assert!(client2.is_ok());

    // Verify connection count (connection taken from pool, idle count is 0)
    assert_eq!(pool.idle_conn(), 0);
}

#[tokio::test]
async fn test_expired_connection_not_acquired() {
    wait_for_test_server_ready().await;
    let worker_addr = get_test_server_addr();
    let pool = create_test_pool(true, 100); // 100ms idle time
    let context = Arc::new(create_test_context());

    // First acquire connection
    let client1 = pool.acquire_read(&context, &worker_addr).await.unwrap();

    // Release connection
    pool.release(client1);

    assert_eq!(pool.idle_conn(), 1);

    // Wait for connection to expire
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Acquire again, should create new connection (old connection expired)
    let client2 = pool.acquire_read(&context, &worker_addr).await;
    assert!(client2.is_ok());

    // Verify expired connection has been cleaned up
    assert_eq!(pool.idle_conn(), 0);
}

#[tokio::test]
async fn test_clear_idle_connections() {
    wait_for_test_server_ready().await;
    let worker_addr = get_test_server_addr();
    let pool = create_test_pool(true, 100); // 100ms idle time
    let context = Arc::new(create_test_context());

    // Create and release multiple connections
    let mut clients = vec![];
    for _ in 0..3 {
        let client = pool.acquire_read(&context, &worker_addr).await.unwrap();
        clients.push(client);
    }
    assert_eq!(pool.idle_conn(), 0);

    // Release all clients explicitly to avoid blocking in Drop
    for client in clients {
        drop(client);
    }

    assert_eq!(pool.idle_conn(), 3);

    // Wait for connections to expire
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Clear expired connections
    pool.clear_idle_conn();

    // Verify expired connections have been cleaned up
    assert_eq!(pool.idle_conn(), 0);
}

#[tokio::test]
async fn test_pool_acquire_release_count() {
    wait_for_test_server_ready().await;
    let worker_addr = get_test_server_addr();
    let pool = create_test_pool(true, 30000);
    let context = Arc::new(create_test_context());

    // Initial state
    assert_eq!(pool.idle_conn(), 0);

    // Acquire connection
    let client1 = pool.acquire_read(&context, &worker_addr).await.unwrap();
    assert_eq!(pool.idle_conn(), 0);

    // Release connection
    pool.release(client1);
    assert_eq!(pool.idle_conn(), 1);

    // Acquire again (from pool)
    let client2 = pool.acquire_read(&context, &worker_addr).await.unwrap();
    assert_eq!(pool.idle_conn(), 0);

    // Release again
    pool.release(client2);
    assert_eq!(pool.idle_conn(), 1);

    // Acquire multiple connections
    let client3 = pool.acquire_read(&context, &worker_addr).await.unwrap();
    let client4 = pool.acquire_read(&context, &worker_addr).await.unwrap();
    assert_eq!(pool.idle_conn(), 0);

    // Release multiple connections
    pool.release(client3);
    pool.release(client4);
    assert_eq!(pool.idle_conn(), 2);
}

// --- Pool guards for cancelled and unfinished raw connections ---

fn worker_addr(worker_id: u32, addr: SocketAddr) -> WorkerAddress {
    WorkerAddress {
        worker_id,
        hostname: addr.ip().to_string(),
        ip_addr: addr.ip().to_string(),
        rpc_port: u32::from(addr.port()),
        web_port: 8000,
    }
}

/// A pooled client connected to a local listener owned by the test.
struct Pair {
    client: BlockClient,
    frame: RpcFrame,
    local: SocketAddr,
    listener: TcpListener,
    worker: WorkerAddress,
}

async fn pair(pool: &Arc<BlockClientPool>, ctx: &FsContext, write: bool, id: u32) -> Pair {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let worker = worker_addr(id, listener.local_addr().unwrap());
    let accept = listener.accept();
    let (client, peer) = if write {
        tokio::join!(pool.acquire_write(ctx, &worker), accept)
    } else {
        tokio::join!(pool.acquire_read(ctx, &worker), accept)
    };
    let (stream, local) = peer.unwrap();
    Pair {
        client: client.unwrap(),
        frame: RpcFrame::with_client(stream, 4096),
        local,
        listener,
        worker,
    }
}

/// Acquire again and prove the old connection was not reused (fresh TCP peer).
async fn reacquire(
    pool: &Arc<BlockClientPool>,
    ctx: &FsContext,
    listener: &TcpListener,
    worker: &WorkerAddress,
    write: bool,
    old: SocketAddr,
) -> (BlockClient, TcpStream) {
    let accept = listener.accept();
    let (client, peer) = timeout(Duration::from_secs(2), async {
        if write {
            tokio::join!(pool.acquire_write(ctx, worker), accept)
        } else {
            tokio::join!(pool.acquire_read(ctx, worker), accept)
        }
    })
    .await
    .expect("next acquisition must open a new TCP connection");
    let (stream, addr) = peer.unwrap();
    assert_ne!(addr, old);
    (client.unwrap(), stream)
}

async fn assert_peer_closed(frame: &mut RpcFrame) {
    let mut byte = [0];
    let closed = timeout(Duration::from_secs(2), frame.io_mut().read(&mut byte))
        .await
        .expect("discarded connection must close at the peer");
    assert!(matches!(closed, Ok(0)) || closed.is_err());
}

/// Dropping a write pipeline's RPC future must not return its raw connection
/// to the pool, even when BlockClient itself is dropped normally afterwards.
#[tokio::test]
async fn test_cancelled_rpc_connection_not_returned_to_pool() {
    let (pool, ctx) = (create_test_pool(true, 30000), create_test_context());
    let Pair {
        client,
        mut frame,
        local,
        listener,
        worker,
    } = pair(&pool, &ctx, true, 2).await;
    {
        let rpc = client.rpc(Builder::new_rpc(1).req_id(52).build());
        tokio::pin!(rpc);
        timeout(Duration::from_secs(2), async {
            tokio::select! {
                r = frame.receive() => assert_eq!(r.unwrap().req_id(), 52),
                r = &mut rpc => panic!("no reply was sent: {r:?}"),
            }
        })
        .await
        .unwrap();
    }
    assert!(!client.is_active());
    drop(client);
    assert_eq!(
        pool.idle_conn(),
        0,
        "cancelled connection must not be pooled"
    );
    let (replacement, peer) = reacquire(&pool, &ctx, &listener, &worker, true, local).await;
    assert!(replacement.is_active());
    drop(replacement);
    assert_eq!(pool.idle_conn(), 1, "healthy replacement is reusable");
    // FIN only after release(): an early close races the pool liveness check.
    drop(peer);
}

/// Sending without receiving (0 or 2 of 2 replies drained) must keep the
/// connection out of the pool until every reply has been consumed.
#[tokio::test]
async fn test_read_pipeline_pooling_requires_all_responses() {
    for received_count in [0, 2] {
        let (pool, ctx) = (create_test_pool(true, 30000), create_test_context());
        let Pair {
            client,
            mut frame,
            worker,
            ..
        } = pair(&pool, &ctx, false, 4).await;
        timeout(Duration::from_secs(2), async {
            for seq_id in 0..2 {
                client.send_read(54, seq_id, None).await.unwrap();
                let r = frame.receive().await.unwrap();
                assert_eq!((r.req_id(), r.seq_id()), (54, seq_id));
                frame.send(Builder::success(&r).build()).await.unwrap();
            }
            for seq_id in 0..received_count {
                client.receive_read(54, seq_id).await.unwrap();
                assert_eq!(client.is_reusable(), seq_id == 1);
            }
        })
        .await
        .unwrap();
        drop(client);
        if received_count == 0 {
            assert_eq!(pool.idle_conn(), 0, "unread replies prevent reuse");
            assert_peer_closed(&mut frame).await;
        } else {
            assert_eq!(pool.idle_conn(), 1, "fully drained pipeline is reusable");
            // send/receive on the same peer proves TCP reuse.
            let reused = pool.acquire_read(&ctx, &worker).await.unwrap();
            timeout(Duration::from_secs(2), async {
                reused.send_read(55, 0, None).await.unwrap();
                let r = frame.receive().await.unwrap();
                assert_eq!(r.req_id(), 55);
                frame.send(Builder::success(&r).build()).await.unwrap();
                reused.receive_read(55, 0).await.unwrap();
            })
            .await
            .unwrap();
            drop(reused);
            assert_eq!(pool.idle_conn(), 1);
        }
    }
}

/// The pool guard covers direct, fenced replication and batch users, without a
/// writer Drop. A fully consumed Open response is not terminal.
#[tokio::test]
async fn test_write_session_pooling_requires_acknowledged_terminal_response() {
    for (batch, replication, outcome) in [
        (false, false, "unfinished"),
        (false, false, "complete"),
        (false, false, "cancel"),
        (false, false, "rejected"),
        (false, false, "cancelled"),
        (false, false, "wrong_terminal_status"),
        (true, false, "complete"),
        (false, true, "complete"),
    ] {
        tokio::time::timeout(
            Duration::from_secs(5),
            write_session_pooling_case(batch, replication, outcome),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("batch={batch}, replication={replication}, outcome={outcome}: timed out")
        });
    }
}

async fn write_session_pooling_case(batch: bool, replication: bool, outcome: &str) {
    let (pool, context) = (create_test_pool(true, 30000), create_test_context());
    let Pair {
        client,
        mut frame,
        local,
        listener,
        worker,
    } = pair(&pool, &context, true, 8).await;
    let block = ExtendedBlock::new(1, 0, StorageType::Disk, FileType::File);
    let client = if replication {
        client.with_replication_token(block.id, "test-token".into())
    } else {
        client
    };
    let code = if batch {
        RpcCode::WriteBlocksBatch
    } else if replication {
        RpcCode::WriteReplicationBlock
    } else {
        RpcCode::WriteBlock
    };
    let blocks = [block.clone()];
    let terminal_ok = matches!(outcome, "complete" | "cancel");
    let acknowledged = terminal_ok;
    let (opened, ()) = tokio::join!(
        async {
            if batch {
                client
                    .write_blocks_batch(&blocks, 0, 64, 91, 0, 64, false)
                    .await
                    .map(|_| ())
            } else {
                client
                    .write_block(&block, 0, 64, 91, 0, 64, false, Vec::new())
                    .await
                    .map(|_| ())
            }
        },
        async {
            let request = frame.receive().await.unwrap();
            assert_eq!(request.request_status(), RequestStatus::Open);
            assert_eq!(request.code(), i8::from(code));
            let reply = if batch {
                Builder::success_with_header(
                    &request,
                    curvine_proto::BlocksBatchWriteResponse::default(),
                )
                .build()
            } else {
                Builder::success_with_header(&request, curvine_proto::BlockWriteResponse::default())
                    .build()
            };
            frame.send(reply).await.unwrap();
        }
    );
    assert!(opened.is_ok());
    assert!(client.is_active());
    assert!(!client.is_reusable(), "Open alone releases no write lease");
    if outcome == "unfinished" {
        drop(client);
        assert_eq!(pool.idle_conn(), 0);
        assert_peer_closed(&mut frame).await;
        return;
    }

    let mut commit = Box::pin(async {
        if batch {
            client
                .write_commit_batch(&blocks, 0, 64, 91, 1, outcome == "cancel")
                .await
        } else {
            client
                .write_commit(&block, 0, 64, 91, 1, outcome == "cancel")
                .await
        }
    });
    if outcome == "cancelled" {
        tokio::select! {
            r = &mut commit => panic!("terminal RPC finished before acknowledgement: {r:?}"),
            r = frame.receive() => assert_eq!(r.unwrap().request_status(), RequestStatus::Complete),
        }
    } else {
        let (result, ()) = tokio::join!(&mut commit, async {
            let request = frame.receive().await.unwrap();
            let reply = if outcome == "rejected" {
                request.error_ext(&curvine_error::FsError::common("rejected"))
            } else if outcome == "wrong_terminal_status" {
                let mut reply = request.success();
                reply.protocol.status.0 = RequestStatus::Running;
                reply
            } else {
                request.success()
            };
            frame.send(reply).await.unwrap();
        });
        assert_eq!(result.is_ok(), terminal_ok);
    }
    drop(commit);
    assert_eq!(client.is_reusable(), acknowledged);
    drop(client);
    assert_eq!(pool.idle_conn(), usize::from(acknowledged));
    if acknowledged {
        let reused = pool.acquire_write(&context, &worker).await.unwrap();
        reused.send_read(92, 0, None).await.unwrap();
        let r = frame.receive().await.unwrap();
        assert_eq!(r.req_id(), 92);
        frame.send(r.success()).await.unwrap();
        reused.receive_read(92, 0).await.unwrap();
        drop(reused);
        assert_eq!(pool.idle_conn(), 1);
    } else {
        assert_peer_closed(&mut frame).await;
        let (replacement, peer) = reacquire(&pool, &context, &listener, &worker, true, local).await;
        drop(replacement);
        drop(peer);
    }
}
