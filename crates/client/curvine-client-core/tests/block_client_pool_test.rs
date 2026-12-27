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
use curvine_model::WorkerAddress;
use curvine_rpc::handler::{Frame, RpcFrame};
use curvine_rpc::message::Builder;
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

    // Release all clients explicitly back to the pool
    for client in clients {
        client.release();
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

/// Dropping a write pipeline's RPC future poisons the raw connection, and
/// neither Drop nor explicit release() may return it to the pool.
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
    client.release();
    assert_eq!(
        pool.idle_conn(),
        0,
        "cancelled connection must not be pooled"
    );
    let (replacement, peer) = reacquire(&pool, &ctx, &listener, &worker, true, local).await;
    assert!(replacement.is_active());
    replacement.release();
    assert_eq!(pool.idle_conn(), 1, "healthy replacement is reusable");
    // FIN only after release(): an early close races the pool liveness check.
    drop(peer);
}

/// Drop closes a BlockClient without pooling; only explicit release() on an
/// active connection returns it to the pool.
#[tokio::test]
async fn test_drop_closes_without_pooling_and_release_reuses_connection() {
    let (pool, ctx) = (create_test_pool(true, 30000), create_test_context());
    let Pair {
        client,
        mut frame,
        local,
        listener,
        worker,
    } = pair(&pool, &ctx, true, 4).await;
    assert!(client.is_active());
    drop(client);
    assert_eq!(pool.idle_conn(), 0, "Drop must not pool the connection");
    assert_peer_closed(&mut frame).await;

    let (replacement, peer) = reacquire(&pool, &ctx, &listener, &worker, true, local).await;
    let mut peer_frame = RpcFrame::with_client(peer, 4096);
    replacement.release();
    assert_eq!(pool.idle_conn(), 1, "explicit release() pools active conn");

    let reused = pool.acquire_write(&ctx, &worker).await.unwrap();
    timeout(Duration::from_secs(2), async {
        reused.send_read(55, 0, None).await.unwrap();
        let r = peer_frame.receive().await.unwrap();
        assert_eq!(r.req_id(), 55);
        peer_frame.send(Builder::success(&r).build()).await.unwrap();
        reused.receive_read(55, 0).await.unwrap();
    })
    .await
    .unwrap();
    reused.release();
    assert_eq!(pool.idle_conn(), 1);
}

#[tokio::test]
async fn test_idle_client_does_not_keep_pool_alive() {
    let (pool, ctx) = (create_test_pool(true, 30_000), create_test_context());
    let weak = Arc::downgrade(&pool);
    let mut conn = pair(&pool, &ctx, false, 1).await;
    conn.client.release();
    assert_eq!(pool.idle_conn(), 1);

    // This standalone pool has no cleaner. Teardown cannot depend on the idle timeout.
    drop(pool);
    assert!(weak.upgrade().is_none(), "idle client retained its pool");
    assert_peer_closed(&mut conn.frame).await;
}

/// A connection carries only reads or only writes for its whole life, so a
/// worker can tell from its first request how to serve it.
#[tokio::test]
async fn test_reads_and_writes_keep_separate_idle_connections() {
    let (pool, ctx) = (create_test_pool(true, 30_000), create_test_context());
    let Pair {
        client,
        mut frame,
        local,
        listener,
        worker,
    } = pair(&pool, &ctx, false, 1).await;
    client.release();
    assert_eq!(pool.idle_conn(), 1);

    // A write leaves the idle read connection alone and opens its own.
    let (writer, _write_peer) = reacquire(&pool, &ctx, &listener, &worker, true, local).await;
    assert_eq!(pool.idle_conn(), 1);
    writer.release();
    assert_eq!(pool.idle_conn(), 2);

    // Each use gets its own connection back: nothing new can be opened now.
    drop(listener);
    let writer = pool.acquire_write(&ctx, &worker).await.unwrap();
    assert_eq!(pool.idle_conn(), 1);
    let reader = pool.acquire_read(&ctx, &worker).await.unwrap();
    assert_eq!(pool.idle_conn(), 0);

    // The reader is the first connection, the one `frame` is the peer of.
    drop(reader);
    assert_peer_closed(&mut frame).await;
    assert!(writer.is_active());
}

#[tokio::test]
async fn test_repeated_checkout_restores_pool_but_drop_closes() {
    let (pool, ctx) = (create_test_pool(true, 30_000), create_test_context());
    let mut conn = pair(&pool, &ctx, false, 1).await;
    // Only the accepted socket remains: a fresh connect cannot mask failed reuse.
    drop(conn.listener);
    conn.client.release();
    for _ in 0..8 {
        let client = pool.acquire_read(&ctx, &conn.worker).await.unwrap();
        assert_eq!(pool.idle_conn(), 0);
        assert!(Arc::ptr_eq(client.pool().as_ref().unwrap(), &pool));
        client.release();
        assert_eq!(pool.idle_conn(), 1);
    }

    let unfinished = pool.acquire_read(&ctx, &conn.worker).await.unwrap();
    drop(unfinished);
    assert_eq!(pool.idle_conn(), 0);
    assert_peer_closed(&mut conn.frame).await;
}

#[tokio::test]
async fn test_last_borrower_outlives_owner_with_an_idle_client() {
    let ctx = create_test_context();
    for release in [true, false] {
        let pool = create_test_pool(true, 30_000);
        let weak = Arc::downgrade(&pool);
        let mut idle = pair(&pool, &ctx, false, 1).await;
        let mut active = pair(&pool, &ctx, false, 2).await;
        idle.client.release();
        active.client.release();
        let last = pool.acquire_read(&ctx, &active.worker).await.unwrap();
        drop(pool);
        assert_eq!(weak.upgrade().unwrap().idle_conn(), 1);
        assert!(last.is_active());

        if release {
            last.release();
        } else {
            drop(last);
        }
        assert!(
            weak.upgrade().is_none(),
            "pool retained after last borrower"
        );
        assert_peer_closed(&mut idle.frame).await;
        assert_peer_closed(&mut active.frame).await;
    }
}

#[tokio::test]
async fn test_full_pool_closes_excess_and_releases_idle_client_on_teardown() {
    let pool = Arc::new(BlockClientPool::new(true, 1, 30_000));
    let weak = Arc::downgrade(&pool);
    let ctx = create_test_context();
    let mut first = pair(&pool, &ctx, false, 1).await;
    let mut excess = pair(&pool, &ctx, true, 2).await;
    first.client.release();
    excess.client.release();
    assert_eq!(pool.idle_conn(), 1);
    assert_peer_closed(&mut excess.frame).await;

    drop(pool);
    assert!(
        weak.upgrade().is_none(),
        "full pool retained by idle client"
    );
    assert_peer_closed(&mut first.frame).await;
}

#[tokio::test]
async fn test_wrong_pool_closes_client_without_retaining_either_pool() {
    let owner = create_test_pool(true, 30_000);
    let other = create_test_pool(true, 30_000);
    let weak_owner = Arc::downgrade(&owner);
    let weak_other = Arc::downgrade(&other);
    let mut conn = pair(&owner, &create_test_context(), false, 1).await;
    other.release(conn.client);
    assert_eq!((owner.idle_conn(), other.idle_conn()), (0, 0));
    assert_peer_closed(&mut conn.frame).await;
    drop((owner, other));
    assert!(weak_owner.upgrade().is_none());
    assert!(weak_other.upgrade().is_none());
}

#[tokio::test]
async fn test_cleaner_releases_pool_before_idle_timeout_after_context_drop() {
    wait_for_test_server_ready().await;
    let mut conf = ClusterConf::default();
    conf.client.enable_block_conn_pool = true;
    conf.client.block_conn_idle_size = 2;
    conf.client.block_conn_idle_time_ms = 30_000;
    conf.client.clean_task_interval_ms = 50;
    let ctx = Arc::new(FsContext::with_rt(conf, TEST_SERVER.1.clone()).unwrap());
    let worker = get_test_server_addr();
    let reader = ctx.acquire_read(&worker).await.unwrap();
    let writer = ctx.acquire_write(&worker).await.unwrap();
    let pool = reader.pool().as_ref().unwrap().clone();
    let weak = Arc::downgrade(&pool);
    reader.release();
    writer.release();
    assert_eq!(pool.idle_conn(), 2);

    FsContext::start_clean_task(&ctx, pool);
    drop(ctx);
    timeout(Duration::from_secs(2), async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cleaner exit must release the pool without waiting for idle expiry");
}
