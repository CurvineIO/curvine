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

//! T10 8-scenario RDMA chaos & fault-injection acceptance suite (`SPEC-RDMA-001` §5.1).

use curvine_client_core::block::{BlockReader, BlockWriter, RdmaClientEnv};
use curvine_client_core::file::FsContext;
use curvine_config::{ClusterConf, RdmaFallbackPolicy, WorkerConf};
use curvine_core_error::CommonResult;
use curvine_error::FsError;
use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_metrics::{Metrics, RdmaMetrics};
use curvine_model::{
    ExtendedBlock, FileType, LocatedBlock, ProtoUtils, StorageType, WorkerAddress,
};
use curvine_net::net::{InetAddr, NetUtils};
use curvine_proto::{
    BlockReadRequest, BlockWriteRequest, DataHeaderProto, RdmaBootstrapRequest,
    RdmaBootstrapResponse, RdmaRailEndpointProto, RdmaRemoteTokenProto,
};
use curvine_rdma::{
    BackendKind, MrPool, MrPoolConfig, RdmaBackend, TcpRmaBackend, TcpRmaFaultHook,
};
use curvine_rpc::handler::HandlerService;
use curvine_rpc::message::{Builder, RequestStatus};
use curvine_rpc::server::{RpcServer, ServerConf};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{AsyncRuntime, JoinHandle, RpcRuntime, Runtime};
use curvine_tests::Testing;
use curvine_worker::worker::{Worker, WorkerService};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

const WATCHDOG: Duration = Duration::from_secs(5);

struct ServerTask(JoinHandle<()>);

impl Drop for ServerTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct WorkerHarness {
    port: u16,
    worker_addr: WorkerAddress,
    _service: WorkerService,
    fault_hook: Arc<TcpRmaFaultHook>,
    _task: ServerTask,
    proxy_task: Option<JoinHandle<()>>,
    proxy_stop: tokio::sync::watch::Sender<bool>,
    _data_dir: tempfile::TempDir,
    _worker_rt: Arc<Runtime>,
}

impl Drop for WorkerHarness {
    fn drop(&mut self) {
        let _ = self.proxy_stop.send(true);
    }
}

impl WorkerHarness {
    async fn start(
        name: &str,
        worker_id: u32,
        port_override: Option<u16>,
        worker_mr_pool: &str,
        worker_chunk_size: &str,
    ) -> Self {
        let worker_rt = Arc::new(AsyncRuntime::new(format!("worker-{name}"), 2, 2));
        let data_dir = tempfile::Builder::new()
            .prefix(&format!("worker-rdma-chaos-{name}-"))
            .tempdir()
            .expect("create worker chaos tempdir");
        let mut conf = ClusterConf {
            format_worker: true,
            worker: WorkerConf {
                io_threads: 1,
                worker_threads: 1,
                scheduler_threads: 1,
                executor_threads: 1,
                dir_reserved: "0".to_string(),
                data_dir: vec![format!("[MEM:64MB]{}", data_dir.path().display())],
                ..WorkerConf::default()
            },
            ..ClusterConf::default()
        };
        conf.worker.rdma.enabled = true;
        conf.worker.rdma.backend = "tcp-rma".to_string();
        conf.worker.rdma.chunk_size = worker_chunk_size.to_string();
        conf.worker.rdma.mr_pool = worker_mr_pool.to_string();
        conf.worker.rdma.hugepage = false;
        conf.worker.rdma.fallback = "fail".to_string();

        let _worker = Worker::with_conf(conf.clone()).unwrap();
        let service =
            WorkerService::with_conf(&conf, worker_rt.clone(), format!("chaos-{name}")).unwrap();
        let handler_view = service.get_message_handler(None);
        let plane = handler_view.rdma_plane.clone().unwrap();
        let fault_hook = plane.tcp_rma_fault_hook().unwrap().clone();

        let backend_port = NetUtils::hold_available_port();
        let server = RpcServer::with_rt(
            worker_rt.clone(),
            ServerConf {
                timeout_ms: 5000,
                close_idle: false,
                enable_splice: false,
                ..ServerConf::with_hostname("127.0.0.1", backend_port)
            },
            service.clone(),
        );
        let mut listener = server.new_state_listener();
        let task = ServerTask(worker_rt.spawn(async move {
            let _ = server.run().await;
        }));
        timeout(WATCHDOG, listener.wait_running())
            .await
            .expect("worker bind timeout")
            .unwrap();

        let (port, proxy_listener) = match port_override {
            Some(p) => (
                p,
                tokio::net::TcpListener::bind(("127.0.0.1", p))
                    .await
                    .expect("bind worker frontend proxy override"),
            ),
            None => {
                let l = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                    .await
                    .expect("bind worker frontend proxy");
                let p = l.local_addr().unwrap().port();
                (p, l)
            }
        };
        let (proxy_stop, mut stop_rx) = tokio::sync::watch::channel(false);
        let conn_stop_tx = proxy_stop.clone();
        let proxy_task = worker_rt.spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = stop_rx.wait_for(|v| *v) => break,
                    _ = conns.join_next(), if !conns.is_empty() => {}
                    accepted = proxy_listener.accept() => {
                        let Ok((mut client_stream, _)) = accepted else {
                            break;
                        };
                        let mut conn_stop = conn_stop_tx.subscribe();
                        conns.spawn(async move {
                            let Ok(mut server_stream) =
                                tokio::net::TcpStream::connect(("127.0.0.1", backend_port)).await
                            else {
                                return;
                            };
                            tokio::select! {
                                _ = conn_stop.wait_for(|v| *v) => {}
                                _ = tokio::io::copy_bidirectional(&mut client_stream, &mut server_stream) => {}
                            }
                        });
                    }
                }
            }
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });

        let worker_addr = WorkerAddress {
            worker_id,
            hostname: "127.0.0.1".to_string(),
            ip_addr: "127.0.0.1".to_string(),
            rpc_port: port.into(),
            web_port: 8998,
        };
        Self {
            port,
            worker_addr,
            _service: service,
            fault_hook,
            _task: task,
            proxy_task: Some(proxy_task),
            proxy_stop,
            _data_dir: data_dir,
            _worker_rt: worker_rt,
        }
    }

    async fn shutdown(mut self) {
        let _ = self.proxy_stop.send(true);
        if let Some(handle) = self.proxy_task.take() {
            let _ = handle.await;
        }
    }
}

fn rdma_client_conf(fallback: &str, pool_enabled: bool) -> ClusterConf {
    let mut conf = ClusterConf::default();
    conf.client.short_circuit = false;
    conf.client.enable_block_conn_pool = pool_enabled;
    conf.client.block_size = 4 * 1024 * 1024;
    conf.client.write_chunk_size = 128 * 1024;
    conf.client.read_chunk_size = 128 * 1024;
    conf.client.write_pipeline_depth = 4;
    conf.client.read_pipeline_depth = 4;
    conf.client.rdma.enabled = true;
    conf.client.rdma.backend = "tcp-rma".to_string();
    conf.client.rdma.chunk_size = "256KB".to_string();
    conf.client.rdma.mr_pool = "4MB".to_string();
    conf.client.rdma.hugepage = false;
    conf.client.rdma.fallback = fallback.to_string();
    conf.client.rdma.small_io_write = "64KB".to_string();
    conf.client.rdma.small_io_read = "32KB".to_string();
    conf
}

fn pattern_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(37) ^ (seed as usize)) % 251) as u8)
        .collect()
}

async fn read_all_block(
    fs_ctx: &Arc<FsContext>,
    block: ExtendedBlock,
    locs: Vec<WorkerAddress>,
) -> Vec<u8> {
    let mut reader = BlockReader::new(fs_ctx.clone(), LocatedBlock::new(block, locs), 0)
        .await
        .unwrap();
    let mut out = Vec::new();
    while reader.has_remaining() {
        let s = reader.read().await.unwrap();
        if s.is_empty() {
            break;
        }
        out.extend_from_slice(s.as_slice());
    }
    reader.complete().await.unwrap();
    out
}

async fn wait_mr_quarantine_drained(pool: &MrPool) {
    timeout(Duration::from_secs(3), async {
        loop {
            pool.reclaim_quarantined();
            let stats = pool.stats();
            if stats.quarantined_slots == 0 && stats.free_slots == stats.capacity_slots {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for quarantined MR slots to drain to zero");
}

#[test]
fn fault_01_write_mid_qp_fatal_quarantine_query_progress_and_tcp_resume() {
    let rt = Arc::new(AsyncRuntime::new("chaos-01", 2, 2));
    rt.block_on(async {
        let worker = WorkerHarness::start("f01", 101, None, "4MB", "256KB").await;
        let mut conf = rdma_client_conf("tcp", false);
        conf.client.data_timeout_ms = 2_000;
        let fs_ctx = Arc::new(FsContext::with_rt(conf, rt.clone()).unwrap());
        let env = fs_ctx.rdma_env().unwrap().clone();

        let chunk = 128 * 1024usize;
        let payload = pattern_bytes(chunk * 5, 11);
        let expected_crc = crc32c::crc32c(&payload);
        let blk = ExtendedBlock::new(10001, 0, StorageType::Mem, FileType::File);

        let mut writer = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(blk.clone(), vec![worker.worker_addr.clone()]),
            0,
            4 * 1024 * 1024,
        )
        .await
        .unwrap();

        writer
            .write(DataSlice::mem_slice(&payload[..chunk * 2]))
            .await
            .unwrap();
        writer.flush().await.unwrap();

        // Scenario 1: Inject QP Fatal (`IBV_WC_RETRY_EXC_ERR` analog on worker RDMA pull).
        worker.fault_hook.inject_next_read_fatal();
        writer
            .write(DataSlice::mem_slice(&payload[chunk * 2..]))
            .await
            .unwrap();
        let commit = writer.complete().await.unwrap();
        assert_eq!(commit.block_len, payload.len() as i64);
        assert!(
            !worker
                .fault_hook
                .fail_next_read_fatal
                .load(Ordering::Acquire),
            "expected injected read fatal fault to trigger"
        );
        assert!(
            env.is_worker_tripped(&worker.worker_addr).is_some(),
            "expected RDMA circuit breaker to trip after write QP fatal"
        );
        assert!(
            env.mr_pool().stats().quarantine_events_total > 0,
            "expected cancelled/abandoned RDMA writes to quarantine MR slots"
        );

        wait_mr_quarantine_drained(env.mr_pool()).await;

        let mut read_blk = blk;
        read_blk.len = payload.len() as i64;
        let got = read_all_block(&fs_ctx, read_blk, vec![worker.worker_addr.clone()]).await;
        assert_eq!(crc32c::crc32c(&got), expected_crc);
        assert_eq!(got, payload);
    });
}

#[test]
fn fault_02_read_mid_transfer_disconnect_fallback_tcp_without_dirty_bytes() {
    let rt = Arc::new(AsyncRuntime::new("chaos-02", 2, 2));
    rt.block_on(async {
        let worker = WorkerHarness::start("f02", 102, None, "4MB", "256KB").await;
        let mut conf = rdma_client_conf("tcp", false);
        conf.client.data_timeout_ms = 2_000;
        let fs_ctx = Arc::new(FsContext::with_rt(conf, rt.clone()).unwrap());
        let env = fs_ctx.rdma_env().unwrap().clone();

        let chunk = 128 * 1024usize;
        // 8 chunks (1 MiB) > `read_pipeline_depth = 4` so trailing chunks remain unrequested
        // when `s0` returns and the fatal read fault fires deterministically on a later chunk.
        let payload = pattern_bytes(chunk * 8, 22);
        let expected_crc = crc32c::crc32c(&payload);
        let blk = ExtendedBlock::new(10002, 0, StorageType::Mem, FileType::File);

        let mut writer = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(blk.clone(), vec![worker.worker_addr.clone()]),
            0,
            4 * 1024 * 1024,
        )
        .await
        .unwrap();
        writer.write(DataSlice::mem_slice(&payload)).await.unwrap();
        writer.complete().await.unwrap();

        let mut read_blk = blk;
        read_blk.len = payload.len() as i64;
        let got = {
            let mut reader = BlockReader::new(
                fs_ctx.clone(),
                LocatedBlock::new(read_blk, vec![worker.worker_addr.clone()]),
                0,
            )
            .await
            .unwrap();

            // Read first slice over RDMA cleanly, then inject fatal fault on worker RDMA_WRITE_WITH_IMM.
            let s0 = reader.read().await.unwrap();
            assert!(!s0.is_empty());
            let mut got = s0.as_slice().to_vec();
            drop(s0);

            worker.fault_hook.inject_next_write_fatal();
            while reader.has_remaining() {
                let s = reader.read().await.unwrap();
                if s.is_empty() {
                    break;
                }
                got.extend_from_slice(s.as_slice());
            }
            reader.complete().await.unwrap();
            got
        };
        assert!(
            !worker
                .fault_hook
                .fail_next_write_fatal
                .load(Ordering::Acquire),
            "expected injected RDMA_WRITE_WITH_IMM fatal fault to fire"
        );
        assert!(
            env.is_worker_tripped(&worker.worker_addr).is_some(),
            "expected mid-read disconnect to trip RDMA circuit and fall back to TCP"
        );
        wait_mr_quarantine_drained(env.mr_pool()).await;

        assert_eq!(crc32c::crc32c(&got), expected_crc);
        assert_eq!(got, payload);
    });
}

#[test]
fn fault_03_worker_kill_during_multi_replica_write_degrades_without_deadlock() {
    let rt = Arc::new(AsyncRuntime::new("chaos-03", 4, 2));
    rt.block_on(async {
        let w0 = WorkerHarness::start("f03-w0", 201, None, "4MB", "256KB").await;
        let w1 = WorkerHarness::start("f03-w1", 202, None, "4MB", "256KB").await;
        let w2 = WorkerHarness::start("f03-w2", 203, None, "4MB", "256KB").await;

        let mut conf = rdma_client_conf("tcp", false);
        conf.client.data_timeout_ms = 2_000;
        let fs_ctx = Arc::new(FsContext::with_rt(conf, rt.clone()).unwrap());
        let env = fs_ctx.rdma_env().unwrap().clone();

        let chunk = 128 * 1024usize;
        let payload = pattern_bytes(chunk * 4, 33);
        let blk = ExtendedBlock::new(10003, 0, StorageType::Mem, FileType::File);

        let mut writer = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(
                blk.clone(),
                vec![
                    w0.worker_addr.clone(),
                    w1.worker_addr.clone(),
                    w2.worker_addr.clone(),
                ],
            ),
            0,
            4 * 1024 * 1024,
        )
        .await
        .unwrap();

        writer
            .write(DataSlice::mem_slice(&payload[..chunk * 2]))
            .await
            .unwrap();
        writer.flush().await.unwrap();

        // Pipeline another un-flushed chunk so w0 has active in-flight RDMA state when killed.
        writer
            .write(DataSlice::mem_slice(&payload[chunk * 2..chunk * 3]))
            .await
            .unwrap();

        // Force-kill Worker 0's connections mid-write.
        drop(w0);

        // Surviving replicas w1 and w2 continue cleanly (BlockWriter degrades dead replica without deadlock).
        let commit = timeout(Duration::from_secs(10), async {
            writer
                .write(DataSlice::mem_slice(&payload[chunk * 3..]))
                .await
                .unwrap();
            writer.complete().await.unwrap()
        })
        .await
        .expect("multi-replica write deadlocked after worker kill");

        let mut survivor_ids: Vec<u32> = commit.locations.iter().map(|l| l.worker_id).collect();
        survivor_ids.sort_unstable();
        assert_eq!(survivor_ids, vec![202, 203]);
        assert_eq!(commit.block_len, payload.len() as i64);

        wait_mr_quarantine_drained(env.mr_pool()).await;

        let mut read_blk = blk;
        read_blk.len = payload.len() as i64;
        let got_w1 = read_all_block(&fs_ctx, read_blk.clone(), vec![w1.worker_addr.clone()]).await;
        let got_w2 = read_all_block(&fs_ctx, read_blk, vec![w2.worker_addr.clone()]).await;
        assert_eq!(got_w1, payload);
        assert_eq!(got_w2, payload);
    });
}

#[test]
fn fault_04_single_slot_mr_pool_high_concurrency_backpressure_no_oom_or_deadlock() {
    let rt = Arc::new(AsyncRuntime::new("chaos-04", 4, 2));
    rt.block_on(async {
        let worker = WorkerHarness::start("f04", 104, None, "32MB", "2MB").await;

        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let backend = Arc::new(TcpRmaBackend::new("single-slot-client", lo, lo, 1));
        // Scenario 4: Intentionally configure a 1-slot MrPool (`1 * 2MB` per 2 MiB alignment).
        let pool = Arc::new(
            MrPool::new(
                backend.as_ref(),
                MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024),
            )
            .unwrap(),
        );
        assert_eq!(pool.stats().capacity_slots, 1);

        let env = RdmaClientEnv::from_components(
            BackendKind::TcpRma,
            backend,
            pool.clone(),
            "single-slot-client".to_string(),
            2 * 1024 * 1024,
            1,
            32 * 1024,
            32 * 1024,
            RdmaFallbackPolicy::Fail,
        )
        .unwrap();

        let mut conf = rdma_client_conf("fail", false);
        conf.client.write_chunk_size = 2 * 1024 * 1024;
        conf.client.read_chunk_size = 2 * 1024 * 1024;
        conf.client.write_pipeline_depth = 1;
        conf.client.read_pipeline_depth = 1;
        conf.client.rdma.enabled = false;
        let fs_ctx = Arc::new(
            FsContext::with_rt(conf, rt.clone())
                .unwrap()
                .with_rdma_env(Some(env)),
        );

        let tasks = (0..8u64).map(|idx| {
            let ctx = fs_ctx.clone();
            let addr = worker.worker_addr.clone();
            tokio::spawn(async move {
                let payload = pattern_bytes(2 * 1024 * 1024 + 256 * 1024, (40 + idx) as u8);
                let blk =
                    ExtendedBlock::new(20_000 + idx as i64, 0, StorageType::Mem, FileType::File);
                let mut w = BlockWriter::new(
                    ctx.clone(),
                    LocatedBlock::new(blk.clone(), vec![addr.clone()]),
                    0,
                    4 * 1024 * 1024,
                )
                .await
                .unwrap();
                for c in payload.chunks(1024 * 1024) {
                    w.write(DataSlice::mem_slice(c)).await.unwrap();
                }
                w.complete().await.unwrap();

                let mut rb = blk;
                rb.len = payload.len() as i64;
                let got = read_all_block(&ctx, rb, vec![addr]).await;
                assert_eq!(got, payload);
            })
        });

        timeout(
            Duration::from_secs(15),
            futures::future::try_join_all(tasks),
        )
        .await
        .expect("single-slot MrPool high concurrency timed out")
        .unwrap();

        wait_mr_quarantine_drained(&pool).await;
    });
}

#[test]
fn fault_05_client_tokio_timeout_cancel_triggers_quarantine_and_drains_to_zero() {
    let rt = Arc::new(AsyncRuntime::new("chaos-05", 2, 2));
    rt.block_on(async {
        let worker = WorkerHarness::start("f05", 105, None, "4MB", "256KB").await;

        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let backend = Arc::new(TcpRmaBackend::new("timeout-client", lo, lo, 1));
        let client_hook = backend.fault_hook();
        let pool = Arc::new(
            MrPool::new(
                backend.as_ref(),
                MrPoolConfig::new(2 * 1024 * 1024, 128 * 1024),
            )
            .unwrap(),
        );
        let env = RdmaClientEnv::from_components(
            BackendKind::TcpRma,
            backend,
            pool.clone(),
            "timeout-client".to_string(),
            128 * 1024,
            4,
            32 * 1024,
            32 * 1024,
            RdmaFallbackPolicy::Fail,
        )
        .unwrap();

        let mut conf = rdma_client_conf("fail", false);
        conf.client.rdma.enabled = false;
        let fs_ctx = Arc::new(
            FsContext::with_rt(conf, rt.clone())
                .unwrap()
                .with_rdma_env(Some(env)),
        );

        let blk = ExtendedBlock::new(10005, 0, StorageType::Mem, FileType::File);
        let payload = pattern_bytes(256 * 1024, 55);

        // Sub-case A: Slow down transfer ack so `tokio::time::timeout` cancels the in-flight RDMA write future.
        worker.fault_hook.set_ack_delay_ms(400);
        client_hook.set_ack_delay_ms(400);
        {
            let mut writer = BlockWriter::new(
                fs_ctx.clone(),
                LocatedBlock::new(blk.clone(), vec![worker.worker_addr.clone()]),
                0,
                4 * 1024 * 1024,
            )
            .await
            .unwrap();

            let timed_out = timeout(Duration::from_millis(25), async {
                writer.write(DataSlice::mem_slice(&payload)).await?;
                writer.flush().await
            })
            .await;
            assert!(timed_out.is_err(), "expected tokio timeout cancellation");
            drop(writer);
        }

        worker.fault_hook.set_ack_delay_ms(0);
        client_hook.set_ack_delay_ms(0);
        let write_quarantines = pool.stats().quarantine_events_total;
        assert!(
            write_quarantines > 0,
            "expected write timeout cancellation to trigger slot quarantine"
        );
        wait_mr_quarantine_drained(&pool).await;

        // Sub-case B: Write cleanly, then cancel an in-flight RDMA read via `tokio::time::timeout`.
        let blk_read = ExtendedBlock::new(100051, 0, StorageType::Mem, FileType::File);
        let mut clean_writer = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(blk_read.clone(), vec![worker.worker_addr.clone()]),
            0,
            4 * 1024 * 1024,
        )
        .await
        .unwrap();
        clean_writer
            .write(DataSlice::mem_slice(&payload))
            .await
            .unwrap();
        clean_writer.complete().await.unwrap();

        worker.fault_hook.set_send_delay_ms(400);
        worker.fault_hook.set_ack_delay_ms(400);
        {
            let mut read_blk = blk_read;
            read_blk.len = payload.len() as i64;
            let mut reader = BlockReader::new(
                fs_ctx.clone(),
                LocatedBlock::new(read_blk, vec![worker.worker_addr.clone()]),
                0,
            )
            .await
            .unwrap();
            let timed_out = timeout(Duration::from_millis(25), reader.read()).await;
            assert!(
                timed_out.is_err(),
                "expected read tokio timeout cancellation"
            );
            drop(reader);
        }
        worker.fault_hook.set_send_delay_ms(0);
        worker.fault_hook.set_ack_delay_ms(0);
        assert!(
            pool.stats().quarantine_events_total > write_quarantines,
            "expected read timeout cancellation to trigger additional slot quarantine"
        );
        wait_mr_quarantine_drained(&pool).await;
    });
}

#[test]
fn fault_06_tampered_remote_token_oob_len_and_wrong_nonce_rejected() {
    let rt = Arc::new(AsyncRuntime::new("chaos-06", 2, 2));
    rt.block_on(async {
        let worker = WorkerHarness::start("f06", 106, None, "4MB", "256KB").await;
        let mut conf = rdma_client_conf("fail", false);
        conf.client.rdma.enabled = false;
        let env = RdmaClientEnv::from_components(
            BackendKind::TcpRma,
            Arc::new(TcpRmaBackend::new(
                "tamper-client",
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                1,
            )),
            Arc::new(
                MrPool::new(
                    &TcpRmaBackend::new(
                        "tamper-pool",
                        IpAddr::V4(Ipv4Addr::LOCALHOST),
                        IpAddr::V4(Ipv4Addr::LOCALHOST),
                        1,
                    ),
                    MrPoolConfig::new(2 * 1024 * 1024, 256 * 1024),
                )
                .unwrap(),
            ),
            "tamper-client".to_string(),
            256 * 1024,
            4,
            32 * 1024,
            32 * 1024,
            RdmaFallbackPolicy::Fail,
        )
        .unwrap();

        let connector =
            curvine_rpc::client::ClusterConnector::with_rt(conf.client_rpc_conf(), rt.clone());
        let rpc_client = connector
            .factory()
            .create(&InetAddr::new("127.0.0.1", worker.port), false)
            .await
            .unwrap();
        let (pendings, client_rails) = {
            let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
            let b = TcpRmaBackend::new("tamper-boot", lo, lo, 1);
            let p = b
                .prepare_endpoint(0, curvine_rdma::EndpointSide::Initiator)
                .unwrap();
            let rail = b.rails()[0].clone();
            let proto = RdmaRailEndpointProto {
                rail_index: Some(0),
                device_name: Some(rail.device_name),
                link_layer: Some(1),
                numa_node: rail.numa_node,
                subnet_prefix: Some(rail.gid.to_vec()),
                handshake_blob: Some(p.local_handshake().to_vec()),
            };
            (p, proto)
        };
        let boot_msg = Builder::new()
            .code(RpcCode::RdmaBootstrap)
            .request(RequestStatus::Rpc)
            .req_id(Utils::req_id())
            .seq_id(0)
            .proto_header(RdmaBootstrapRequest {
                client_name: "tamper-client".to_string(),
                backend: "tcp-rma".to_string(),
                client_boot_epoch: env.client_boot_epoch(),
                client_rails: vec![client_rails],
                component_info: None,
            })
            .build();
        let boot_rep = rpc_client
            .timeout_rpc(Duration::from_secs(5), boot_msg)
            .await
            .unwrap();
        let boot_hdr: RdmaBootstrapResponse = boot_rep.parse_header().unwrap();
        assert!(boot_hdr.accepted);
        let _ep = pendings
            .activate(boot_hdr.worker_rails[0].handshake_blob.as_deref().unwrap())
            .await
            .unwrap();

        let blk = ExtendedBlock::new(10006, 0, StorageType::Mem, FileType::File);
        let write_req = Utils::req_id();
        let open_msg = Builder::new()
            .code(RpcCode::WriteBlock)
            .request(RequestStatus::Open)
            .req_id(write_req)
            .seq_id(0)
            .proto_header(BlockWriteRequest {
                block: ProtoUtils::extend_block_to_pb(blk.clone()),
                off: 0,
                block_size: 1024 * 1024,
                short_circuit: false,
                client_name: "tamper-client".to_string(),
                chunk_size: 128 * 1024,
                pipeline_stream: Vec::new(),
                component_info: None,
            })
            .build();
        rpc_client
            .timeout_rpc(Duration::from_secs(5), open_msg)
            .await
            .unwrap()
            .check_error_ext::<FsError>()
            .unwrap();

        // Tamper 1: OOB len (> max_chunk_size) & unaligned addr -> rejected immediately.
        let bad_oob = DataHeaderProto {
            offset: 0,
            flush: false,
            is_last: false,
            rdma_token: Some(RdmaRemoteTokenProto {
                addr: 0x1001,
                len: 1024 * 1024,
                session_nonce: 0x1111,
                seq_id: 0,
                rail_rkeys: vec![],
                preferred_rail: Some(0),
            }),
            rdma_actual_len: None,
            chunk_crc32c: None,
        };
        let rep_oob = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Running)
                    .req_id(write_req)
                    .seq_id(1)
                    .proto_header(bad_oob)
                    .build(),
            )
            .await
            .unwrap();
        assert!(rep_oob.check_error_ext::<FsError>().is_err());

        // Cancel Tamper 1 session cleanly before opening a fresh WriteBlock session for Tamper 2
        // so `session_nonce = 0x1111` does not mask the fake-`rkey` check.
        let _ = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Cancel)
                    .req_id(write_req)
                    .seq_id(2)
                    .proto_header(BlockWriteRequest {
                        block: ProtoUtils::extend_block_to_pb(blk.clone()),
                        off: 0,
                        block_size: 1024 * 1024,
                        short_circuit: false,
                        client_name: "tamper-client".to_string(),
                        chunk_size: 128 * 1024,
                        pipeline_stream: Vec::new(),
                        component_info: None,
                    })
                    .build(),
            )
            .await
            .unwrap();

        let write_req2 = Utils::req_id();
        rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Open)
                    .req_id(write_req2)
                    .seq_id(0)
                    .proto_header(BlockWriteRequest {
                        block: ProtoUtils::extend_block_to_pb(blk.clone()),
                        off: 0,
                        block_size: 1024 * 1024,
                        short_circuit: false,
                        client_name: "tamper-client".to_string(),
                        chunk_size: 128 * 1024,
                        pipeline_stream: Vec::new(),
                        component_info: None,
                    })
                    .build(),
            )
            .await
            .unwrap()
            .check_error_ext::<FsError>()
            .unwrap();

        // Tamper 2: valid token bound to session_nonce A, then mismatched session_nonce B.
        let tok_good_shape = RdmaRemoteTokenProto {
            addr: 0x1000_0000,
            len: 4096,
            session_nonce: 0xaaaa_bbbb,
            seq_id: 0,
            rail_rkeys: vec![curvine_proto::RdmaRailRkeyProto {
                rail_index: 0,
                rkey: 99999,
            }],
            preferred_rail: Some(0),
        };
        let mut tok_wrong_nonce = tok_good_shape.clone();
        tok_wrong_nonce.session_nonce = 0xaaaa_bbbc;

        // First call binds session_nonce = 0xaaaa_bbbb cleanly and fails on fake rkey (NOT nonce).
        let rep_fake_rkey = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Running)
                    .req_id(write_req2)
                    .seq_id(1)
                    .proto_header(DataHeaderProto {
                        offset: 0,
                        flush: false,
                        is_last: false,
                        rdma_token: Some(tok_good_shape),
                        rdma_actual_len: None,
                        chunk_crc32c: None,
                    })
                    .build(),
            )
            .await
            .unwrap();
        let rkey_err = rep_fake_rkey.check_error_ext::<FsError>().unwrap_err();
        assert!(
            !rkey_err.to_string().contains("session_nonce mismatch"),
            "expected fake-rkey rejection, got: {rkey_err}"
        );

        let rep_nonce = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Running)
                    .req_id(write_req2)
                    .seq_id(2)
                    .proto_header(DataHeaderProto {
                        offset: 0,
                        flush: false,
                        is_last: false,
                        rdma_token: Some(tok_wrong_nonce),
                        rdma_actual_len: None,
                        chunk_crc32c: None,
                    })
                    .build(),
            )
            .await
            .unwrap();
        let nonce_err = rep_nonce.check_error_ext::<FsError>().unwrap_err();
        assert!(nonce_err.to_string().contains("session_nonce mismatch"));

        // Cancel open write cleanly first, then write a clean block and tamper ReadBlock.
        let _ = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::WriteBlock)
                    .request(RequestStatus::Cancel)
                    .req_id(write_req2)
                    .seq_id(4)
                    .proto_header(BlockWriteRequest {
                        block: ProtoUtils::extend_block_to_pb(blk.clone()),
                        off: 0,
                        block_size: 1024 * 1024,
                        client_name: "tamper-client".to_string(),
                        ..Default::default()
                    })
                    .build(),
            )
            .await
            .unwrap();

        let tcp_blk = ExtendedBlock::new(100060, 0, StorageType::Mem, FileType::File);
        let ctx_ok =
            Arc::new(FsContext::with_rt(rdma_client_conf("fail", false), rt.clone()).unwrap());
        let mut w_ok = BlockWriter::new(
            ctx_ok,
            LocatedBlock::new(tcp_blk.clone(), vec![worker.worker_addr.clone()]),
            0,
            1024 * 1024,
        )
        .await
        .unwrap();
        w_ok.write(DataSlice::mem_slice(&pattern_bytes(64 * 1024, 6)))
            .await
            .unwrap();
        w_ok.complete().await.unwrap();

        let read_req = Utils::req_id();
        let open_r = Builder::new()
            .code(RpcCode::ReadBlock)
            .request(RequestStatus::Open)
            .req_id(read_req)
            .seq_id(0)
            .proto_header(BlockReadRequest {
                id: tcp_blk.id,
                off: 0,
                len: 64 * 1024,
                chunk_size: 4096,
                short_circuit: false,
                enable_read_ahead: false,
                read_ahead_len: 0,
                drop_cache_len: 0,
                component_info: None,
            })
            .build();
        rpc_client
            .timeout_rpc(Duration::from_secs(5), open_r)
            .await
            .unwrap()
            .check_error_ext::<FsError>()
            .unwrap();

        let read_oob = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::ReadBlock)
                    .request(RequestStatus::Running)
                    .req_id(read_req)
                    .seq_id(1)
                    .proto_header(DataHeaderProto {
                        offset: 0,
                        flush: false,
                        is_last: false,
                        rdma_token: Some(RdmaRemoteTokenProto {
                            addr: 0x1000_0000,
                            len: 1024 * 1024, // OOB > max_chunk_size 256KB
                            session_nonce: 0x9999,
                            seq_id: 0,
                            rail_rkeys: vec![],
                            preferred_rail: Some(0),
                        }),
                        rdma_actual_len: None,
                        chunk_crc32c: None,
                    })
                    .build(),
            )
            .await
            .unwrap();
        assert!(read_oob.check_error_ext::<FsError>().is_err());

        // Bind nonce 0x8888 (fails fake rkey cleanly), then reject wrong nonce 0x8889.
        let tok_r_a = RdmaRemoteTokenProto {
            addr: 0x1000_0000,
            len: 4096,
            session_nonce: 0x8888,
            seq_id: 0,
            rail_rkeys: vec![curvine_proto::RdmaRailRkeyProto {
                rail_index: 0,
                rkey: 77777,
            }],
            preferred_rail: Some(0),
        };
        let _ = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::ReadBlock)
                    .request(RequestStatus::Running)
                    .req_id(read_req)
                    .seq_id(2)
                    .proto_header(DataHeaderProto {
                        offset: 0,
                        flush: false,
                        is_last: false,
                        rdma_token: Some(tok_r_a.clone()),
                        rdma_actual_len: None,
                        chunk_crc32c: None,
                    })
                    .build(),
            )
            .await
            .unwrap();
        let mut tok_r_b = tok_r_a;
        tok_r_b.session_nonce = 0x8889;
        let rep_r_nonce = rpc_client
            .timeout_rpc(
                Duration::from_secs(5),
                Builder::new()
                    .code(RpcCode::ReadBlock)
                    .request(RequestStatus::Running)
                    .req_id(read_req)
                    .seq_id(3)
                    .proto_header(DataHeaderProto {
                        offset: 0,
                        flush: false,
                        is_last: false,
                        rdma_token: Some(tok_r_b),
                        rdma_actual_len: None,
                        chunk_crc32c: None,
                    })
                    .build(),
            )
            .await
            .unwrap();
        let r_nonce_err = rep_r_nonce.check_error_ext::<FsError>().unwrap_err();
        assert!(r_nonce_err.to_string().contains("session_nonce mismatch"));
    });
}

#[test]
fn fault_07_worker_restart_boot_epoch_change_renegotiates_qp() {
    let rt = Arc::new(AsyncRuntime::new("chaos-07", 2, 2));
    rt.block_on(async {
        let fixed_port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let worker1 = WorkerHarness::start("f07-1", 107, Some(fixed_port), "4MB", "256KB").await;
        let addr = worker1.worker_addr.clone();

        let conf = rdma_client_conf("fail", true);
        let fs_ctx = Arc::new(FsContext::with_rt(conf, rt.clone()).unwrap());
        let env = fs_ctx.rdma_env().unwrap().clone();

        let p1 = pattern_bytes(256 * 1024, 71);
        let blk1 = ExtendedBlock::new(10007, 0, StorageType::Mem, FileType::File);
        let mut w1 = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(blk1.clone(), vec![addr.clone()]),
            0,
            1024 * 1024,
        )
        .await
        .unwrap();
        w1.write(DataSlice::mem_slice(&p1)).await.unwrap();
        w1.complete().await.unwrap();
        let epoch1 = env.expected_worker_epoch(&addr).unwrap();

        // Simulate Worker restart on identical WorkerAddress (`worker_boot_epoch` changes).
        worker1.shutdown().await;
        let _worker2 = WorkerHarness::start("f07-2", 107, Some(fixed_port), "4MB", "256KB").await;

        let p2 = pattern_bytes(256 * 1024, 72);
        let blk2 = ExtendedBlock::new(10008, 0, StorageType::Mem, FileType::File);
        let mut w2 = BlockWriter::new(
            fs_ctx.clone(),
            LocatedBlock::new(blk2.clone(), vec![addr.clone()]),
            0,
            1024 * 1024,
        )
        .await
        .unwrap();
        w2.write(DataSlice::mem_slice(&p2)).await.unwrap();
        w2.complete().await.unwrap();
        let epoch2 = env.expected_worker_epoch(&addr).unwrap();
        assert_ne!(epoch1, epoch2);

        let mut rb2 = blk2;
        rb2.len = p2.len() as i64;
        let got2 = read_all_block(&fs_ctx, rb2, vec![addr]).await;
        assert_eq!(got2, p2);
    });
}

#[test]
fn fault_08_missing_libibverbs_container_starts_with_tcp_fallback_and_startup_metric(
) -> CommonResult<()> {
    let before_startup_fb = RdmaMetrics::global()
        .fallback_tcp_total
        .with_label_values(&["startup", "libfabric_unavailable"])
        .get();

    // Unavailable RDMA backend with `fallback = "tcp"` on both worker and client must start
    // cleanly, complete end-to-end I/O over TCP, and increment `scope="startup"` metric.
    // Use `libfabric` so this cluster startup fallback test stays deterministic even on hosts
    // where `libibverbs.so.1` IS installed (`VerbsBackend` missing-`libibverbs` NoDevice fallback
    // is covered in `curvine-rdma-verbs` unit tests).
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| {
            conf.worker.rdma.enabled = true;
            conf.worker.rdma.backend = "libfabric".to_string();
            conf.worker.rdma.fallback = "tcp".to_string();
        })
        .build()?;
    let _cluster = testing.start_cluster()?;

    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.replicas = 1;
    conf.client.rdma.enabled = true;
    conf.client.rdma.backend = "libfabric".to_string();
    conf.client.rdma.fallback = "tcp".to_string();

    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let payload = pattern_bytes(256 * 1024, 88);
    let path = curvine_fs_api::Path::from_str("/fault08_tcp_startup_fallback.bin")?;

    let payload_c = payload.clone();
    let path_c = path.clone();
    rt.block_on(async move {
        use curvine_fs_api::{Reader, Writer};
        let mut w = fs.create(&path_c, true).await?;
        w.write(&payload_c).await?;
        w.complete().await?;

        let mut r = fs.open(&path_c).await?;
        let mut got = vec![0u8; payload_c.len()];
        let n = r.read_full(&mut got).await?;
        assert_eq!(n, payload_c.len());
        assert_eq!(got, payload_c);
        r.complete().await?;
        Ok::<(), FsError>(())
    })?;

    let after_startup_fb = RdmaMetrics::global()
        .fallback_tcp_total
        .with_label_values(&["startup", "libfabric_unavailable"])
        .get();
    assert!(
        after_startup_fb > before_startup_fb,
        "expected startup fallback counter increment (before={before_startup_fb}, after={after_startup_fb})"
    );
    let _ = Metrics::text_output()?;
    Ok(())
}
