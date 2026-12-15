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

use std::sync::Arc;
use std::time::Duration;

use crate::common::UfsFactory;
use curvine_client_core::file::CurvineFileSystem;
use curvine_config::{ClusterConf, TransferStoreType, DEFAULT_ENABLED_TRANSFER_KINDS};
use curvine_core_error::CommonResult;
use curvine_error::{FsError, FsResult};
use curvine_net::net::ConnState;
use curvine_net::net::NetUtils;
use curvine_proto::transfer_service_server::TransferServiceServer;
use curvine_rpc::handler::HandlerService;
use curvine_rpc::server::{RpcServer, ServerConf, ServerMonitor, ServerStateListener};
use curvine_runtime::common::Logger;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_web::server::{WebHandlerService, WebServer};
use log::info;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::transfer::grpc_handler::TransferRequestTracker;
use crate::transfer::{
    AsyncPostgresWorker, ClusterMetadataCache, MemoryTransferStore, MysqlTransferStore,
    SqliteTransferStore, TransferGrpcHandler, TransferHandler, TransferMetrics, TransferPlanner,
    TransferRouterHandler, TransferScheduler, TransferService, TransferStore, TransferStoreBackend,
};

const MIN_SNAPSHOT_REFRESH: Duration = Duration::from_secs(1);
const MAX_SNAPSHOT_REFRESH: Duration = Duration::from_secs(10);

fn snapshot_refresh_interval(mount_ttl: Duration, max_staleness: Duration) -> Duration {
    mount_ttl
        .clamp(MIN_SNAPSHOT_REFRESH, MAX_SNAPSHOT_REFRESH)
        .min(max_staleness / 2)
}

fn require_spec_schema(backend: &str, versions: Option<(u64, u64)>) -> FsResult<()> {
    match versions {
        Some((current, minimum)) if current >= minimum => Ok(()),
        Some((current, minimum)) => Err(FsError::common(format!(
            "transfer.enabled_kinds requires {backend} transfer schema v{minimum} or later; found v{current}"
        ))),
        None => Err(FsError::common(format!(
            "transfer.enabled_kinds requires a versioned store to enable non-legacy kinds; {backend} has no schema version"
        ))),
    }
}

#[derive(Clone)]
pub struct TransferRpcService {
    service: TransferService<TransferStoreBackend>,
    ready: Arc<AtomicBool>,
    store_backend: &'static str,
    cluster_cache: ClusterMetadataCache,
}

impl TransferRpcService {
    fn new(
        service: TransferService<TransferStoreBackend>,
        ready: Arc<AtomicBool>,
        store_backend: &'static str,
        cluster_cache: ClusterMetadataCache,
    ) -> Self {
        Self {
            service,
            ready,
            store_backend,
            cluster_cache,
        }
    }
}

impl HandlerService for TransferRpcService {
    type Item = TransferHandler<TransferStoreBackend>;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        TransferHandler::new(self.service.clone())
    }
}

impl WebHandlerService for TransferRpcService {
    type Item = TransferRouterHandler;

    fn get_handler(&self) -> Self::Item {
        TransferRouterHandler::new(
            self.ready.clone(),
            self.store_backend,
            self.service.clone(),
            self.cluster_cache.clone(),
        )
    }
}

pub struct TransferServer {
    rpc_rt: Arc<Runtime>,
    rpc_conf: ServerConf,
    rpc_service: TransferRpcService,
    web_server: WebServer<TransferRpcService>,
    cluster_cache: ClusterMetadataCache,
    scheduler: TransferScheduler<TransferStoreBackend>,
    ready: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
}

impl TransferServer {
    pub fn with_conf(conf: ClusterConf) -> CommonResult<Self> {
        if conf.transfer.is_embedded() {
            return Err(FsError::common(
                "standalone transfer requires transfer.mode=standalone with transfer.endpoints; embedded transfer runs inside the master",
            )
            .into());
        }
        if conf.transfer.enable_batch_load
            && conf.transfer.effective_store_type() != TransferStoreType::Postgres
        {
            return Err(FsError::common("batch Load requires a PostgreSQL transfer store").into());
        }
        let enabled_kinds = conf.transfer.parsed_enabled_kinds()?;
        Logger::init(conf.transfer.log.clone());
        let _ = TransferMetrics::get()?;
        info!("allocator: {}", curvine_alloc::allocator_type_name());
        info!("git version: {}", curvine_sys::version::git_info().commit);

        let store = Arc::new(match conf.transfer.effective_store_type() {
            TransferStoreType::Auto => unreachable!("resolved transfer store type cannot be auto"),
            TransferStoreType::Memory => TransferStoreBackend::Memory(MemoryTransferStore::new()),
            TransferStoreType::Sqlite => TransferStoreBackend::Sqlite(SqliteTransferStore::open(
                conf.transfer.sqlite_store_path(),
            )?),
            TransferStoreType::Mysql => TransferStoreBackend::Mysql(MysqlTransferStore::open(
                conf.transfer.mysql_store_url(),
            )?),
            TransferStoreType::Postgres => TransferStoreBackend::Postgres(
                AsyncPostgresWorker::open(conf.transfer.postgres_store_url())?,
            ),
        });
        let drain_batch_load = match store.load_batches() {
            Some(batches) => batches.configure(conf.transfer.enable_batch_load)?,
            None => false,
        };
        if conf.transfer.instance_id == "curvine:batch-load" {
            return Err(FsError::common("reserved transfer instance ID").into());
        }
        let store_backend = store.backend_label();
        if enabled_kinds
            .iter()
            .any(|kind| !DEFAULT_ENABLED_TRANSFER_KINDS.contains(kind))
        {
            require_spec_schema(store_backend, store.spec_schema_versions()?)?;
        }
        let rt = Arc::new(conf.transfer_server_conf().create_runtime());
        let stop = Arc::new(AtomicBool::new(false));
        let report_endpoints = if conf.transfer.endpoints.is_empty() {
            vec![format!(
                "{}:{}",
                conf.transfer.hostname, conf.transfer.rpc_port
            )]
        } else {
            conf.transfer.endpoints.clone()
        };
        info!(
            "configured curvine-transfer store_backend={} rpc_addr={}:{} web_addr={}:{} report_endpoints={:?} max_running={} max_tasks={} task_stale_timeout_ms={}",
            store_backend,
            conf.transfer.hostname,
            conf.transfer.rpc_port,
            conf.transfer.hostname,
            conf.transfer.web_port,
            report_endpoints,
            conf.transfer.max_running_transfers,
            conf.transfer.max_tasks_per_transfer,
            conf.transfer.task_stale_timeout.as_millis(),
        );
        let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone())?;
        // The refresh loop's RPC futures run on its client's runtime. Keep that
        // client on a runtime of its own so dispatch parking the shared workers
        // cannot freeze the snapshot the readiness probe reads.
        let refresh_rt = Arc::new(Runtime::new(
            format!("{}-transfer-refresh", conf.cluster_id),
            1,
            1,
        ));
        let refresh_fs = CurvineFileSystem::with_rt(conf.clone(), refresh_rt)?;
        let factory = Arc::new(UfsFactory::with_rt(&conf.client, rt.clone()));
        let cache = ClusterMetadataCache::with_refresh_fs(
            fs.clone(),
            refresh_fs,
            conf.transfer.cluster_snapshot_max_staleness,
            conf.transfer.allow_submit_with_stale_snapshot,
        );
        let snapshot_refresh = snapshot_refresh_interval(
            Duration::from_millis(conf.client.mount_update_ttl_ms),
            conf.transfer.cluster_snapshot_max_staleness,
        );
        cache
            .clone()
            .start_refresh_loop(snapshot_refresh, stop.clone());
        let owner = if conf.transfer.instance_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            conf.transfer.instance_id.clone()
        };
        let planner = TransferPlanner::new(
            fs,
            factory.clone(),
            cache.clone(),
            conf.client.clone(),
            conf.transfer.max_tasks_per_transfer,
            conf.transfer.ufs_max_concurrency_per_endpoint,
            curvine_config::LoadTransferDefaults::from_job(&conf.job),
        );
        let planners = planner.registry();
        let scheduler = TransferScheduler::new(
            store.clone(),
            planner,
            cache.clone(),
            factory,
            owner,
            report_endpoints,
            conf.transfer.clone(),
        )
        .with_batch_drain(drain_batch_load);

        let ready = Arc::new(AtomicBool::new(false));
        let service = TransferRpcService::new(
            TransferService::with_cache_and_report_queue(
                store,
                cache.clone(),
                conf.transfer.task_stale_timeout,
                conf.transfer.task_report_queue_size(),
                conf.transfer.worker_threads,
            )?
            .with_batch_load(
                conf.transfer.enable_batch_load,
                conf.transfer.batch_size,
                conf.transfer.max_tasks_per_transfer,
            )
            .with_enabled_kinds(enabled_kinds)
            .with_planner_registry(planners),
            ready.clone(),
            store_backend,
            cache.clone(),
        );
        let rpc_conf = conf.transfer_server_conf();
        // The REST and readiness handlers call the synchronous transfer store,
        // which parks the calling thread until the store answers. When the web
        // server shared the RPC runtime, those calls could occupy every worker
        // and `/healthz` was not polled for tens of seconds while dispatch ran
        // (a 3s liveness probe then killed the pod mid-transfer). Give the web
        // server its own runtime, as the master already does for its web server
        // and as the embedded transfer does for its scheduler runtime.
        let web_server = WebServer::new(conf.transfer_web_conf(), service.clone());
        Ok(Self {
            rpc_rt: rt,
            rpc_conf,
            rpc_service: service,
            web_server,
            cluster_cache: cache,
            scheduler,
            ready,
            stop,
        })
    }

    pub async fn start(self) -> CommonResult<ServerStateListener> {
        let ready = self.ready.clone();
        let shutdown = self.stop.clone();
        let web_name = self.web_server.server_name().to_string();
        let bind_addr = self.web_server.resolve_bind_addr();
        let mut web_status = self.web_server.start();
        if let Err(err) =
            WebServer::<TransferRpcService>::wait_bind(&mut web_status, &web_name, &bind_addr).await
        {
            shutdown.store(true, Ordering::Relaxed);
            return Err(err);
        }

        let result = async {
            self.cluster_cache.refresh().await?;
            let hostname = std::env::var("ORPC_BIND_HOSTNAME")
                .unwrap_or_else(|_| self.rpc_conf.hostname.clone());
            let port = self.rpc_conf.grpc.control_port(self.rpc_conf.port)?;
            let address = format!("{}:{}", hostname, port);
            let listener = match NetUtils::take_held_listener(port) {
                Some(listener) => {
                    listener.set_nonblocking(true)?;
                    tokio::net::TcpListener::from_std(listener)?
                }
                None => tokio::net::TcpListener::bind(&address).await?,
            };
            let monitor = Arc::new(ServerMonitor::new());
            let rpc_status = monitor.new_listener();
            let task_monitor = monitor.clone();
            let stop = self.stop.clone();
            let task_ready = self.ready.clone();
            let tracker = TransferRequestTracker::default();
            let handler = TransferGrpcHandler::with_tracker(
                self.rpc_service.service.clone(),
                tracker.clone(),
            );
            let (health, health_service) = curvine_rpc::grpc::health_reporter();
            health
                .set_serving::<TransferServiceServer<TransferGrpcHandler<TransferStoreBackend>>>()
                .await;
            let tls = self.rpc_conf.grpc.server_tls()?;
            let reflection = if self.rpc_conf.grpc.enable_reflection {
                Some(
                    curvine_rpc::grpc::reflection::server::Builder::configure()
                        .register_encoded_file_descriptor_set(curvine_proto::FILE_DESCRIPTOR_SET)
                        .with_service_name("proto.TransferService")
                        .build_v1alpha()?,
                )
            } else {
                None
            };
            let transport = curvine_rpc::grpc::TransportConfig::default();
            let mut grpc_server = transport.server(tls.as_ref())?;
            let legacy = if self.rpc_conf.grpc.dual_port_offset.is_some() {
                Some(
                    RpcServer::with_rt(
                        self.rpc_rt.clone(),
                        self.rpc_conf.clone(),
                        self.rpc_service.clone(),
                    )
                    .start_companion(self.rpc_conf.grpc.legacy_tunnel_port)
                    .await?,
                )
            } else {
                None
            };
            let serve_rt = self.rpc_rt.clone();
            let scheduler_rt = self.rpc_rt.clone();
            let scheduler = self.scheduler;
            let scheduler_stop = self.stop.clone();
            serve_then_schedule(
                &monitor,
                &ready,
                move || {
                    serve_rt.spawn(async move {
                        let shutdown_tracker = tracker.clone();
                        let shutdown_ready = task_ready.clone();
                        let shutdown_stop = stop.clone();
                        let shutdown_monitor = task_monitor.clone();
                        let incoming = futures::stream::unfold(
                            (listener, transport),
                            |(listener, transport)| async move {
                                let accepted = listener.accept().await.and_then(|(stream, _)| {
                                    transport.configure_socket(&stream)?;
                                    Ok(stream)
                                });
                                Some((accepted, (listener, transport)))
                            },
                        );
                        let service = TransferServiceServer::new(handler)
                            .max_decoding_message_size(curvine_rpc::grpc::MAX_MESSAGE_BYTES)
                            .max_encoding_message_size(curvine_rpc::grpc::MAX_MESSAGE_BYTES);
                        let result = grpc_server
                            .add_optional_service(reflection)
                            .add_service(health_service)
                            .add_service(service)
                            .serve_with_incoming_shutdown(incoming, async move {
                                shutdown_signal().await;
                                shutdown_tracker.shutdown();
                                shutdown_ready.store(false, Ordering::Relaxed);
                                shutdown_stop.store(true, Ordering::Relaxed);
                                shutdown_monitor.advance_shutdown();
                                health
                                        .set_not_serving::<TransferServiceServer<
                                            TransferGrpcHandler<TransferStoreBackend>,
                                        >>()
                                        .await;
                            })
                            .await;
                        if let Err(error) = result {
                            log::error!("transfer gRPC server stopped: {}", error);
                        }
                        task_ready.store(false, Ordering::Relaxed);
                        task_monitor.advance_shutdown();
                        stop.store(true, Ordering::Relaxed);
                        tracker.shutdown();
                        tracker.wait_drained().await;
                        if let Some(legacy) = legacy {
                            if let Err(error) = legacy.stop().await {
                                log::error!("transfer ORPC shutdown: {error}");
                            }
                        }
                        task_monitor.advance_stop();
                    });
                },
                move || {
                    scheduler.start(scheduler_rt, scheduler_stop);
                },
            );
            info!("Starting curvine-transfer gRPC server on {}", address);
            Ok(rpc_status)
        }
        .await;

        if result.is_err() {
            shutdown.store(true, Ordering::Relaxed);
        }
        result
    }

    pub fn block_on_start(self) -> CommonResult<()> {
        let rt = self.rpc_rt.clone();
        rt.block_on(async move {
            let mut status = self.start().await?;
            if let Err(err) = status.wait_stop().await {
                log::warn!("curvine-transfer wait stop failed: {}", err);
            }
            Ok(())
        })
    }
}

async fn shutdown_signal() {
    #[cfg(target_os = "linux")]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = terminate.recv() => {},
                }
            }
            Err(error) => {
                log::error!("failed to register SIGTERM handler: {}", error);
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = tokio::signal::ctrl_c().await;
}

/// Marks the bound listener running, publishes readiness, spawns the serve
/// task and only then starts the scheduler. A scheduler that starts first can
/// park every runtime worker on its first tick (recovering a whole-job cancel,
/// dispatching a million tasks) before the serve task is polled, which left
/// the pod unreachable for minutes.
///
/// `scheduler_starts_after_rpc_bind_and_ready` pins this order here rather
/// than through `TransferServer::start`: that needs a live master for the
/// snapshot refresh, and against a small fixture the old order passes as well,
/// because the failure needs a first tick heavy enough to starve the runtime.
fn serve_then_schedule(
    monitor: &ServerMonitor,
    ready: &AtomicBool,
    spawn_serve: impl FnOnce(),
    start_scheduler: impl FnOnce(),
) {
    monitor.advance_running();
    ready.store(true, Ordering::Relaxed);
    spawn_serve();
    start_scheduler();
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_config::TransferMode;

    #[test]
    fn startup_rejects_unimplemented_transfer_kind() {
        let mut conf = ClusterConf::default();
        // A standalone deployment parses the kind allowlist before it opens a
        // store; the embedded mode rejects the configuration earlier, for a
        // different reason.
        conf.transfer.mode = Some(TransferMode::Standalone);
        conf.transfer.endpoints = vec!["transfer-01:9010".to_string()];
        conf.transfer.enabled_kinds = vec!["unimplemented".into()];
        let err = TransferServer::with_conf(conf)
            .err()
            .expect("must fail before opening the store");
        assert!(err.to_string().contains("Unsupported transfer kind"));
    }

    #[tokio::test]
    async fn scheduler_starts_after_rpc_bind_and_ready() {
        use curvine_rpc::server::ServerState;

        // The listener is bound before the ordering helper runs, as in
        // `TransferServer::start`.
        let _listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let monitor = ServerMonitor::new();
        let ctl = monitor.read_ctl();
        let ready = AtomicBool::new(false);

        let served = std::cell::Cell::new(false);
        let mut seen_at_scheduler_start = None;
        serve_then_schedule(
            &monitor,
            &ready,
            || served.set(true),
            || {
                seen_at_scheduler_start = Some((
                    ctl.state::<ServerState>(),
                    ready.load(Ordering::Relaxed),
                    served.get(),
                ));
            },
        );

        // Running and ready are only reached after the listener is bound, and
        // the serve task is spawned before the scheduler starts.
        assert_eq!(
            seen_at_scheduler_start,
            Some((ServerState::Running, true, true))
        );
    }

    #[test]
    fn non_legacy_kind_requires_spec_schema() {
        let err = require_spec_schema("sqlite", Some((2, 3))).unwrap_err();
        assert!(err.to_string().contains("found v2"));
        require_spec_schema("sqlite", Some((3, 3))).unwrap();
        assert!(require_spec_schema("postgres", Some((1, 3))).is_err());
        require_spec_schema("postgres", Some((3, 3))).unwrap();
        assert!(require_spec_schema("mysql", Some((4, 5))).is_err());
        require_spec_schema("mysql", Some((5, 5))).unwrap();
        require_spec_schema("mysql", Some((6, 5))).unwrap();
        assert!(require_spec_schema("memory", None).is_err());
    }

    #[test]
    fn snapshot_refresh_keeps_default_cadence() {
        assert_eq!(
            snapshot_refresh_interval(Duration::from_secs(60), Duration::from_secs(60)),
            Duration::from_secs(10)
        );
        assert_eq!(
            snapshot_refresh_interval(Duration::from_secs(10), Duration::from_secs(60)),
            Duration::from_secs(10)
        );
    }

    #[test]
    fn snapshot_refresh_is_capped_by_staleness_budget() {
        // The staleness bound must win even when staleness / 2 is below the
        // refresh floor, otherwise snapshots age past the freshness limit.
        assert_eq!(
            snapshot_refresh_interval(Duration::from_secs(60), Duration::from_secs(1)),
            Duration::from_millis(500)
        );
        assert_eq!(
            snapshot_refresh_interval(Duration::from_millis(100), Duration::from_millis(500)),
            Duration::from_millis(250)
        );
    }

    #[test]
    fn snapshot_refresh_is_bounded_by_floor_and_ceiling() {
        assert_eq!(
            snapshot_refresh_interval(Duration::from_millis(1), Duration::from_secs(60)),
            Duration::from_secs(1)
        );
        assert_eq!(
            snapshot_refresh_interval(Duration::from_secs(600), Duration::from_secs(300)),
            Duration::from_secs(10)
        );
    }
}
