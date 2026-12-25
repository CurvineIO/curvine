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
use curvine_rpc::handler::HandlerService;
use curvine_rpc::server::{RpcServer, ServerStateListener};
use curvine_runtime::common::Logger;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_web::server::{WebHandlerService, WebServer};
use log::info;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::transfer::{
    AsyncPostgresWorker, ClusterMetadataCache, MemoryTransferStore, MysqlTransferStore,
    SqliteTransferStore, TransferHandler, TransferMetrics, TransferPlanner, TransferRouterHandler,
    TransferScheduler, TransferService, TransferStore, TransferStoreBackend,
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
    rpc_server: RpcServer<TransferRpcService>,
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
        conf.client.rdma.validate()?;
        conf.client.rdma.ensure_tcp_fallback_allowed()?;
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
        let rpc_server =
            RpcServer::with_rt(rt.clone(), conf.transfer_server_conf(), service.clone());
        // The REST and readiness handlers call the synchronous transfer store,
        // which parks the calling thread until the store answers. When the web
        // server shared the RPC runtime, those calls could occupy every worker
        // and `/healthz` was not polled for tens of seconds while dispatch ran
        // (a 3s liveness probe then killed the pod mid-transfer). Give the web
        // server its own runtime, as the master already does for its web server
        // and as the embedded transfer does for its scheduler runtime.
        let web_server = WebServer::new(conf.transfer_web_conf(), service);
        let stop_on_rpc_stop = stop.clone();
        rpc_server.add_shutdown_hook(move || {
            stop_on_rpc_stop.store(true, Ordering::Relaxed);
        });
        Ok(Self {
            rpc_server,
            web_server,
            cluster_cache: cache,
            scheduler,
            ready,
            stop,
        })
    }

    pub async fn start(self) -> CommonResult<ServerStateListener> {
        let Self {
            rpc_server,
            web_server,
            cluster_cache,
            scheduler,
            ready,
            stop,
        } = self;
        let shutdown = stop.clone();
        let web_name = web_server.server_name().to_string();
        let bind_addr = web_server.resolve_bind_addr();
        let mut web_status = web_server.start();
        if let Err(err) =
            WebServer::<TransferRpcService>::wait_bind(&mut web_status, &web_name, &bind_addr).await
        {
            shutdown.store(true, Ordering::Relaxed);
            return Err(err);
        }

        let result = async {
            cluster_cache.refresh().await?;
            let scheduler_rt = rpc_server.clone_rt();
            serve_then_schedule(rpc_server, &ready, move || {
                scheduler.start(scheduler_rt, stop);
            })
            .await
        }
        .await;

        if result.is_err() {
            shutdown.store(true, Ordering::Relaxed);
        }
        result
    }

    pub fn block_on_start(self) -> CommonResult<()> {
        let rt = self.rpc_server.clone_rt();
        rt.block_on(async move {
            let mut status = self.start().await?;
            if let Err(err) = status.wait_stop().await {
                log::warn!("curvine-transfer wait stop failed: {}", err);
            }
            Ok(())
        })
    }
}

/// Starts the RPC server and runs `start_scheduler` only once its listener is
/// bound and the service is marked ready. A scheduler that starts first can
/// park every runtime worker on its first tick (recovering a whole-job cancel,
/// dispatching a million tasks) before the bind task is polled, which left the
/// pod unreachable for minutes.
///
/// `scheduler_starts_after_rpc_bind_and_ready` pins this order here rather
/// than through `TransferServer::start`: that needs a live master for the
/// snapshot refresh, and against a small fixture the old order passes as well,
/// because the failure needs a first tick heavy enough to starve the runtime.
async fn serve_then_schedule(
    rpc_server: RpcServer<TransferRpcService>,
    ready: &AtomicBool,
    start_scheduler: impl FnOnce(),
) -> CommonResult<ServerStateListener> {
    info!("Starting curvine-transfer rpc server");
    let mut rpc_status = rpc_server.start();
    rpc_status.wait_running().await?;
    ready.store(true, Ordering::Relaxed);
    start_scheduler();
    Ok(rpc_status)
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

    #[test]
    fn standalone_transfer_rdma_fail_preflight_runs_before_sqlite_open() {
        let dir = std::env::temp_dir().join(format!(
            "curvine-transfer-rdma-preflight-{}",
            curvine_runtime::common::Utils::uuid()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("transfer.db");

        let mut conf = ClusterConf::default();
        conf.transfer.mode = Some(TransferMode::Standalone);
        conf.transfer.endpoints = vec!["transfer-01:9010".to_string()];
        conf.transfer.store_url = format!("sqlite://{}", db_path.display());
        conf.client.rdma.enabled = true;
        conf.client.rdma.fallback = "fail".to_string();

        let err = TransferServer::with_conf(conf)
            .err()
            .expect("must reject client.rdma.fallback=fail before opening sqlite store");
        assert!(err.to_string().contains("client.rdma"));
        assert!(
            !db_path.exists(),
            "sqlite store must not be created or migrated when RDMA preflight fails"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn scheduler_starts_after_rpc_bind_and_ready() {
        use curvine_net::net::NetUtils;
        use curvine_rpc::server::{ServerConf, ServerState};

        let rt = Arc::new(Runtime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
        let ready = Arc::new(AtomicBool::new(false));
        let service = TransferRpcService::new(
            TransferService::new(Arc::new(TransferStoreBackend::Memory(
                MemoryTransferStore::new(),
            ))),
            ready.clone(),
            "memory",
            ClusterMetadataCache::new(fs),
        );
        let conf = ServerConf::with_hostname("127.0.0.1", NetUtils::hold_available_port());
        let rpc_server = RpcServer::with_rt(rt, conf, service);
        let rpc_state = rpc_server.new_state_ctl();

        let mut seen_at_scheduler_start = None;
        serve_then_schedule(rpc_server, &ready, || {
            seen_at_scheduler_start = Some((
                rpc_state.state::<ServerState>(),
                ready.load(Ordering::Relaxed),
            ));
        })
        .await
        .unwrap();

        // Running is only reached after the listener is bound.
        assert_eq!(seen_at_scheduler_start, Some((ServerState::Running, true)));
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
