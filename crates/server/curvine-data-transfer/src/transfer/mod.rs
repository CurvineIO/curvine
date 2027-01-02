#[cfg(any(feature = "transfer-store-mysql", feature = "transfer-store-postgres"))]
mod sql_record;
mod task_result;

mod batch_load;
pub use batch_load::{BatchFile, BatchProbe, LoadBatchStore, BATCH_FILE_PREFIX, BATCH_RUN_PREFIX};

mod store;
pub use self::store::*;

#[cfg(test)]
#[path = "tests/store_test.rs"]
mod store_test;

mod memory_store;
pub use self::memory_store::MemoryTransferStore;

#[cfg(feature = "transfer-store-sqlite")]
mod sqlite_store;
#[cfg(feature = "transfer-store-sqlite")]
pub use self::sqlite_store::SqliteTransferStore;

#[cfg(feature = "transfer-store-mysql")]
mod mysql_store;
#[cfg(feature = "transfer-store-mysql")]
pub use self::mysql_store::MysqlTransferStore;

#[cfg(feature = "transfer-store-postgres")]
mod pg_compat;
#[cfg(feature = "transfer-store-postgres")]
mod postgres_store;
#[cfg(feature = "transfer-store-postgres")]
pub use self::postgres_store::PostgresTransferStore;

#[cfg(feature = "transfer-store-postgres")]
mod postgres_async_worker;
#[cfg(feature = "transfer-store-postgres")]
pub use self::postgres_async_worker::AsyncPostgresWorker;

mod metrics;
pub use self::metrics::TransferMetrics;

mod backend;
pub(crate) use self::backend::is_store_unavailable_error;
pub use self::backend::TransferStoreBackend;
pub(crate) use curvine_model::transfer_failure_message;

mod cluster_cache;
pub use self::cluster_cache::{ClusterMetadataCache, MountSnapshot};

mod job_snapshot;
pub use self::job_snapshot::job_mount_snapshot;

mod planner_registry;
pub use self::planner_registry::PlannerRegistry;

mod planner;
pub use self::planner::{
    LoadExportPlanner, PlannedTransfer, PlannerContext, PlanningProgress, PlanningProgressSink,
    TaskDispatchContext, TaskPayloadBuilder, TransferPlanner, TransferPlannerPlugin,
};

mod resync_planner;
pub use self::resync_planner::ResyncPlanner;

#[cfg(test)]
#[path = "tests/planner_routing_test.rs"]
mod planner_routing_test;

#[cfg(test)]
#[path = "tests/planner_test.rs"]
mod planner_test;

#[cfg(test)]
#[path = "tests/planner_walk_test.rs"]
mod planner_walk_test;

mod service;
pub use self::service::{
    progress_to_proto, task_summary_to_proto, TransferService, TransferTaskFilter,
};

#[cfg(test)]
#[path = "tests/service_test.rs"]
mod service_test;

#[cfg(test)]
#[path = "tests/task_result_test.rs"]
mod task_result_test;

mod scheduler;
pub use self::scheduler::TransferScheduler;

mod handler;
pub use self::handler::TransferHandler;

mod grpc_handler;
pub use self::grpc_handler::TransferGrpcHandler;

mod embedded;
pub use self::embedded::EmbeddedTransfer;

#[cfg(feature = "transfer-web")]
mod rest;
#[cfg(feature = "transfer-web")]
mod router_handler;
#[cfg(feature = "transfer-web")]
pub use self::router_handler::TransferRouterHandler;

#[cfg(feature = "transfer-server")]
mod transfer_server;
#[cfg(feature = "transfer-server")]
pub use self::transfer_server::TransferServer;

pub(crate) fn apply_task_report_progress(
    summary: &mut curvine_model::TransferProgress,
    previous: &curvine_model::TransferProgress,
    current: &curvine_model::TransferProgress,
    now_ms: i64,
) {
    summary.loaded_size = summary
        .loaded_size
        .saturating_sub(previous.loaded_size)
        .saturating_add(current.loaded_size)
        .max(0);
    // The plan persists the total up front. Only fall back to reported totals
    // when an older plan had no planned byte total, so task reports do not
    // double-count it.
    if summary.total_size == 0 {
        summary.total_size = current.total_size.max(0);
    }
    summary.update_time = now_ms;
    summary.message = current.message.clone();
}

#[cfg(test)]
#[path = "tests/progress_test.rs"]
mod progress_test;
