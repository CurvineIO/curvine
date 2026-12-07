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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use curvine_metrics::Metrics;
use curvine_web::router::RouterHandler;
use log::warn;

use crate::transfer::{ClusterMetadataCache, TransferService, TransferStoreBackend};

pub struct TransferRouterHandler {
    ready: Arc<AtomicBool>,
    store_backend: &'static str,
    service: TransferService<TransferStoreBackend>,
    cluster_cache: ClusterMetadataCache,
}

impl TransferRouterHandler {
    pub fn new(
        ready: Arc<AtomicBool>,
        store_backend: &'static str,
        service: TransferService<TransferStoreBackend>,
        cluster_cache: ClusterMetadataCache,
    ) -> Self {
        Self {
            ready,
            store_backend,
            service,
            cluster_cache,
        }
    }
}

async fn metrics() -> String {
    Metrics::text_output().unwrap_or_else(|err| {
        warn!("failed to encode transfer metrics: {}", err);
        "metrics unavailable\n".to_string()
    })
}

async fn healthz() -> &'static str {
    "ok\n"
}

async fn readyz(
    ready: Arc<AtomicBool>,
    store_backend: &'static str,
    service: TransferService<TransferStoreBackend>,
    cluster_cache: ClusterMetadataCache,
) -> (StatusCode, String) {
    if !ready.load(Ordering::Relaxed) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "not ready: starting\n".to_string(),
        );
    }

    // Both checks are synchronous and the store check can wait behind dispatch
    // traffic for seconds. Run them on the blocking pool so a readiness probe
    // never parks one of the web runtime's workers, which would starve
    // `/healthz` and the REST handlers.
    let checks = tokio::task::spawn_blocking(move || {
        if let Err(err) = service.check_store_available() {
            warn!(
                "transfer readiness check failed for {store_backend} store: {}",
                err
            );
            return Err(format!(
                "not ready: {store_backend} transfer metadata store is unavailable\n"
            ));
        }

        if let Err(err) = cluster_cache.check_ready() {
            warn!(
                "transfer readiness check failed for cluster metadata: {}",
                err
            );
            return Err(format!("not ready: {err}\n"));
        }

        Ok(())
    })
    .await;

    match checks {
        Ok(Ok(())) => (StatusCode::OK, "ok\n".to_string()),
        Ok(Err(message)) => (StatusCode::SERVICE_UNAVAILABLE, message),
        Err(err) => {
            warn!("transfer readiness check task failed: {err}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "not ready: readiness check failed\n".to_string(),
            )
        }
    }
}

impl RouterHandler for TransferRouterHandler {
    fn router(&self) -> Router {
        let ready = self.ready.clone();
        let store_backend = self.store_backend;
        let service = self.service.clone();
        let rest_service = self.service.clone();
        let cluster_cache = self.cluster_cache.clone();
        Router::new()
            .route("/healthz", get(healthz))
            .route(
                "/readyz",
                get(move || {
                    readyz(
                        ready.clone(),
                        store_backend,
                        service.clone(),
                        cluster_cache.clone(),
                    )
                }),
            )
            .route("/metrics", get(metrics))
            .merge(super::rest::router(rest_service))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transfer::MemoryTransferStore;
    use curvine_client_core::file::CurvineFileSystem;
    use curvine_config::ClusterConf;
    use curvine_runtime::runtime::AsyncRuntime;
    use std::time::Duration;

    /// The readiness check calls the synchronous store. It must not park the
    /// web runtime worker that serves `/healthz`: with a single worker, a
    /// synchronous store check freezes every endpoint until it returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn readiness_check_does_not_block_healthz() {
        let store = MemoryTransferStore::new();
        let (release, store_started) = store.set_gate();
        let service = TransferService::new(Arc::new(TransferStoreBackend::Memory(store)));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);

        let probe = tokio::spawn(readyz(
            Arc::new(AtomicBool::new(true)),
            "memory",
            service,
            cache,
        ));
        while !store_started.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }

        // `/healthz` must be a runtime task too: the test future runs on the
        // block_on thread, which stays free even when a worker is parked. Wait
        // on a process channel: a tokio timer cannot fire while the only
        // runtime worker is blocked, so a regression would hang instead of
        // failing.
        let (ran_tx, ran_rx) = std::sync::mpsc::sync_channel(1);
        let health = tokio::spawn(async move {
            let body = healthz().await;
            ran_tx.send(()).ok();
            body
        });
        assert!(
            ran_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            "healthz did not run while the readiness check blocked the runtime"
        );
        assert_eq!(health.await.unwrap(), "ok\n");

        release.send(()).ok();
        // The probe still reports the missing cluster snapshot afterwards.
        let (status, _) = probe.await.unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
}
