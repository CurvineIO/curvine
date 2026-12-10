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
use tokio::sync::Semaphore;

use crate::transfer::{ClusterMetadataCache, TransferService, TransferStoreBackend};

pub struct TransferRouterHandler {
    ready: Arc<AtomicBool>,
    store_backend: &'static str,
    service: TransferService<TransferStoreBackend>,
    cluster_cache: ClusterMetadataCache,
    /// Lets one readiness check run at a time; see `readyz`.
    readiness_slot: Arc<Semaphore>,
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
            readiness_slot: Arc::new(Semaphore::new(1)),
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
    readiness_slot: Arc<Semaphore>,
) -> (StatusCode, String) {
    if !ready.load(Ordering::Relaxed) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "not ready: starting\n".to_string(),
        );
    }

    // Both checks are synchronous and the store check can wait behind dispatch
    // traffic for seconds, so they must not park one of the web runtime's
    // workers, which would starve `/healthz` and the REST handlers. They must
    // not wait for the runtime's blocking pool either: the REST handlers run
    // their store calls there, and a probe queued behind a pool full of slow
    // ones times out. Run them on a thread of their own, one probe at a time,
    // so probes that pile up behind a slow store cannot pile up threads.
    let Ok(slot) = readiness_slot.acquire_owned().await else {
        // Unreachable: the semaphore is never closed.
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "not ready: readiness check failed\n".to_string(),
        );
    };
    let run_checks = move || {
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
    };
    let (answer, checks) = tokio::sync::oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("transfer-readyz".to_string())
        .spawn(move || {
            let _slot = slot;
            let _ = answer.send(run_checks());
        });
    if let Err(err) = spawned {
        warn!("transfer readiness check thread failed to start: {err}");
    }

    // The sender is dropped without an answer when the thread did not start
    // or the checks panicked.
    match checks.await {
        Ok(Ok(())) => (StatusCode::OK, "ok\n".to_string()),
        Ok(Err(message)) => (StatusCode::SERVICE_UNAVAILABLE, message),
        Err(err) => {
            warn!("transfer readiness check did not finish: {err}");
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
        let readiness_slot = self.readiness_slot.clone();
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
                        readiness_slot.clone(),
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
    use crate::transfer::cluster_cache::ClusterSnapshot;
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
            Arc::new(Semaphore::new(1)),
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

    /// `/readyz` must answer while slow REST store calls hold every thread of
    /// the web runtime's blocking pool. Queued behind them the probe times out
    /// and the pod drops out of the Service.
    #[test]
    fn readiness_check_does_not_wait_for_the_blocking_pool() {
        const BLOCKING_THREADS: usize = 2;
        let web_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(BLOCKING_THREADS)
            .enable_all()
            .build()
            .unwrap();
        let service = TransferService::new(Arc::new(TransferStoreBackend::Memory(
            MemoryTransferStore::new(),
        )));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let cache = ClusterMetadataCache::new(fs);
        cache.set_snapshot_for_test(ClusterSnapshot {
            updated_at: 1,
            ..Default::default()
        });

        let answer = web_rt.block_on(async {
            // Stand-ins for slow REST store calls: each parks one blocking
            // thread until its sender is dropped.
            let mut releases = Vec::new();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            for _ in 0..BLOCKING_THREADS {
                let (release, parked) = std::sync::mpsc::channel::<()>();
                let started = started_tx.clone();
                tokio::task::spawn_blocking(move || {
                    started.send(()).ok();
                    let _ = parked.recv();
                });
                releases.push(release);
            }
            for _ in 0..BLOCKING_THREADS {
                started_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("the blocking pool did not start a stand-in call");
            }

            let answer = tokio::time::timeout(
                Duration::from_secs(2),
                readyz(
                    Arc::new(AtomicBool::new(true)),
                    "memory",
                    service,
                    cache,
                    Arc::new(Semaphore::new(1)),
                ),
            )
            .await;
            drop(releases);
            answer
        });

        let (status, _) = answer.expect("readyz waited for the full blocking pool");
        assert_eq!(status, StatusCode::OK);
    }

    /// A probe the caller gave up on keeps the readiness slot until its check
    /// returns, so probes arriving behind a slow store cannot pile up threads.
    #[tokio::test]
    async fn abandoned_readiness_check_keeps_its_slot() {
        let store = MemoryTransferStore::new();
        let (release, store_started) = store.set_gate();
        let service = TransferService::new(Arc::new(TransferStoreBackend::Memory(store)));
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
        let slot = Arc::new(Semaphore::new(1));

        let probe = tokio::spawn(readyz(
            Arc::new(AtomicBool::new(true)),
            "memory",
            service,
            ClusterMetadataCache::new(fs),
            slot.clone(),
        ));
        while !store_started.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
        probe.abort();
        assert!(probe.await.unwrap_err().is_cancelled());
        assert_eq!(slot.available_permits(), 0);

        release.send(()).ok();
        let _released = tokio::time::timeout(Duration::from_secs(2), slot.acquire())
            .await
            .expect("the finished check did not release the slot")
            .unwrap();
    }
}
