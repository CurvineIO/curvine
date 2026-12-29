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

use crate::concurrency::ControllerSnapshot;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_metrics::{Counter, CounterVec, Gauge, GaugeVec, HistogramVec, Metrics as m};
use once_cell::sync::OnceCell;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Mutex;
use std::time::Instant;

static TRANSFER_METRICS: OnceCell<TransferMetrics> = OnceCell::new();

const STORE_LATENCY_BUCKETS_US: &[f64] = &[
    100.0,
    500.0,
    1_000.0,
    5_000.0,
    10_000.0,
    50_000.0,
    100_000.0,
    500_000.0,
    1_000_000.0,
];

pub struct TransferMetrics {
    submit_total: CounterVec,
    report_total: CounterVec,
    report_queue_len: Gauge,
    report_queue_len_by_lane: GaugeVec,
    active_jobs: Gauge,
    executing_jobs: Gauge,
    pending_jobs: Gauge,
    cleanup_purged_total: Counter,
    acquire_total: CounterVec,
    planning_total: CounterVec,
    dispatch_total: CounterVec,
    lease_renew_total: CounterVec,
    stale_retry_total: CounterVec,
    probe_deferral_total: CounterVec,
    terminal_total: CounterVec,
    store_operation_duration_us: HistogramVec,
    #[cfg(feature = "transfer-store-postgres")]
    postgres_gate_acquire_duration_us: HistogramVec,
    store_operation_total: CounterVec,
    store_unavailable: GaugeVec,
    store_unavailable_total: CounterVec,
    store_unavailable_duration_us_total: CounterVec,
    store_unavailable_since: Mutex<HashMap<String, Instant>>,
    metadata_operation_duration_us: HistogramVec,
    metadata_operation_total: CounterVec,
    cluster_snapshot_version: Gauge,
    cluster_snapshot_staleness_ms: Gauge,
    cluster_snapshot_live_workers: Gauge,
    cluster_snapshot_capable_workers: Gauge,
    cluster_snapshot_refresh_total: CounterVec,
    cluster_snapshot_refresh_duration_us: HistogramVec,
    concurrency_bytes: GaugeVec,
    concurrency_streams: GaugeVec,
    concurrency_goodput: Gauge,
    concurrency_workers: Gauge,
    concurrency_state: GaugeVec,
    concurrency_windows_total: CounterVec,
    concurrency_congestion_total: CounterVec,
    /// Totals already published, to turn the controller's totals into counter
    /// increments.
    concurrency_published: Mutex<ControllerSnapshot>,
}

impl TransferMetrics {
    pub fn get() -> FsResult<&'static Self> {
        TRANSFER_METRICS.get_or_try_init(Self::new)
    }

    fn new() -> FsResult<Self> {
        let metrics = Self {
            submit_total: m::new_counter_vec(
                "transfer_submit_total",
                "Transfer submit requests by kind and result",
                &["kind", "result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            report_total: m::new_counter_vec(
                "transfer_task_report_total",
                "Transfer task report requests by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            report_queue_len: m::new_gauge(
                "transfer_task_report_queue_len",
                "Current transfer task report queue length",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            report_queue_len_by_lane: m::new_gauge_vec(
                "transfer_task_report_queue_len_by_lane",
                "Current transfer task report queue length by lane",
                &["lane"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            active_jobs: m::new_gauge(
                "transfer_active_jobs",
                "Current non-terminal transfer jobs in TransferStore",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            executing_jobs: m::new_gauge(
                "transfer_executing_jobs",
                "Current transfer jobs being planned, dispatched, running, or canceling",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            pending_jobs: m::new_gauge(
                "transfer_pending_jobs",
                "Current pending transfer jobs waiting in TransferStore backlog",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cleanup_purged_total: m::new_counter(
                "transfer_cleanup_purged_total",
                "Total terminal transfer jobs purged by cleanup",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            acquire_total: m::new_counter_vec(
                "transfer_acquire_total",
                "Transfer scheduler acquire attempts by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            planning_total: m::new_counter_vec(
                "transfer_planning_total",
                "Transfer planning results by kind and result",
                &["kind", "result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            dispatch_total: m::new_counter_vec(
                "transfer_dispatch_total",
                "Transfer task dispatch results by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            lease_renew_total: m::new_counter_vec(
                "transfer_lease_renew_total",
                "Transfer lease renew attempts by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            stale_retry_total: m::new_counter_vec(
                "transfer_stale_retry_total",
                "Transfer stale task retry decisions by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            probe_deferral_total: m::new_counter_vec(
                "transfer_probe_deferral_total",
                "Transfer stale task probe deferral decisions by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            terminal_total: m::new_counter_vec(
                "transfer_terminal_total",
                "Transfer terminal state transitions by state and reason",
                &["state", "reason"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_operation_duration_us: m::new_histogram_vec_with_buckets(
                "transfer_store_operation_duration_us",
                "TransferStore operation latency in microseconds",
                &["backend", "operation", "result"],
                STORE_LATENCY_BUCKETS_US,
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            #[cfg(feature = "transfer-store-postgres")]
            postgres_gate_acquire_duration_us: m::new_histogram_vec_with_buckets(
                "transfer_postgres_gate_acquire_duration_us",
                "PostgreSQL round-trip time to acquire the shared transfer gate successfully, in microseconds",
                &["operation"],
                STORE_LATENCY_BUCKETS_US,
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_operation_total: m::new_counter_vec(
                "transfer_store_operation_total",
                "TransferStore operations by backend, operation, and result",
                &["backend", "operation", "result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_unavailable: m::new_gauge_vec(
                "transfer_store_unavailable",
                "Whether TransferStore backend is currently unavailable",
                &["backend"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_unavailable_total: m::new_counter_vec(
                "transfer_store_unavailable_total",
                "TransferStore unavailable events by backend and operation",
                &["backend", "operation"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_unavailable_duration_us_total: m::new_counter_vec(
                "transfer_store_unavailable_duration_us_total",
                "Total observed TransferStore unavailable duration in microseconds",
                &["backend"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            store_unavailable_since: Mutex::new(HashMap::new()),
            metadata_operation_duration_us: m::new_histogram_vec_with_buckets(
                "transfer_metadata_operation_duration_us",
                "Transfer planning metadata operation latency in microseconds",
                &["source", "operation", "result"],
                &[
                    100.0,
                    500.0,
                    1_000.0,
                    5_000.0,
                    10_000.0,
                    50_000.0,
                    100_000.0,
                    500_000.0,
                    1_000_000.0,
                    5_000_000.0,
                ],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            metadata_operation_total: m::new_counter_vec(
                "transfer_metadata_operation_total",
                "Transfer planning metadata operations by source, operation, and result",
                &["source", "operation", "result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_version: m::new_gauge(
                "transfer_cluster_snapshot_version",
                "Current Transfer cluster metadata snapshot version",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_staleness_ms: m::new_gauge(
                "transfer_cluster_snapshot_staleness_ms",
                "Current Transfer cluster metadata snapshot staleness in milliseconds",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_live_workers: m::new_gauge(
                "transfer_cluster_snapshot_live_workers",
                "Current live workers in the Transfer cluster snapshot",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_capable_workers: m::new_gauge(
                "transfer_cluster_snapshot_capable_workers",
                "Current live workers with Transfer capabilities in the Transfer cluster snapshot",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_refresh_total: m::new_counter_vec(
                "transfer_cluster_snapshot_refresh_total",
                "Transfer cluster metadata snapshot refresh attempts by result",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            cluster_snapshot_refresh_duration_us: m::new_histogram_vec_with_buckets(
                "transfer_cluster_snapshot_refresh_duration_us",
                "Transfer cluster metadata snapshot refresh latency in microseconds",
                &["result"],
                &[
                    100.0,
                    500.0,
                    1_000.0,
                    5_000.0,
                    10_000.0,
                    50_000.0,
                    100_000.0,
                    500_000.0,
                    1_000_000.0,
                    5_000_000.0,
                ],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_bytes: m::new_gauge_vec(
                "transfer_concurrency_bytes",
                "Cluster-wide in-flight byte budget: target, granted to workers, in flight (used), in flight above the workers' quotas (overshoot), queued on workers, and the dispatch horizon",
                &["kind"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_streams: m::new_gauge_vec(
                "transfer_concurrency_streams",
                "Cluster-wide in-flight UFS requests (used) and the connection cap in force (cap, -1 when unlimited)",
                &["kind"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_goodput: m::new_gauge(
                "transfer_concurrency_goodput_bytes_per_sec",
                "Cluster goodput of the last probe window",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_workers: m::new_gauge(
                "transfer_concurrency_workers",
                "Workers syncing with the cluster-wide budget",
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_state: m::new_gauge_vec(
                "transfer_concurrency_state",
                "1 when the named condition holds: a probe phase, paused, or conflict (another transfer service is running)",
                &["state"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_windows_total: m::new_counter_vec(
                "transfer_concurrency_windows_total",
                "Probe windows by outcome: evaluated, or dropped as warmup, idle or app_limited",
                &["result"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_congestion_total: m::new_counter_vec(
                "transfer_concurrency_congestion_total",
                "Retried UFS requests reported by workers (retried_requests) and budget cuts they caused (cuts)",
                &["kind"],
            )
            .map_err(|err| FsError::common(err.to_string()))?,
            concurrency_published: Mutex::new(ControllerSnapshot::default()),
        };
        for backend in ["memory", "sqlite", "mysql", "postgres"] {
            metrics
                .store_unavailable
                .with_label_values(&[backend])
                .set(0);
            metrics
                .store_unavailable_duration_us_total
                .with_label_values(&[backend])
                .inc_by(0);
        }
        Ok(metrics)
    }

    pub fn inc_submit(&self, kind: &str, result: &str) {
        self.submit_total.with_label_values(&[kind, result]).inc();
    }

    pub fn inc_report(&self, result: &str) {
        self.report_total.with_label_values(&[result]).inc();
    }

    pub fn set_report_queue_len(&self, value: usize) {
        self.report_queue_len.set(value as i64);
    }

    pub fn set_report_queue_len_by_lane(&self, progress: usize, terminal: usize) {
        self.report_queue_len_by_lane
            .with_label_values(&["progress"])
            .set(progress as i64);
        self.report_queue_len_by_lane
            .with_label_values(&["terminal"])
            .set(terminal as i64);
    }

    pub fn set_job_counts(&self, active: u64, executing: u64) {
        let pending = active.saturating_sub(executing);
        self.active_jobs.set(active as i64);
        self.executing_jobs.set(executing as i64);
        self.pending_jobs.set(pending as i64);
    }

    /// Publish the state of the cluster-wide in-flight budget.
    pub fn set_concurrency(&self, snapshot: &ControllerSnapshot) {
        for (kind, value) in [
            ("target", snapshot.target_bytes),
            ("granted", snapshot.granted_bytes),
            ("used", snapshot.used_bytes),
            ("overshoot", snapshot.overshoot_bytes),
            ("queued", snapshot.queued_bytes),
            ("horizon", snapshot.horizon_bytes),
        ] {
            self.concurrency_bytes.with_label_values(&[kind]).set(value);
        }
        self.concurrency_streams
            .with_label_values(&["used"])
            .set(snapshot.used_streams);
        self.concurrency_streams
            .with_label_values(&["cap"])
            .set(snapshot.connection_cap);
        self.concurrency_goodput
            .set(snapshot.goodput_bytes_per_sec.min(i64::MAX as u64) as i64);
        self.concurrency_workers.set(snapshot.workers as i64);
        for state in ["startup", "steady", "probe_down", "probe_up"] {
            self.concurrency_state
                .with_label_values(&[state])
                .set((snapshot.phase == state) as i64);
        }
        self.concurrency_state
            .with_label_values(&["paused"])
            .set(snapshot.paused as i64);
        self.concurrency_state
            .with_label_values(&["conflict"])
            .set(snapshot.conflict as i64);

        let mut published = self
            .concurrency_published
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        // A new controller starts its totals from zero.
        if published.controller_id != snapshot.controller_id {
            *published = ControllerSnapshot {
                controller_id: snapshot.controller_id.clone(),
                ..ControllerSnapshot::default()
            };
        }
        // Every scheduler worker publishes, each with a snapshot it took
        // before waiting for this lock: an older one arriving late must not
        // move the published totals back, or its successor counts twice.
        let published = &mut *published;
        let windows = &self.concurrency_windows_total;
        let congestion = &self.concurrency_congestion_total;
        for (counter, label, now, before) in [
            (
                windows,
                "evaluated",
                snapshot.windows_evaluated,
                &mut published.windows_evaluated,
            ),
            (
                windows,
                "warmup",
                snapshot.windows_dropped_warmup,
                &mut published.windows_dropped_warmup,
            ),
            (
                windows,
                "idle",
                snapshot.windows_dropped_idle,
                &mut published.windows_dropped_idle,
            ),
            (
                windows,
                "app_limited",
                snapshot.windows_dropped_app_limited,
                &mut published.windows_dropped_app_limited,
            ),
            (
                congestion,
                "cuts",
                snapshot.congestion_cuts,
                &mut published.congestion_cuts,
            ),
            (
                congestion,
                "retried_requests",
                snapshot.congestion_errors,
                &mut published.congestion_errors,
            ),
        ] {
            counter
                .with_label_values(&[label])
                .inc_by(now.saturating_sub(*before) as i64);
            *before = (*before).max(now);
        }
    }

    pub fn inc_cleanup_purged(&self, value: usize) {
        if value > 0 {
            self.cleanup_purged_total.inc_by(value as i64);
        }
    }

    pub fn inc_acquire(&self, result: &str) {
        self.acquire_total.with_label_values(&[result]).inc();
    }

    pub fn inc_planning(&self, kind: &str, result: &str) {
        self.planning_total.with_label_values(&[kind, result]).inc();
    }

    pub fn inc_dispatch(&self, result: &str, value: usize) {
        if value > 0 {
            self.dispatch_total
                .with_label_values(&[result])
                .inc_by(value as i64);
        }
    }

    pub fn inc_lease_renew(&self, result: &str) {
        self.lease_renew_total.with_label_values(&[result]).inc();
    }

    pub fn inc_stale_retry(&self, result: &str) {
        self.stale_retry_total.with_label_values(&[result]).inc();
    }

    pub fn inc_probe_deferral(&self, result: &str) {
        self.probe_deferral_total.with_label_values(&[result]).inc();
    }

    pub fn inc_terminal(&self, state: &str, reason: &str) {
        self.terminal_total
            .with_label_values(&[state, reason])
            .inc();
    }

    #[cfg(feature = "transfer-store-postgres")]
    pub(super) fn observe_postgres_gate_acquire(&self, operation: &str, elapsed_us: u128) {
        self.postgres_gate_acquire_duration_us
            .with_label_values(&[operation])
            .observe(elapsed_us as f64);
    }

    pub fn observe_store_operation(
        &self,
        backend: &str,
        operation: &str,
        result: &str,
        elapsed_us: u128,
    ) {
        let labels = &[backend, operation, result];
        self.store_operation_duration_us
            .with_label_values(labels)
            .observe(elapsed_us as f64);
        self.store_operation_total.with_label_values(labels).inc();
    }

    pub fn record_store_unavailable(&self, backend: &str, operation: &str) {
        self.store_unavailable.with_label_values(&[backend]).set(1);
        self.store_unavailable_total
            .with_label_values(&[backend, operation])
            .inc();
        if let Ok(mut unavailable_since) = self.store_unavailable_since.lock() {
            unavailable_since
                .entry(backend.to_string())
                .or_insert_with(Instant::now);
        }
    }

    pub fn record_store_available(&self, backend: &str) {
        self.store_unavailable.with_label_values(&[backend]).set(0);
        if let Ok(mut unavailable_since) = self.store_unavailable_since.lock() {
            if let Some(start) = unavailable_since.remove(backend) {
                let elapsed_us = start.elapsed().as_micros();
                if elapsed_us > 0 {
                    self.store_unavailable_duration_us_total
                        .with_label_values(&[backend])
                        .inc_by(elapsed_us.min(i64::MAX as u128) as i64);
                }
            }
        }
    }

    pub fn is_store_unavailable(&self, backend: &str) -> bool {
        self.store_unavailable_since
            .lock()
            .map(|unavailable_since| unavailable_since.contains_key(backend))
            .unwrap_or(true)
    }

    pub fn observe_metadata_operation(
        &self,
        source: &str,
        operation: &str,
        result: &str,
        elapsed_us: u128,
    ) {
        let labels = &[source, operation, result];
        self.metadata_operation_duration_us
            .with_label_values(labels)
            .observe(elapsed_us as f64);
        self.metadata_operation_total
            .with_label_values(labels)
            .inc();
    }

    pub fn observe_cluster_snapshot_refresh(
        &self,
        result: &str,
        elapsed_us: u128,
        version: Option<u64>,
        updated_at_ms: Option<i64>,
        live_workers: Option<usize>,
        capable_workers: Option<usize>,
    ) {
        self.cluster_snapshot_refresh_total
            .with_label_values(&[result])
            .inc();
        self.cluster_snapshot_refresh_duration_us
            .with_label_values(&[result])
            .observe(elapsed_us as f64);
        self.set_cluster_snapshot(version, updated_at_ms, live_workers, capable_workers);
    }

    pub fn set_cluster_snapshot(
        &self,
        version: Option<u64>,
        updated_at_ms: Option<i64>,
        live_workers: Option<usize>,
        capable_workers: Option<usize>,
    ) {
        if let Some(version) = version {
            self.cluster_snapshot_version.set(version as i64);
        }
        if let Some(updated_at_ms) = updated_at_ms {
            let staleness_ms = curvine_runtime::common::LocalTime::mills()
                .saturating_sub(updated_at_ms.max(0) as u64);
            self.cluster_snapshot_staleness_ms.set(staleness_ms as i64);
        }
        if let Some(live_workers) = live_workers {
            self.cluster_snapshot_live_workers.set(live_workers as i64);
        }
        if let Some(capable_workers) = capable_workers {
            self.cluster_snapshot_capable_workers
                .set(capable_workers as i64);
        }
    }
}

impl Debug for TransferMetrics {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "TransferMetrics")
    }
}
