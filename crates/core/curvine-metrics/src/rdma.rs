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

//! Canonical Prometheus metrics specified for the Curvine RDMA data plane.

use crate::{CounterVec, FloatGaugeVec, GaugeVec, HistogramVec, Metrics};
use once_cell::sync::OnceCell;
use std::sync::atomic::{AtomicBool, Ordering};

const RDMA_OP_DURATION_BUCKETS: &[f64] = &[
    1e-5, 2.5e-5, 5e-5, 1e-4, 2.5e-4, 5e-4, 1e-3, 2.5e-3, 5e-3, 1e-2, 5e-2, 0.25, 1.0, 5.0,
];

static RDMA_METRICS: OnceCell<RdmaMetrics> = OnceCell::new();
static WORKER_OWNS_RDMA_GAUGES: AtomicBool = AtomicBool::new(false);

pub struct RdmaMetrics {
    pub bytes_total: CounterVec,
    pub op_duration_seconds: HistogramVec,
    pub mr_pool_slots: GaugeVec,
    pub qp_errors_total: CounterVec,
    pub fallback_tcp_total: CounterVec,
    pub cq_reactor_mode_seconds: FloatGaugeVec,
}

impl RdmaMetrics {
    pub fn global() -> &'static Self {
        RDMA_METRICS.get_or_init(|| Self::new().expect("register RDMA metrics"))
    }

    /// Marks the active worker process as the exclusive publisher for process-wide
    /// `rdma_mr_pool_slots` and `rdma_cq_reactor_mode_seconds` gauges so in-process
    /// client transfers (`TaskManager`) cannot overwrite worker pool/reactor levels.
    pub fn mark_worker_gauge_owner() {
        WORKER_OWNS_RDMA_GAUGES.store(true, Ordering::Release);
    }

    pub fn worker_owns_gauges() -> bool {
        WORKER_OWNS_RDMA_GAUGES.load(Ordering::Acquire)
    }

    pub fn new() -> curvine_core_error::CommonResult<Self> {
        let bytes_total = Metrics::new_counter_vec(
            "rdma_bytes_total",
            "Total RDMA payload bytes transferred by direction and role",
            &["dir", "role"],
        )?;
        for dir in ["read", "write"] {
            for role in ["client", "worker"] {
                let _ = bytes_total.with_label_values(&[dir, role]).get();
            }
        }

        let op_duration_seconds = Metrics::new_histogram_vec_with_buckets(
            "rdma_op_duration_seconds",
            "RDMA operation latency distribution in seconds",
            &["op"],
            RDMA_OP_DURATION_BUCKETS,
        )?;
        for op in ["read", "write_fenced", "bootstrap"] {
            let _ = op_duration_seconds.with_label_values(&[op]);
        }

        let mr_pool_slots = Metrics::new_gauge_vec(
            "rdma_mr_pool_slots",
            "Current RDMA MR pool slot counts by lifecycle state",
            &["state"],
        )?;
        for state in ["free", "armed", "quarantined"] {
            let _ = mr_pool_slots.with_label_values(&[state]).get();
        }

        let qp_errors_total = Metrics::new_counter_vec(
            "rdma_qp_errors_total",
            "Total RDMA QP/CQ errors by status classification",
            &["status"],
        )?;
        for status in ["retry_exc", "rnr", "local_prot", "other"] {
            let _ = qp_errors_total.with_label_values(&[status]).get();
        }

        let fallback_tcp_total = Metrics::new_counter_vec(
            "rdma_fallback_tcp_total",
            "Total TCP fallbacks triggered from RDMA by scope and reason",
            &["scope", "reason"],
        )?;

        let cq_reactor_mode_seconds = Metrics::new_float_gauge_vec(
            "rdma_cq_reactor_mode_seconds",
            "Cumulative seconds spent by RDMA CQ reactor in each adaptive mode",
            &["mode"],
        )?;
        for mode in ["poll", "spin", "sleep"] {
            let _ = cq_reactor_mode_seconds.with_label_values(&[mode]).get();
        }

        Ok(Self {
            bytes_total,
            op_duration_seconds,
            mr_pool_slots,
            qp_errors_total,
            fallback_tcp_total,
            cq_reactor_mode_seconds,
        })
    }

    pub fn record_bytes(&self, dir: &str, role: &str, bytes: u64) {
        if bytes > 0 {
            self.bytes_total
                .with_label_values(&[dir, role])
                .inc_by(bytes.min(i64::MAX as u64) as i64);
        }
    }

    pub fn record_op_duration(&self, op: &str, secs: f64) {
        if secs.is_finite() && secs >= 0.0 {
            self.op_duration_seconds
                .with_label_values(&[op])
                .observe(secs);
        }
    }

    pub fn set_mr_pool_slots(&self, free: usize, armed: usize, quarantined: usize) {
        self.mr_pool_slots
            .with_label_values(&["free"])
            .set(free as i64);
        self.mr_pool_slots
            .with_label_values(&["armed"])
            .set(armed as i64);
        self.mr_pool_slots
            .with_label_values(&["quarantined"])
            .set(quarantined as i64);
    }

    pub fn record_qp_error(&self, err_msg: &str) {
        let status = classify_qp_error(err_msg);
        self.qp_errors_total.with_label_values(&[status]).inc();
    }

    pub fn record_fallback(&self, scope: &str, reason: &str) {
        self.fallback_tcp_total
            .with_label_values(&[scope, reason])
            .inc();
    }

    pub fn set_cq_reactor_mode_seconds(&self, poll_secs: f64, spin_secs: f64, sleep_secs: f64) {
        self.cq_reactor_mode_seconds
            .with_label_values(&["poll"])
            .set(poll_secs);
        self.cq_reactor_mode_seconds
            .with_label_values(&["spin"])
            .set(spin_secs);
        self.cq_reactor_mode_seconds
            .with_label_values(&["sleep"])
            .set(sleep_secs);
    }

    pub fn client_bytes(&self, dir: &str) -> u64 {
        self.bytes_total
            .with_label_values(&[dir, "client"])
            .get()
            .max(0) as u64
    }

    pub fn total_fallbacks(&self) -> u64 {
        sum_counter_family("rdma_fallback_tcp_total")
    }

    pub fn total_qp_errors(&self) -> u64 {
        sum_counter_family("rdma_qp_errors_total")
    }
}

fn sum_counter_family(metric_name: &str) -> u64 {
    let mut sum = 0u64;
    for mf in Metrics::registry().gather() {
        if mf.get_name() == metric_name {
            for m in mf.get_metric() {
                sum = sum.saturating_add(m.get_counter().get_value().max(0.0) as u64);
            }
        }
    }
    sum
}

pub fn classify_qp_error(err_msg: &str) -> &'static str {
    let upper = err_msg.to_ascii_uppercase();
    // Check RNR before generic RETRY_EXC because `IBV_WC_RNR_RETRY_EXC_ERR`
    // contains both substrings.
    if upper.contains("RNR") {
        "rnr"
    } else if upper.contains("RETRY_EXC") || upper.contains("TRANSPORT RETRY") {
        "retry_exc"
    } else if upper.contains("LOC_PROT")
        || upper.contains("LOCAL_PROT")
        || upper.contains("LOCAL PROTECTION")
    {
        "local_prot"
    } else {
        "other"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rdma_metrics_register_canonical_names_and_labels() {
        let m = RdmaMetrics::global();
        m.record_bytes("read", "client", 4096);
        m.record_bytes("write", "worker", 8192);
        m.record_op_duration("bootstrap", 0.0012);
        m.record_op_duration("write_fenced", 0.0005);
        m.set_mr_pool_slots(60, 3, 1);
        m.record_qp_error("IBV_WC_RETRY_EXC_ERR on qp");
        m.record_qp_error("IBV_WC_RNR_RETRY_EXC_ERR");
        m.record_fallback("bootstrap", "declined");
        m.set_cq_reactor_mode_seconds(0.25, 0.05, 1.5);

        assert_eq!(classify_qp_error("IBV_WC_RNR_RETRY_EXC_ERR"), "rnr");
        assert_eq!(
            classify_qp_error("transport retry counter exceeded"),
            "retry_exc"
        );
        assert_eq!(classify_qp_error("local protection error"), "local_prot");
        assert_eq!(
            classify_qp_error("protocol error: mismatched frame"),
            "other"
        );

        let text = Metrics::text_output().unwrap();
        assert!(text.contains("rdma_bytes_total{dir=\"read\",role=\"client\"}"));
        assert!(text.contains("rdma_bytes_total{dir=\"write\",role=\"worker\"}"));
        assert!(text.contains("rdma_op_duration_seconds_count{op=\"bootstrap\"}"));
        assert!(text.contains("rdma_mr_pool_slots{state=\"quarantined\"} 1"));
        assert!(text.contains("rdma_qp_errors_total{status=\"retry_exc\"}"));
        assert!(text.contains("rdma_fallback_tcp_total{reason=\"declined\",scope=\"bootstrap\"}"));
        assert!(text.contains("rdma_cq_reactor_mode_seconds{mode=\"sleep\"} 1.5"));
    }
}
