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

//! In-flight-byte admission control for worker load tasks.
//!
//! The legacy worker limit is a task count (a `Semaphore` over
//! `worker_max_concurrent_tasks`). That is a poor proxy for what actually
//! saturates a worker: every running load task can hold
//! `load_task.parallel_streams * opendal.read_concurrent * opendal.read_chunk_size`
//! bytes of UFS read buffers, and the memory cost of 100 concurrent small files
//! is very different from 100 concurrent large ones.
//!
//! [`InflightBytesGate`] replaces the count with a byte budget: a task is
//! admitted once its declared in-flight cost fits, so the worker holds at most
//! `target_bytes` of read buffers regardless of file fan-out. The budget is
//! either a fixed configured number or produced by [`ProbePolicy`], which ramps
//! the budget up while goodput improves and settles one step below the level
//! where it stopped improving.

pub use crate::concurrency::ProbePolicy;
use crate::concurrency::{task_pipeline, BudgetProber, DropReason, ProbeOutcome, WindowSample};
use curvine_model::TransferTaskInfo;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

static INFLIGHT_BYTES: LazyLock<Option<curvine_metrics::Gauge>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_gauge(
        "worker_load_inflight_bytes",
        "Bytes of in-flight UFS read buffers reserved by running load tasks",
    )
    .ok()
});

static INFLIGHT_TARGET: LazyLock<Option<curvine_metrics::Gauge>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_gauge(
        "worker_load_inflight_bytes_target",
        "Current in-flight byte budget of the worker load gate",
    )
    .ok()
});

static INFLIGHT_WAITS: LazyLock<Option<curvine_metrics::Counter>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_counter(
        "worker_load_inflight_waits_total",
        "Admissions that had to wait for the in-flight byte budget",
    )
    .ok()
});

static INFLIGHT_GRANTS: LazyLock<Option<curvine_metrics::Counter>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_counter(
        "worker_load_inflight_grants_total",
        "Load tasks admitted by the in-flight byte gate",
    )
    .ok()
});

static INFLIGHT_WAIT_MS: LazyLock<Option<curvine_metrics::Counter>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_counter(
        "worker_load_inflight_wait_milliseconds_total",
        "Cumulative time tasks spent waiting for the in-flight byte budget",
    )
    .ok()
});

static INFLIGHT_ACTIVE: LazyLock<Option<curvine_metrics::Gauge>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_gauge(
        "worker_load_inflight_active_tasks",
        "Load tasks currently holding an in-flight byte reservation",
    )
    .ok()
});

static INFLIGHT_WINDOW_PEAK: LazyLock<Option<curvine_metrics::Gauge>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_gauge(
        "worker_load_inflight_window_peak_bytes",
        "In-flight bytes peak of the last evaluated probe window",
    )
    .ok()
});

static INFLIGHT_WINDOW_GOODPUT: LazyLock<Option<curvine_metrics::Gauge>> = LazyLock::new(|| {
    curvine_metrics::Metrics::new_gauge(
        "worker_load_inflight_window_goodput_bytes_per_sec",
        "Goodput of the last evaluated probe window",
    )
    .ok()
});

/// Probe windows the controller threw away, by reason. A gate that never adapts
/// because every window is `app_limited` or `idle` looks identical to one that
/// is happily settled, so the reason has to be observable.
static INFLIGHT_WINDOWS_DROPPED: LazyLock<Option<curvine_metrics::CounterVec>> =
    LazyLock::new(|| {
        curvine_metrics::Metrics::new_counter_vec(
            "worker_load_inflight_windows_dropped_total",
            "Probe windows dropped before evaluation",
            &["reason"],
        )
        .ok()
    });

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateSnapshot {
    pub target_bytes: i64,
    pub used_bytes: i64,
    pub peak_used_bytes: i64,
    pub active_permits: usize,
    pub waiters: usize,
    pub waits_total: u64,
    pub wait_ms_total: u64,
    pub completed_bytes: i64,
}

struct ProbeState {
    last_completed: i64,
    prober: BudgetProber,
}

impl ProbeState {
    fn new(policy: &ProbePolicy) -> Self {
        Self {
            last_completed: 0,
            prober: BudgetProber::new(*policy),
        }
    }
}

struct GateInner {
    target: AtomicI64,
    used: AtomicI64,
    peak_used: AtomicI64,
    /// Peak in-flight bytes since the last probe tick: proves the budget was
    /// the binding constraint during the window.
    window_peak: AtomicI64,
    /// Peak since the last quota sync, reported to the transfer controller.
    sync_peak: AtomicI64,
    /// A worker has one metered gate (the byte budget). Other instances, such
    /// as the stream gate, must not overwrite its gauges.
    metered: bool,
    /// Largest reservation seen, used as the minimum probe step so a growth
    /// step always fits one more task.
    max_permit: AtomicI64,
    active: AtomicUsize,
    waiters: AtomicUsize,
    waits_total: AtomicU64,
    wait_ns_total: AtomicU64,
    completed: AtomicI64,
    notify: Notify,
    probe: Option<ProbePolicy>,
    probe_state: parking_lot::Mutex<ProbeState>,
}

/// A byte budget that admits work only while the reserved in-flight bytes fit.
#[derive(Clone)]
pub struct InflightBytesGate {
    inner: Arc<GateInner>,
}

impl InflightBytesGate {
    pub fn new(target_bytes: i64) -> Self {
        Self::build(target_bytes, true)
    }

    /// A gate that does not publish the `worker_load_inflight_*` metrics.
    pub fn unmetered(target: i64) -> Self {
        Self::build(target, false)
    }

    fn build(target_bytes: i64, metered: bool) -> Self {
        let target = target_bytes.max(1);
        if metered {
            if let Some(gauge) = INFLIGHT_TARGET.as_ref() {
                gauge.set(target);
            }
        }
        Self {
            inner: Arc::new(GateInner {
                target: AtomicI64::new(target),
                used: AtomicI64::new(0),
                peak_used: AtomicI64::new(0),
                window_peak: AtomicI64::new(0),
                sync_peak: AtomicI64::new(0),
                metered,
                max_permit: AtomicI64::new(0),
                active: AtomicUsize::new(0),
                waiters: AtomicUsize::new(0),
                waits_total: AtomicU64::new(0),
                wait_ns_total: AtomicU64::new(0),
                completed: AtomicI64::new(0),
                notify: Notify::new(),
                probe: None,
                probe_state: parking_lot::Mutex::new(ProbeState::new(&ProbePolicy::default())),
            }),
        }
    }

    /// A gate whose budget starts at `policy.min_bytes` and is ramped by
    /// [`Self::probe_tick`].
    pub fn with_probe(policy: ProbePolicy) -> Self {
        let gate = Self::new(policy.min_bytes);
        let mut gate = gate;
        let raw = Arc::get_mut(&mut gate.inner).expect("gate was just constructed");
        raw.probe = Some(policy);
        *raw.probe_state.get_mut() = ProbeState::new(&policy);
        gate
    }

    pub fn target_bytes(&self) -> i64 {
        self.inner.target.load(Ordering::Acquire)
    }

    pub fn used_bytes(&self) -> i64 {
        self.inner.used.load(Ordering::Acquire)
    }

    /// Set the budget. Zero admits nothing: a worker whose quota went to
    /// another worker must not start a task on the "one task always runs" rule.
    pub fn set_target(&self, bytes: i64) {
        let target = bytes.max(0);
        self.inner.target.store(target, Ordering::Release);
        if let Some(gauge) = self.inner.metric(&INFLIGHT_TARGET) {
            gauge.set(target);
        }
        // A raised budget may unblock waiters; a lowered one never adds work.
        self.inner.notify.notify_waiters();
    }

    /// Reserve `bytes` of the in-flight budget, waiting until they fit.
    ///
    /// A request larger than a non-zero budget is clamped to the budget: a
    /// single task must always be able to run, otherwise lowering the budget
    /// below one task's cost deadlocks every load.
    pub async fn acquire(&self, bytes: i64) -> InflightPermit {
        let started = Instant::now();
        let mut waited = false;
        loop {
            if let Some(permit) = self.try_acquire(bytes) {
                if waited {
                    let wait_ns = started.elapsed().as_nanos() as u64;
                    self.inner
                        .wait_ns_total
                        .fetch_add(wait_ns, Ordering::Relaxed);
                    if let Some(counter) = self.inner.metric(&INFLIGHT_WAIT_MS) {
                        counter.inc_by((wait_ns / 1_000_000) as i64);
                    }
                    if wait_ns >= 10_000_000_000 {
                        log::warn!(
                            "inflight byte admission waited {}s: task {} bytes, target {}, used {}",
                            wait_ns / 1_000_000_000,
                            permit.size,
                            self.target_bytes(),
                            self.used_bytes()
                        );
                    }
                }
                return permit;
            }

            if !waited {
                waited = true;
                self.inner.waits_total.fetch_add(1, Ordering::Relaxed);
                if let Some(counter) = self.inner.metric(&INFLIGHT_WAITS) {
                    counter.inc();
                }
            }
            self.changed().await;
        }
    }

    /// One attempt at [`Self::acquire`]: the reservation, or `None` when it
    /// does not fit now. A budget of 0 admits nothing.
    pub fn try_acquire(&self, bytes: i64) -> Option<InflightPermit> {
        let requested = bytes.max(1);
        // Remember the task's real footprint even when the reservation is
        // clamped to a smaller budget, so growth steps can cross task sizes.
        self.inner
            .max_permit
            .fetch_max(requested, Ordering::Relaxed);
        let target = self.inner.target.load(Ordering::Acquire);
        let size = requested.min(target);
        (target > 0 && self.inner.try_reserve(size)).then(|| InflightPermit {
            inner: self.inner.clone(),
            size,
        })
    }

    /// Whether [`Self::try_acquire`] would succeed now. Nothing is reserved,
    /// so the answer can be out of date by the time the caller acts on it.
    pub fn fits(&self, bytes: i64) -> bool {
        let target = self.inner.target.load(Ordering::Acquire);
        let size = bytes.max(1).min(target);
        target > 0 && self.inner.used.load(Ordering::Acquire).saturating_add(size) <= target
    }

    /// Wait until a failed [`Self::try_acquire`] is worth repeating: a permit
    /// was released, the budget moved, or 20 ms passed. The timeout is a
    /// safety net: `notify_waiters` only wakes futures that already
    /// registered, and a missed wakeup must not hang a task.
    pub async fn changed(&self) {
        // Dropping the future (a task canceled while it waits) must take the
        // waiter out of the count again.
        struct Waiting<'a>(&'a AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.inner.waiters.fetch_add(1, Ordering::AcqRel);
        let _waiting = Waiting(&self.inner.waiters);
        tokio::select! {
            _ = self.inner.notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }

    /// Feed goodput into the probe. `bytes` is the number of bytes a task
    /// finished copying; callers must report each byte once.
    pub fn record_completed(&self, bytes: i64) {
        if bytes > 0 {
            self.inner.completed.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Advance the probe by one window of `elapsed`.
    ///
    /// Returns the new budget when it changed. Idle windows and app-limited
    /// windows (the budget was not what limited them) are dropped: they carry
    /// no information about the right budget.
    pub fn probe_tick(&self, elapsed: Duration) -> Option<i64> {
        self.inner.probe?;
        let completed = self.inner.completed.load(Ordering::Relaxed);
        // A budget that was already full at the tick is binding too: no new
        // admission happened, but only because every byte was reserved.
        let window_peak = self
            .inner
            .window_peak
            .swap(0, Ordering::Relaxed)
            .max(self.used_bytes());
        let mut state = self.inner.probe_state.lock();

        let delta = (completed - state.last_completed).max(0);
        state.last_completed = completed;

        let target = self.target_bytes();
        let max_permit = self.inner.max_permit.load(Ordering::Relaxed).max(1);
        // App-limited sample: the queue was empty (upstream slow, disk slow, no
        // tasks) so the budget was not the binding constraint. A budget smaller
        // than the next task still counts as binding: nothing else fits.
        let reached_budget = window_peak * 10 >= target * 9;
        let next_task_cannot_fit = window_peak.saturating_add(max_permit) > target;
        let outcome = state.prober.on_window(WindowSample {
            target,
            delta,
            elapsed,
            binding: reached_budget || next_task_cannot_fit,
            max_permit,
        });
        match outcome {
            ProbeOutcome::Dropped(reason) => {
                drop_window(reason.as_str());
                if reason == DropReason::AppLimited {
                    log::debug!(
                        "inflight byte probe: window dropped (app-limited) peak {} target {} delta {}",
                        window_peak,
                        target,
                        delta
                    );
                }
                None
            }
            ProbeOutcome::Evaluated {
                goodput,
                target: decided,
            } => {
                if let Some(gauge) = INFLIGHT_WINDOW_PEAK.as_ref() {
                    gauge.set(window_peak);
                }
                if let Some(gauge) = INFLIGHT_WINDOW_GOODPUT.as_ref() {
                    gauge.set(goodput as i64);
                }
                log::debug!(
                    "inflight byte probe: window target {} peak {} completed {} goodput {} B/s phase {:?}",
                    target,
                    window_peak,
                    delta,
                    goodput,
                    state.prober.phase()
                );
                if let Some(decided) = decided {
                    if decided != target {
                        self.set_target(decided);
                    }
                }
                decided
            }
        }
    }

    pub fn probe_configured(&self) -> bool {
        self.inner.probe.is_some()
    }

    /// In-flight peak since the previous call.
    pub fn take_sync_peak(&self) -> i64 {
        let used = self.used_bytes();
        self.inner.sync_peak.swap(used, Ordering::Relaxed).max(used)
    }

    /// Put back a peak whose report did not arrive.
    pub fn restore_sync_peak(&self, peak: i64) {
        self.inner.sync_peak.fetch_max(peak, Ordering::Relaxed);
    }

    /// Largest reservation any task has asked for.
    pub fn max_permit(&self) -> i64 {
        self.inner.max_permit.load(Ordering::Relaxed)
    }

    pub fn waiters(&self) -> usize {
        self.inner.waiters.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> GateSnapshot {
        GateSnapshot {
            target_bytes: self.target_bytes(),
            used_bytes: self.used_bytes(),
            peak_used_bytes: self.inner.peak_used.load(Ordering::Relaxed),
            active_permits: self.inner.active.load(Ordering::Relaxed),
            waiters: self.inner.waiters.load(Ordering::Relaxed),
            waits_total: self.inner.waits_total.load(Ordering::Relaxed),
            wait_ms_total: self.inner.wait_ns_total.load(Ordering::Relaxed) / 1_000_000,
            completed_bytes: self.inner.completed.load(Ordering::Relaxed),
        }
    }
}

impl GateInner {
    fn metric<'a, T>(&self, metric: &'a LazyLock<Option<T>>) -> Option<&'a T> {
        if self.metered {
            metric.as_ref()
        } else {
            None
        }
    }

    fn try_reserve(&self, size: i64) -> bool {
        let mut current = self.used.load(Ordering::Acquire);
        loop {
            let target = self.target.load(Ordering::Acquire);
            if current.saturating_add(size) > target {
                return false;
            }
            let next = current + size;
            match self.used.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.active.fetch_add(1, Ordering::Relaxed);
                    self.peak_used.fetch_max(next, Ordering::Relaxed);
                    self.window_peak.fetch_max(next, Ordering::Relaxed);
                    self.sync_peak.fetch_max(next, Ordering::Relaxed);
                    self.max_permit.fetch_max(size, Ordering::Relaxed);
                    if let Some(gauge) = self.metric(&INFLIGHT_BYTES) {
                        gauge.set(next);
                    }
                    if let Some(gauge) = self.metric(&INFLIGHT_ACTIVE) {
                        gauge.set(self.active.load(Ordering::Relaxed) as i64);
                    }
                    if let Some(counter) = self.metric(&INFLIGHT_GRANTS) {
                        counter.inc();
                    }
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }
}

/// Reservation of in-flight bytes; releasing is `Drop`.
pub struct InflightPermit {
    inner: Arc<GateInner>,
    size: i64,
}

impl InflightPermit {
    pub fn size(&self) -> i64 {
        self.size
    }
}

impl Drop for InflightPermit {
    fn drop(&mut self) {
        self.inner.active.fetch_sub(1, Ordering::Relaxed);
        let used = self.inner.used.fetch_sub(self.size, Ordering::AcqRel) - self.size;
        if let Some(gauge) = self.inner.metric(&INFLIGHT_BYTES) {
            gauge.set(used.max(0));
        }
        if let Some(gauge) = self.inner.metric(&INFLIGHT_ACTIVE) {
            gauge.set(self.inner.active.load(Ordering::Relaxed) as i64);
        }
        self.inner.notify.notify_waiters();
    }
}

fn drop_window(reason: &str) {
    if let Some(counter) = INFLIGHT_WINDOWS_DROPPED.as_ref() {
        counter.with_label_values(&[reason]).inc();
    }
}

/// Bytes one task's read pipeline may hold in flight; see
/// [`task_pipeline`](crate::concurrency::task_pipeline).
pub fn task_inflight_bytes(task: &TransferTaskInfo) -> i64 {
    task_pipeline(task).bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ProbePolicy {
        ProbePolicy {
            growth_percent: 100,
            min_gain_percent: 10,
            settle_windows: 1,
            warmup_windows: 0,
            ..ProbePolicy::new(100, 10_000, Duration::from_secs(1))
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    }

    #[test]
    fn oversized_request_is_clamped_to_the_budget() {
        runtime().block_on(async {
            let gate = InflightBytesGate::new(100);
            let permit = gate.acquire(10_000).await;
            assert_eq!(permit.size(), 100);
            assert_eq!(gate.used_bytes(), 100);
            assert_eq!(gate.snapshot().active_permits, 1);
            drop(permit);
            assert_eq!(gate.used_bytes(), 0);
            assert_eq!(gate.snapshot().active_permits, 0);
        });
    }

    #[test]
    fn waiter_is_released_when_a_permit_drops() {
        runtime().block_on(async {
            let gate = InflightBytesGate::new(100);
            let first = gate.acquire(80).await;
            assert_eq!(gate.used_bytes(), 80);

            let waiter_gate = gate.clone();
            let waiter = tokio::spawn(async move { waiter_gate.acquire(50).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(gate.snapshot().waiters, 1);
            assert_eq!(gate.snapshot().waits_total, 1);

            drop(first);
            let second = waiter.await.unwrap();
            assert_eq!(second.size(), 50);
            assert_eq!(gate.used_bytes(), 50);
            drop(second);
            assert_eq!(gate.used_bytes(), 0);
        });
    }

    #[test]
    fn raising_the_budget_wakes_waiters() {
        runtime().block_on(async {
            let gate = InflightBytesGate::new(100);
            let first = gate.acquire(100).await;
            let waiter_gate = gate.clone();
            let waiter = tokio::spawn(async move { waiter_gate.acquire(100).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(gate.snapshot().waiters, 1);

            gate.set_target(200);
            let second = waiter.await.unwrap();
            assert_eq!(second.size(), 100);
            assert_eq!(gate.used_bytes(), 200);
            drop(first);
            assert_eq!(gate.used_bytes(), 100);
        });
    }

    /// Mark the window as budget-limited (90% of the budget held by 90-byte
    /// tasks) and report `bytes` completed. Keeps the largest permit at 90 so
    /// the growth floor stays small while the budget grows.
    fn window(gate: &InflightBytesGate, bytes: i64) {
        let target = gate.target_bytes();
        let mut permits = Vec::new();
        while gate.used_bytes() < target * 9 / 10 {
            let size = 90.min(target - gate.used_bytes()).max(1);
            permits.push(runtime().block_on(gate.acquire(size)));
        }
        gate.record_completed(bytes);
        drop(permits);
    }

    #[test]
    fn probe_ignores_idle_and_app_limited_windows() {
        let gate = InflightBytesGate::with_probe(policy());
        assert_eq!(gate.probe_tick(Duration::from_secs(1)), None); // idle
        gate.record_completed(1000); // bytes, but the budget was never binding
        assert_eq!(gate.probe_tick(Duration::from_secs(1)), None);
        assert_eq!(gate.target_bytes(), 100);
        assert!(gate.probe_configured());
    }

    #[test]
    fn probe_startup_ramps_and_settles_at_last_good() {
        let gate = InflightBytesGate::with_probe(ProbePolicy {
            min_gain_percent: 25,
            ..policy()
        });
        let window_len = Duration::from_secs(1);

        window(&gate, 100); // 100 B/s at 100 bytes
        assert_eq!(gate.probe_tick(window_len), Some(200));
        window(&gate, 300); // 300 B/s at 200: improving
        assert_eq!(gate.probe_tick(window_len), Some(400));
        window(&gate, 360); // 360 B/s at 400: flat
        assert_eq!(gate.probe_tick(window_len), Some(200));
        assert_eq!(gate.target_bytes(), 200);
    }

    #[test]
    fn probe_still_probes_up_when_the_budget_is_at_the_floor() {
        let gate = InflightBytesGate::with_probe(ProbePolicy {
            min_gain_percent: 25,
            probe_interval_rounds: 1,
            min_probe_interval_rounds: 1,
            ..policy()
        });
        let window_len = Duration::from_secs(1);
        window(&gate, 100);
        assert_eq!(gate.probe_tick(window_len), Some(200));
        window(&gate, 300);
        assert_eq!(gate.probe_tick(window_len), Some(400));
        window(&gate, 360); // flat: settle back to 200, then to Steady
        assert_eq!(gate.probe_tick(window_len), Some(200));

        // The smallest budget a task can fill: a down test is impossible, so
        // the probe must still try an up step.
        gate.set_target(100);
        window(&gate, 100);
        let up = gate.probe_tick(window_len).expect("up-only probe");
        assert!(up > 100, "expected an up step, got {up}");
        assert_eq!(gate.target_bytes(), up);
    }

    #[test]
    fn probe_step_is_at_least_one_task() {
        runtime().block_on(async {
            let gate = InflightBytesGate::with_probe(ProbePolicy {
                growth_percent: 50,
                ..policy()
            });
            // Two tasks (60 + 30) mark the 100 byte budget as binding; the
            // largest is 60, more than the 50% step, so the step becomes 60.
            let first = gate.acquire(60).await;
            let second = gate.acquire(30).await;
            gate.record_completed(100);
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(160));
            drop(first);
            drop(second);
        });
    }

    #[test]
    fn probe_accepts_a_budget_a_single_task_cannot_fill() {
        runtime().block_on(async {
            let gate = InflightBytesGate::with_probe(ProbePolicy {
                min_bytes: 24,
                max_bytes: 10_000,
                growth_percent: 50,
                ..policy()
            });
            let permit = gate.acquire(16).await;
            gate.record_completed(16);
            // 16 is only 67% of 24, but a second 16-byte task cannot fit, so
            // the budget is binding and the sample is valid.
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(40));
            drop(permit);
        });
    }

    #[test]
    fn probe_keeps_growing_until_another_task_fits() {
        runtime().block_on(async {
            let gate = InflightBytesGate::with_probe(ProbePolicy {
                min_bytes: 16,
                max_bytes: 1000,
                growth_percent: 50,
                settle_windows: 1,
                ..policy()
            });
            let permit = gate.acquire(64).await;
            gate.record_completed(64);
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(80));
            drop(permit);

            let permit = gate.acquire(64).await;
            gate.record_completed(64); // same goodput: 80 still fits one task
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(144));
            drop(permit);
        });
    }

    #[test]
    fn probe_grows_by_a_task_larger_than_the_budget() {
        runtime().block_on(async {
            let gate = InflightBytesGate::with_probe(ProbePolicy {
                min_bytes: 16,
                max_bytes: 1000,
                growth_percent: 50,
                ..policy()
            });
            // A 64 byte task is clamped to the 16 byte budget; the step still
            // uses the task's real size so the next budget can hold more tasks.
            let permit = gate.acquire(64).await;
            gate.record_completed(64);
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(80));
            drop(permit);
        });
    }

    #[test]
    fn probe_treats_a_full_budget_as_binding() {
        runtime().block_on(async {
            let gate = InflightBytesGate::with_probe(ProbePolicy {
                min_gain_percent: 10,
                ..policy()
            });
            let permit = gate.acquire(90).await;
            // First tick consumes the admission peak; the second one has no new
            // reservation, but 90 of 100 bytes are still reserved.
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), None);
            gate.record_completed(100);
            assert_eq!(gate.probe_tick(Duration::from_secs(1)), Some(200));
            drop(permit);
        });
    }

    #[test]
    fn probe_steady_probes_on_interval() {
        let gate = InflightBytesGate::with_probe(ProbePolicy {
            min_gain_percent: 25,
            probe_interval_rounds: 1,
            min_probe_interval_rounds: 1,
            ..policy()
        });
        let window_len = Duration::from_secs(1);
        window(&gate, 100);
        assert_eq!(gate.probe_tick(window_len), Some(200));
        window(&gate, 300);
        assert_eq!(gate.probe_tick(window_len), Some(400));
        window(&gate, 360);
        assert_eq!(gate.probe_tick(window_len), Some(200)); // settle
                                                            // Steady state, one round: probe down 25%.
        window(&gate, 360);
        assert_eq!(gate.probe_tick(window_len), Some(150));
    }

    #[test]
    fn probe_reprobes_after_a_drop_and_keeps_the_winner() {
        let gate = InflightBytesGate::with_probe(ProbePolicy {
            min_gain_percent: 25,
            probe_interval_rounds: 100,
            min_probe_interval_rounds: 1,
            ..policy()
        });
        let window_len = Duration::from_secs(1);

        window(&gate, 100);
        assert_eq!(gate.probe_tick(window_len), Some(200));
        window(&gate, 300);
        assert_eq!(gate.probe_tick(window_len), Some(400));
        window(&gate, 360);
        assert_eq!(gate.probe_tick(window_len), Some(200)); // settled to last good

        // 200 B/s against a 360 B/s baseline: probe down to 150.
        window(&gate, 200);
        assert_eq!(gate.probe_tick(window_len), Some(150));

        // The smaller budget keeps throughput: accept it and probe up 25%.
        window(&gate, 300);
        assert_eq!(gate.probe_tick(window_len), Some(240));

        // The larger budget adds nothing: go back to 150.
        window(&gate, 300);
        assert_eq!(gate.probe_tick(window_len), Some(150));
    }

    #[test]
    fn task_cost_accounts_for_streams_and_transfer_tasks() {
        use curvine_config::LoadTransferDefaults;
        use curvine_model::{
            MountInfo, StorageType, TransferJobInfo, TransferTaskInfo, TtlAction, WorkerAddress,
        };
        use std::collections::HashMap;

        let mut properties = HashMap::new();
        properties.insert(
            LoadTransferDefaults::PARALLEL_STREAMS.to_string(),
            "4".to_string(),
        );
        properties.insert(
            LoadTransferDefaults::READ_CHUNK_SIZE.to_string(),
            "1048576".to_string(),
        );
        properties.insert(
            LoadTransferDefaults::READ_CONCURRENT.to_string(),
            "2".to_string(),
        );
        let job = TransferJobInfo {
            job_id: "j".to_string(),
            source_path: "s3://bucket/".to_string(),
            target_path: "/cv/".to_string(),
            block_size: 0,
            replicas: 1,
            storage_type: StorageType::Disk,
            ttl_ms: 0,
            ttl_action: TtlAction::None,
            mount_info: MountInfo {
                properties,
                ..Default::default()
            },
            create_time: 0,
            overwrite: None,
        };
        let task = TransferTaskInfo {
            job,
            task_id: "t".to_string(),
            worker: WorkerAddress::default(),
            source_path: "s3://bucket/key".to_string(),
            target_path: "/cv/key".to_string(),
            create_time: 0,
            source_read_plan_json: String::new(),
            source_meta: Default::default(),
            transfer_report: None,
        };
        assert_eq!(task_inflight_bytes(&task), 4 * 1024 * 1024 * 2);

        let mut sized = task.clone();
        sized.source_meta.len = 100 * 1024 * 1024;
        assert_eq!(
            task_inflight_bytes(&sized),
            3 * 1024 * 1024 * 2,
            "100 MiB / 32 MiB min bytes yields three OpenDAL streams"
        );

        sized.source_meta.len = 1024 * 1024;
        assert_eq!(
            task_inflight_bytes(&sized),
            1024 * 1024 * 2,
            "a small object collapses to one stream"
        );

        let mut reported = task.clone();
        reported.transfer_report = Some(curvine_model::TransferTaskReportInfo {
            run_id: 1,
            attempt_id: 0,
            worker_id: 1,
            worker_session_id: "session".to_string(),
            report_target: String::new(),
            report_endpoints: Vec::new(),
        });
        reported.source_path = "s3://bucket/reported".to_string();
        reported.target_path = "/cv/reported".to_string();
        assert_eq!(
            task_inflight_bytes(&reported),
            4 * 1024 * 1024 * 2,
            "a reported UFS load still fans out into parallel streams"
        );

        let mut export = task;
        export.source_path = "/cv/source".to_string();
        export.target_path = "s3://bucket/export".to_string();
        assert_eq!(
            task_inflight_bytes(&export),
            1024 * 1024 * 2,
            "exports use one Curvine reader"
        );
    }
}
