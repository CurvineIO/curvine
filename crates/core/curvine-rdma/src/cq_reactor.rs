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

//! Three-mode adaptive RDMA completion reactor (`Poll -> Spin -> Sleep`),
//! doorbell `BatchSeal` coalescer, and `(session_nonce, seq_id)` fence rendezvous table.

use crate::completion::WaiterTable;
use crate::error::{RdmaError, RdmaResult};
use crate::types::ImmEvent;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Default maximum CQEs harvested per `poll_batch` call (`SPEC-RDMA-DP` §4.2).
pub const DEFAULT_CQ_BATCH_SIZE: usize = 64;
/// Maximum allowed `poll_batch` harvest limit.
pub const MAX_CQ_BATCH_SIZE: usize = 256;
/// Maximum allowed `BatchSeal` capacity to avoid excessive upfront allocations.
pub const MAX_BATCH_SEAL_SIZE: usize = 4096;
/// Maximum unmatched in-flight fence entries buffered per session before overflow retirement.
pub const MAX_SESSION_PENDING_ENTRIES: usize = 256;
/// Default bounded per-session completed `(session_nonce, seq_id)` replay detection window.
const MAX_SESSION_COMPLETED_WINDOW: usize = 4096;
/// Default adaptive busy-spin grace window in microseconds (`SPEC-RDMA-DP` §4.2).
pub const DEFAULT_SPIN_GRACE_US: u64 = 50;
const DEFAULT_BUSY_YIELD_INTERVAL: usize = 1024;

/// Configured CQ polling strategy matching `rdma.poll_mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollMode {
    /// Active poll -> `spin_grace_us` busy spin -> 4-step race-free interrupt sleep.
    Adaptive,
    /// Skip busy spin and arm/sleep immediately whenever `poll_batch` yields 0 CQEs.
    Event,
    /// Continuously poll/spin (yielding periodically so async shutdown completes cleanly).
    Busy,
}

impl PollMode {
    pub fn parse(raw: &str) -> RdmaResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "adaptive" => Ok(Self::Adaptive),
            "event" => Ok(Self::Event),
            "busy" => Ok(Self::Busy),
            other => Err(RdmaError::InvalidToken(format!(
                "invalid rdma.poll_mode '{}', expected one of: adaptive, event, busy",
                other
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Adaptive => "adaptive",
            Self::Event => "event",
            Self::Busy => "busy",
        }
    }
}

/// Live operational phase observed in Prometheus `rdma_cq_reactor_mode_seconds`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactorPhase {
    Poll,
    Spin,
    Sleep,
}

/// Configuration knobs for [`CqReactor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CqReactorConfig {
    pub poll_mode: PollMode,
    pub spin_grace_us: u64,
    pub max_poll_batch: usize,
    pub busy_yield_interval: usize,
}

impl Default for CqReactorConfig {
    fn default() -> Self {
        Self {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: DEFAULT_SPIN_GRACE_US,
            max_poll_batch: DEFAULT_CQ_BATCH_SIZE,
            busy_yield_interval: DEFAULT_BUSY_YIELD_INTERVAL,
        }
    }
}

impl CqReactorConfig {
    pub fn validate(&self) -> RdmaResult<()> {
        if self.max_poll_batch == 0 || self.max_poll_batch > MAX_CQ_BATCH_SIZE {
            return Err(RdmaError::InvalidToken(format!(
                "cq_reactor max_poll_batch ({}) must be in 1..={}",
                self.max_poll_batch, MAX_CQ_BATCH_SIZE
            )));
        }
        if self.busy_yield_interval == 0 {
            return Err(RdmaError::InvalidToken(
                "cq_reactor busy_yield_interval must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

/// Completion event produced by a [`CqSource`].
#[derive(Debug)]
pub enum CqEvent {
    /// Completed RDMA WR carrying its packed 64-bit `wr_id` and status.
    WorkCompletion { wr_id: u64, result: RdmaResult<()> },
    /// Received `0B SEND_WITH_IMM` event targeting `(endpoint_idx, generation_tag)`.
    RecvImm {
        endpoint_idx: u32,
        generation_tag: u16,
        imm_data: u32,
    },
}

/// Boxed notification wait future used only when the reactor transitions to [`ReactorPhase::Sleep`].
pub type CqNotifyFuture<'a> = Pin<Box<dyn Future<Output = RdmaResult<()>> + Send + 'a>>;

/// Transport-agnostic CQ polling and interrupt-notification interface.
///
/// Sleep transitions rely on a strict 4-step race-free protocol:
/// 1. [`Self::arm_notification`] arms completion events before the final check.
/// 2. [`Self::poll_batch`] re-checks for completions that arrived before arming took effect.
/// 3. [`Self::wait_notified`] suspends asynchronously until the completion channel signals.
/// 4. [`Self::ack_notification`] drains/acknowledges the channel event before polling resumes.
///
/// # Notification Retention Contract
/// Implementations MUST retain any notification triggered at or after [`Self::arm_notification`]
/// until it is either consumed by [`Self::wait_notified`] (even if triggered between Step 2's
/// empty `poll_batch` returning `0` and Step 3 constructing/polling `wait_notified()`) or
/// explicitly cleared by [`Self::try_ack_notification`]. Level-triggered readiness FDs (such as
/// [`unix_fd::AsyncChannelFd`] over `ibv_comp_channel`) and permit-retaining primitives (such as
/// `tokio::sync::Notify::notify_one`) satisfy this contract; lossy edge-triggered broadcasts
/// created lazily inside `wait_notified()` MUST NOT be used.
pub trait CqSource: Send + Sync {
    /// Harvests up to `max_batch` ready completions into `out` and returns the number pushed.
    fn poll_batch(&self, out: &mut Vec<CqEvent>, max_batch: usize) -> RdmaResult<usize>;

    /// Hint of currently uncompleted WRs expecting CQEs (used for adaptive spin budgeting).
    fn in_flight_count(&self) -> usize;

    /// Step 1: enables completion-channel interrupt delivery before the re-check poll.
    fn arm_notification(&self) -> RdmaResult<()>;

    /// Step 3: suspends until an armed completion notification fires.
    fn wait_notified(&self) -> CqNotifyFuture<'_>;

    /// Step 4: acknowledges/drains channel events after [`Self::wait_notified`] completes. Defaults
    /// to calling [`Self::try_ack_notification`].
    fn ack_notification(&self) -> RdmaResult<()> {
        self.try_ack_notification()
    }

    /// Required non-blocking notification cleanup called when post-arm `poll_batch` catches ready
    /// CQEs OR when [`CqReactor`] exits Step 3 via shutdown, error, or async task cancellation
    /// (`PendingAckGuard::drop`). Sources that need no acknowledgement MUST explicitly return
    /// `Ok(())` rather than silently inheriting a default no-op alongside a custom `ack_notification`.
    fn try_ack_notification(&self) -> RdmaResult<()>;
}

/// Point-in-time snapshot of [`CqReactor`] timers and event counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CqReactorStats {
    pub current_phase: ReactorPhase,
    pub poll_ns: u64,
    pub spin_ns: u64,
    pub sleep_ns: u64,
    pub cqe_total: u64,
    pub batches_total: u64,
    pub arm_total: u64,
    pub race_caught_recheck_total: u64,
    pub wakeups_total: u64,
    pub errors_total: u64,
}

impl CqReactorStats {
    pub fn poll_seconds(&self) -> f64 {
        (self.poll_ns as f64) / 1e9
    }

    pub fn spin_seconds(&self) -> f64 {
        (self.spin_ns as f64) / 1e9
    }

    pub fn sleep_seconds(&self) -> f64 {
        (self.sleep_ns as f64) / 1e9
    }
}

struct PhaseTiming {
    active: bool,
    phase: ReactorPhase,
    entered_at: Instant,
    poll_ns: u64,
    spin_ns: u64,
    sleep_ns: u64,
}

impl PhaseTiming {
    fn new() -> Self {
        Self {
            active: false,
            phase: ReactorPhase::Poll,
            entered_at: Instant::now(),
            poll_ns: 0,
            spin_ns: 0,
            sleep_ns: 0,
        }
    }

    fn start(&mut self) {
        self.active = true;
        self.phase = ReactorPhase::Poll;
        self.entered_at = Instant::now();
    }

    fn freeze(&mut self) {
        if !self.active {
            return;
        }
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.entered_at);
        self.add_elapsed(elapsed);
        self.entered_at = now;
        self.active = false;
    }

    fn add_elapsed(&mut self, elapsed: Duration) {
        let ns = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        match self.phase {
            ReactorPhase::Poll => self.poll_ns = self.poll_ns.saturating_add(ns),
            ReactorPhase::Spin => self.spin_ns = self.spin_ns.saturating_add(ns),
            ReactorPhase::Sleep => self.sleep_ns = self.sleep_ns.saturating_add(ns),
        }
    }

    fn transition(&mut self, next: ReactorPhase) {
        if !self.active || self.phase == next {
            return;
        }
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.entered_at);
        self.add_elapsed(elapsed);
        self.phase = next;
        self.entered_at = now;
    }

    fn snapshot(&self) -> (ReactorPhase, u64, u64, u64) {
        let live_ns = if self.active {
            Instant::now()
                .saturating_duration_since(self.entered_at)
                .as_nanos()
                .min(u64::MAX as u128) as u64
        } else {
            0
        };
        let mut poll_ns = self.poll_ns;
        let mut spin_ns = self.spin_ns;
        let mut sleep_ns = self.sleep_ns;
        match self.phase {
            ReactorPhase::Poll => poll_ns = poll_ns.saturating_add(live_ns),
            ReactorPhase::Spin => spin_ns = spin_ns.saturating_add(live_ns),
            ReactorPhase::Sleep => sleep_ns = sleep_ns.saturating_add(live_ns),
        }
        (self.phase, poll_ns, spin_ns, sleep_ns)
    }
}

struct ReactorRunGuard<'a> {
    inner: &'a CqReactorInner,
}

impl Drop for ReactorRunGuard<'_> {
    fn drop(&mut self) {
        self.inner.timing.lock().freeze();
    }
}

struct CqReactorInner {
    config: CqReactorConfig,
    shutdown: AtomicBool,
    shutdown_notify: Notify,
    timing: Mutex<PhaseTiming>,
    cqe_total: AtomicU64,
    batches_total: AtomicU64,
    arm_total: AtomicU64,
    race_caught_recheck_total: AtomicU64,
    wakeups_total: AtomicU64,
    errors_total: AtomicU64,
}

impl CqReactorInner {
    fn set_phase(&self, local_phase: &mut ReactorPhase, next: ReactorPhase) {
        if *local_phase != next {
            self.timing.lock().transition(next);
            *local_phase = next;
        }
    }

    fn record_batch(&self, count: usize) {
        self.cqe_total.fetch_add(count as u64, Ordering::Relaxed);
        self.batches_total.fetch_add(1, Ordering::Relaxed);
    }

    fn stats(&self) -> CqReactorStats {
        let (current_phase, poll_ns, spin_ns, sleep_ns) = self.timing.lock().snapshot();
        CqReactorStats {
            current_phase,
            poll_ns,
            spin_ns,
            sleep_ns,
            cqe_total: self.cqe_total.load(Ordering::Acquire),
            batches_total: self.batches_total.load(Ordering::Acquire),
            arm_total: self.arm_total.load(Ordering::Acquire),
            race_caught_recheck_total: self.race_caught_recheck_total.load(Ordering::Acquire),
            wakeups_total: self.wakeups_total.load(Ordering::Acquire),
            errors_total: self.errors_total.load(Ordering::Acquire),
        }
    }
}

/// Control handle to stop or inspect a running [`CqReactor`].
#[derive(Clone)]
pub struct CqReactorHandle {
    inner: Arc<CqReactorInner>,
}

impl CqReactorHandle {
    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.shutdown_notify.notify_waiters();
    }

    pub fn is_shutdown_requested(&self) -> bool {
        self.inner.shutdown.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> CqReactorStats {
        self.inner.stats()
    }
}

/// Adaptive 3-mode RDMA completion pump (`poll -> spin -> 4-step race-free sleep`).
pub struct CqReactor {
    inner: Arc<CqReactorInner>,
}

impl CqReactor {
    pub fn new(config: CqReactorConfig) -> RdmaResult<Self> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(CqReactorInner {
                config,
                shutdown: AtomicBool::new(false),
                shutdown_notify: Notify::new(),
                timing: Mutex::new(PhaseTiming::new()),
                cqe_total: AtomicU64::new(0),
                batches_total: AtomicU64::new(0),
                arm_total: AtomicU64::new(0),
                race_caught_recheck_total: AtomicU64::new(0),
                wakeups_total: AtomicU64::new(0),
                errors_total: AtomicU64::new(0),
            }),
        })
    }

    pub fn handle(&self) -> CqReactorHandle {
        CqReactorHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn stats(&self) -> CqReactorStats {
        self.inner.stats()
    }
}

struct GuardedBatch(Vec<CqEvent>);

impl GuardedBatch {
    fn clear_guarded(&mut self) {
        if !self.0.is_empty() {
            let _cq_guard = CqThreadDispatchGuard::enter();
            self.0.clear();
        }
    }
}

impl Drop for GuardedBatch {
    fn drop(&mut self) {
        self.clear_guarded();
    }
}

struct GuardedNotifyFuture<'a> {
    fut: Option<CqNotifyFuture<'a>>,
}

impl<'a> GuardedNotifyFuture<'a> {
    fn new<S: CqSource + ?Sized>(source: &'a S) -> Self {
        let _cq_guard = CqThreadDispatchGuard::enter();
        Self {
            fut: Some(source.wait_notified()),
        }
    }
}

impl Drop for GuardedNotifyFuture<'_> {
    fn drop(&mut self) {
        if let Some(fut) = self.fut.take() {
            let _cq_guard = CqThreadDispatchGuard::enter();
            drop(fut);
        }
    }
}

impl Future for GuardedNotifyFuture<'_> {
    type Output = RdmaResult<()>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let _cq_guard = CqThreadDispatchGuard::enter();
        match self.fut.as_mut() {
            Some(fut) => fut.as_mut().poll(cx),
            None => std::task::Poll::Ready(Ok(())),
        }
    }
}

struct GuardedRunInputs<S: CqSource + ?Sized, F> {
    source: Option<Arc<S>>,
    dispatch: Option<F>,
}

impl<S: CqSource + ?Sized, F> Drop for GuardedRunInputs<S, F> {
    fn drop(&mut self) {
        let _cq_guard = CqThreadDispatchGuard::enter();
        drop(self.dispatch.take());
        drop(self.source.take());
    }
}

impl CqReactor {
    /// Runs the reactor loop against `source`, invoking `dispatch` for each non-empty CQE batch
    /// until [`CqReactorHandle::shutdown`] is requested or `source` returns an error.
    pub fn run<S, F>(self, source: Arc<S>, dispatch: F) -> impl Future<Output = RdmaResult<()>>
    where
        S: CqSource + ?Sized,
        F: FnMut(&[CqEvent]),
    {
        let inputs = GuardedRunInputs {
            source: Some(source),
            dispatch: Some(dispatch),
        };
        async move {
            self.inner.timing.lock().start();
            let _run_guard = ReactorRunGuard { inner: &self.inner };
            let mut inputs = inputs;
            let cfg = self.inner.config;
            let max_batch = cfg.max_poll_batch;
            let spin_grace = Duration::from_micros(cfg.spin_grace_us);
            let mut batch = GuardedBatch(Vec::with_capacity(max_batch));
            let mut local_phase = ReactorPhase::Poll;
            let mut coop_iters = 0usize;
            let mut recently_active = false;
            let mut busy_spinning = false;
            let source_ref = inputs.source.as_ref().expect("source present during run");
            let dispatch_slot = &mut inputs.dispatch;
            let mut guarded_dispatch = |batch: &mut GuardedBatch| {
                let _cq_guard = CqThreadDispatchGuard::enter();
                (dispatch_slot.as_mut().expect("dispatch present during run"))(&batch.0);
                batch.0.clear();
            };
            let dispatch = &mut guarded_dispatch;

            loop {
                if self.inner.shutdown.load(Ordering::Acquire) {
                    return Ok(());
                }

                // Active poll phase; stay in Spin without lock/clock churn across empty Busy polls.
                if !busy_spinning {
                    self.inner.set_phase(&mut local_phase, ReactorPhase::Poll);
                }
                let polled = {
                    let _cq_guard = CqThreadDispatchGuard::enter();
                    batch.0.clear();
                    match source_ref.poll_batch(&mut batch.0, max_batch) {
                        Ok(n) => n,
                        Err(err) => {
                            drop(_cq_guard);
                            if !batch.0.is_empty() {
                                self.flush_partial_batch(&mut batch, &mut local_phase, dispatch);
                            }
                            self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Err(err);
                        }
                    }
                };
                if polled > 0 {
                    debug_assert_eq!(polled, batch.0.len());
                    self.inner.set_phase(&mut local_phase, ReactorPhase::Poll);
                    busy_spinning = false;
                    self.inner.record_batch(batch.0.len());
                    dispatch(&mut batch);
                    recently_active = true;
                    coop_iters += 1;
                    if coop_iters >= cfg.busy_yield_interval {
                        coop_iters = 0;
                        tokio::task::yield_now().await;
                    }
                    continue;
                }

                match cfg.poll_mode {
                    PollMode::Busy => {
                        self.inner.set_phase(&mut local_phase, ReactorPhase::Spin);
                        busy_spinning = true;
                        std::hint::spin_loop();
                        coop_iters += 1;
                        if coop_iters >= cfg.busy_yield_interval {
                            coop_iters = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                    PollMode::Event => {
                        match self
                            .run_race_free_sleep(
                                source_ref.as_ref(),
                                &mut batch,
                                max_batch,
                                &mut local_phase,
                                dispatch,
                            )
                            .await?
                        {
                            SleepOutcome::Shutdown => return Ok(()),
                            SleepOutcome::CaughtOnRecheck => {
                                recently_active = true;
                            }
                            SleepOutcome::SleptAndWoke => {
                                recently_active = false;
                            }
                        }
                        coop_iters += 1;
                        if coop_iters >= cfg.busy_yield_interval {
                            coop_iters = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                    PollMode::Adaptive => {
                        let in_flight = !spin_grace.is_zero() && {
                            let _cq_guard = CqThreadDispatchGuard::enter();
                            source_ref.in_flight_count() > 0
                        };
                        let spin_budget = if spin_grace.is_zero() {
                            Duration::ZERO
                        } else if in_flight {
                            spin_grace
                        } else if recently_active {
                            Duration::from_nanos((spin_grace.as_nanos() / 4).max(1) as u64)
                        } else {
                            Duration::ZERO
                        };
                        if !spin_budget.is_zero() {
                            self.inner.set_phase(&mut local_phase, ReactorPhase::Spin);
                            let spin_start = Instant::now();
                            let mut got_work = false;
                            while spin_start.elapsed() < spin_budget {
                                if self.inner.shutdown.load(Ordering::Acquire) {
                                    return Ok(());
                                }
                                std::hint::spin_loop();
                                let n = {
                                    let _cq_guard = CqThreadDispatchGuard::enter();
                                    batch.0.clear();
                                    match source_ref.poll_batch(&mut batch.0, max_batch) {
                                        Ok(n) => n,
                                        Err(err) => {
                                            drop(_cq_guard);
                                            if !batch.0.is_empty() {
                                                self.flush_partial_batch(
                                                    &mut batch,
                                                    &mut local_phase,
                                                    dispatch,
                                                );
                                            }
                                            self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                                            return Err(err);
                                        }
                                    }
                                };
                                if n > 0 {
                                    debug_assert_eq!(n, batch.0.len());
                                    self.inner.set_phase(&mut local_phase, ReactorPhase::Poll);
                                    self.inner.record_batch(batch.0.len());
                                    dispatch(&mut batch);
                                    recently_active = true;
                                    got_work = true;
                                    break;
                                }
                                coop_iters += 1;
                                if coop_iters >= cfg.busy_yield_interval {
                                    coop_iters = 0;
                                    tokio::task::yield_now().await;
                                }
                            }
                            if got_work {
                                coop_iters += 1;
                                if coop_iters >= cfg.busy_yield_interval {
                                    coop_iters = 0;
                                    tokio::task::yield_now().await;
                                }
                                continue;
                            }
                        }

                        match self
                            .run_race_free_sleep(
                                source_ref.as_ref(),
                                &mut batch,
                                max_batch,
                                &mut local_phase,
                                dispatch,
                            )
                            .await?
                        {
                            SleepOutcome::Shutdown => return Ok(()),
                            SleepOutcome::CaughtOnRecheck => {
                                recently_active = true;
                            }
                            SleepOutcome::SleptAndWoke => {
                                recently_active = false;
                            }
                        }
                        coop_iters += 1;
                        if coop_iters >= cfg.busy_yield_interval {
                            coop_iters = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                }
            }
        }
    }

    fn flush_partial_batch<F>(
        &self,
        batch: &mut GuardedBatch,
        local_phase: &mut ReactorPhase,
        dispatch: &mut F,
    ) where
        F: FnMut(&mut GuardedBatch),
    {
        self.inner.set_phase(local_phase, ReactorPhase::Poll);
        self.inner.record_batch(batch.0.len());
        dispatch(batch);
    }

    /// Executes the 4-step 3FS race-free notification sleep protocol.
    async fn run_race_free_sleep<S, F>(
        &self,
        source: &S,
        batch: &mut GuardedBatch,
        max_batch: usize,
        local_phase: &mut ReactorPhase,
        dispatch: &mut F,
    ) -> RdmaResult<SleepOutcome>
    where
        S: CqSource + ?Sized,
        F: FnMut(&mut GuardedBatch),
    {
        if self.inner.shutdown.load(Ordering::Acquire) {
            return Ok(SleepOutcome::Shutdown);
        }

        // Step 1: arm notification BEFORE the re-check poll. Keep a Drop cleanup guard armed so any
        // future cancellation/abort or early return still drains partially consumed events.
        self.inner.set_phase(local_phase, ReactorPhase::Poll);
        if let Err(err) = {
            let _cq_guard = CqThreadDispatchGuard::enter();
            source.arm_notification()
        } {
            self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
            return Err(err);
        }
        let mut ack_guard = PendingAckGuard {
            source,
            errors_total: &self.inner.errors_total,
            armed: true,
        };
        self.inner.arm_total.fetch_add(1, Ordering::Relaxed);

        // Step 2: mandatory post-arm `poll_batch` re-check to close the arm-vs-completion race.
        let rechecked = {
            let _cq_guard = CqThreadDispatchGuard::enter();
            batch.0.clear();
            match source.poll_batch(&mut batch.0, max_batch) {
                Ok(n) => n,
                Err(err) => {
                    drop(_cq_guard);
                    if !batch.0.is_empty() {
                        self.flush_partial_batch(batch, local_phase, dispatch);
                    }
                    self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
            }
        };
        if rechecked > 0 {
            debug_assert_eq!(rechecked, batch.0.len());
            self.inner
                .race_caught_recheck_total
                .fetch_add(1, Ordering::Relaxed);
            self.inner.record_batch(batch.0.len());
            dispatch(batch);
            if let Err(err) = try_ack_with_retry(source) {
                ack_guard.disarm();
                self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
            ack_guard.disarm();
            return Ok(SleepOutcome::CaughtOnRecheck);
        }

        // Step 3: async wait on notification channel OR shutdown.
        self.inner.set_phase(local_phase, ReactorPhase::Sleep);
        let notified_fut = self.inner.shutdown_notify.notified();
        tokio::pin!(notified_fut);
        if self.inner.shutdown.load(Ordering::Acquire) {
            if let Err(err) = try_ack_with_retry(source) {
                ack_guard.disarm();
                self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
            ack_guard.disarm();
            return Ok(SleepOutcome::Shutdown);
        }
        let mut wait_fut = GuardedNotifyFuture::new(source);
        let wait_res = tokio::select! {
            biased;
            _ = &mut notified_fut => {
                drop(wait_fut);
                if let Err(err) = try_ack_with_retry(source) {
                    ack_guard.disarm();
                    self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                ack_guard.disarm();
                return Ok(SleepOutcome::Shutdown);
            }
            res = &mut wait_fut => res,
        };
        drop(wait_fut);

        match wait_res {
            Ok(()) => {
                // Account notification acknowledgement and follow-up work to Poll, not Sleep.
                self.inner.set_phase(local_phase, ReactorPhase::Poll);
                self.inner.wakeups_total.fetch_add(1, Ordering::Relaxed);
                // Step 4: keep `PendingAckGuard` armed until `ack_notification()` succeeds so
                // failures (such as `Interrupted`) still perform non-blocking `try_ack_notification()`.
                if let Err(err) = {
                    let _cq_guard = CqThreadDispatchGuard::enter();
                    source.ack_notification()
                } {
                    self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Err(err);
                }
                ack_guard.disarm();
                if self.inner.shutdown.load(Ordering::Acquire) {
                    Ok(SleepOutcome::Shutdown)
                } else {
                    Ok(SleepOutcome::SleptAndWoke)
                }
            }
            Err(err) => {
                // Guard runs `try_ack_notification()` on drop to reclaim partially consumed events.
                self.inner.errors_total.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }
}

fn try_ack_with_retry<S: CqSource + ?Sized>(source: &S) -> RdmaResult<()> {
    const MAX_INTERRUPTED_ACK_RETRIES: usize = 16;
    let _cq_guard = CqThreadDispatchGuard::enter();
    let mut attempts = 0usize;
    loop {
        match source.try_ack_notification() {
            Ok(()) => return Ok(()),
            Err(RdmaError::Io(ref io_err))
                if io_err.kind() == std::io::ErrorKind::Interrupted
                    && attempts < MAX_INTERRUPTED_ACK_RETRIES =>
            {
                attempts += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

struct PendingAckGuard<'a, S: CqSource + ?Sized> {
    source: &'a S,
    errors_total: &'a AtomicU64,
    armed: bool,
}

impl<S: CqSource + ?Sized> PendingAckGuard<'_, S> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<S: CqSource + ?Sized> Drop for PendingAckGuard<'_, S> {
    fn drop(&mut self) {
        if self.armed {
            let _cq_guard = CqThreadDispatchGuard::enter();
            if try_ack_with_retry(self.source).is_err() {
                self.errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

enum SleepOutcome {
    Shutdown,
    CaughtOnRecheck,
    SleptAndWoke,
}

/// Callback sink invoked when a CQE carries incoming `SEND_WITH_IMM`.
pub type ImmDispatchFn = Arc<dyn Fn(ImmEvent) + Send + Sync>;

/// Non-reusable capability handle returned by [`CqDispatcher::register_imm_sink`] and
/// [`CqDispatcher::try_register_imm_sink`].
///
/// Passing this handle to [`CqDispatcher::unregister_imm_sink`] binds unregistration to a
/// monotonic 64-bit registration epoch (`reg_epoch`), preventing delayed teardown closures from
/// accidentally unregistering a recycled endpoint registration with the same `(endpoint_idx,
/// generation_tag)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImmRegistration {
    endpoint_idx: u32,
    generation_tag: u16,
    reg_epoch: u64,
}

impl ImmRegistration {
    pub fn endpoint_idx(&self) -> u32 {
        self.endpoint_idx
    }

    pub fn generation_tag(&self) -> u16 {
        self.generation_tag
    }
}

static NEXT_IMM_REG_EPOCH: AtomicU64 = AtomicU64::new(1);

struct ImmSlotCell {
    ptr: AtomicPtr<ImmSlot>,
    active_epoch: AtomicUsize,
    entering: [AtomicUsize; 2],
    unregister_lock: Mutex<()>,
    max_gen_plus_one: AtomicU32,
    reset_epoch: AtomicU64,
}

struct ImmRegistryState {
    last_generations: Box<[Option<u16>]>,
}

const DEFAULT_MAX_OUTSTANDING_SLOTS: usize = 1024;
const DEFAULT_MAX_ENDPOINT_SLOTS: usize = 4096;

struct ImmSlot {
    generation_tag: u16,
    reg_epoch: u64,
    sink: ImmDispatchFn,
    refs: AtomicUsize,
}

struct SnapshotSlotPtr {
    ptr: NonNull<ImmSlot>,
    endpoint_idx: usize,
}

// SAFETY: `SnapshotSlotPtr` transfers unique ownership (`refs == 0`) of an `ImmSlot` whose
// `sink` is `Send + Sync` to the background reaper thread.
unsafe impl Send for SnapshotSlotPtr {}

struct ReaperControl {
    outstanding: AtomicUsize,
    max_outstanding: usize,
    closed: AtomicBool,
    pending_notify: AtomicBool,
    endpoint_teardowns: Box<[AtomicUsize]>,
    wait_lock: std::sync::Mutex<()>,
    wait_cv: std::sync::Condvar,
}

impl ReaperControl {
    fn new(max_outstanding: usize, max_endpoints: usize) -> Self {
        let endpoint_teardowns = (0..max_endpoints)
            .map(|_| AtomicUsize::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            outstanding: AtomicUsize::new(0),
            max_outstanding: max_outstanding.max(1),
            closed: AtomicBool::new(false),
            pending_notify: AtomicBool::new(false),
            endpoint_teardowns,
            wait_lock: std::sync::Mutex::new(()),
            wait_cv: std::sync::Condvar::new(),
        }
    }

    fn try_reserve(&self) -> bool {
        loop {
            let cur = self.outstanding.load(Ordering::Acquire);
            if cur >= self.max_outstanding {
                return false;
            }
            if self
                .outstanding
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Exact serialized wakeup for non-CQ callers (`release_one`, `register_imm_sink`, close).
    fn notify_waiters(&self) {
        let _guard = self.wait_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.pending_notify.store(false, Ordering::SeqCst);
        self.wait_cv.notify_all();
    }

    /// Non-blocking wakeup hint used exclusively by `try_register_imm_sink`: sets
    /// `pending_notify` before `try_lock()`, and `wait_timeout` bounds recovery if a concurrent
    /// waiter sat in the narrow window right before `Condvar::wait_timeout`.
    fn try_notify_waiters(&self) {
        self.pending_notify.store(true, Ordering::SeqCst);
        if let Ok(_guard) = self.wait_lock.try_lock() {
            self.pending_notify.store(false, Ordering::SeqCst);
            self.wait_cv.notify_all();
        }
    }

    fn release_one(&self) {
        self.outstanding.fetch_sub(1, Ordering::AcqRel);
        self.notify_waiters();
    }

    /// Consumes an already-reserved token (`outstanding` unchanged while queued; reaper decrements
    /// `endpoint_teardowns[endpoint_idx]` after `free_slot_isolated` and then calls `release_one()`).
    fn enqueue_reserved(
        &self,
        tx: &std::sync::mpsc::Sender<SnapshotSlotPtr>,
        ptr: NonNull<ImmSlot>,
        endpoint_idx: usize,
    ) {
        if let Err(err) = tx.send(SnapshotSlotPtr { ptr, endpoint_idx }) {
            let ep_idx = err.0.endpoint_idx;
            unsafe {
                free_slot_isolated(err.0.ptr.as_ptr());
            }
            self.endpoint_teardowns[ep_idx].fetch_sub(1, Ordering::AcqRel);
            self.release_one();
        }
    }

    fn reserve_for_register_while<F>(&self, is_eligible: F) -> bool
    where
        F: Fn() -> bool,
    {
        if !is_eligible() {
            return false;
        }
        if self.try_reserve() {
            return true;
        }
        if is_in_cq_dispatch() || is_in_reaper_thread() || is_in_inline_sink_drop() {
            return false;
        }
        let mut guard = self.wait_lock.lock().unwrap_or_else(|e| e.into_inner());
        while !self.closed.load(Ordering::Acquire) {
            self.pending_notify.store(false, Ordering::SeqCst);
            if !is_eligible() {
                if self.pending_notify.swap(false, Ordering::SeqCst) {
                    self.wait_cv.notify_all();
                }
                return false;
            }
            if self.try_reserve() {
                if self.pending_notify.swap(false, Ordering::SeqCst) {
                    self.wait_cv.notify_all();
                }
                return true;
            }
            if self.pending_notify.swap(false, Ordering::SeqCst) {
                self.wait_cv.notify_all();
                continue;
            }
            // `release_one()` uses `notify_waiters()` (exact mutex-serialized wake); the bounded
            // timeout only covers the tiny `try_notify_waiters()` window from `try_register`.
            let (next_guard, _) = self
                .wait_cv
                .wait_timeout(guard, Duration::from_millis(5))
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
        false
    }

    #[cfg(test)]
    fn outstanding_count(&self) -> usize {
        self.outstanding.load(Ordering::Acquire)
    }
}

struct ReaperLoopCloseGuard(Arc<ReaperControl>);

impl Drop for ReaperLoopCloseGuard {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.notify_waiters();
    }
}

struct ReaperThreadFlagGuard(bool);

impl ReaperThreadFlagGuard {
    fn enter() -> Self {
        let prev = IN_REAPER_THREAD.with(|flag| flag.replace(true));
        Self(prev)
    }
}

impl Drop for ReaperThreadFlagGuard {
    fn drop(&mut self) {
        IN_REAPER_THREAD.with(|flag| flag.set(self.0));
    }
}

fn snapshot_reaper_loop(rx: std::sync::mpsc::Receiver<SnapshotSlotPtr>, ctrl: Arc<ReaperControl>) {
    let _flag_guard = ReaperThreadFlagGuard::enter();
    let _close_guard = ReaperLoopCloseGuard(Arc::clone(&ctrl));
    while let Ok(item) = rx.recv() {
        let ep_idx = item.endpoint_idx;
        // SAFETY: `SnapshotSlotPtr` transfers exclusive ownership (`refs == 0`) detached from
        // `ImmSlotCell`.
        unsafe {
            free_slot_isolated(item.ptr.as_ptr());
        }
        ctrl.endpoint_teardowns[ep_idx].fetch_sub(1, Ordering::AcqRel);
        ctrl.release_one();
    }
}

pub fn drop_panic_payload_safely(mut payload: Box<dyn std::any::Any + Send>) {
    for _ in 0..8 {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            drop(payload);
        })) {
            Ok(()) => return,
            Err(next) => payload = next,
        }
    }
    std::mem::forget(payload);
}

/// Invokes `waker.wake()` inside a panic firewall and safely disposes of panicking payloads
/// (even payloads whose `Drop` implementation also panics) so callers never unwind.
pub fn wake_waker_isolated(waker: std::task::Waker) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        waker.wake();
    })) {
        drop_panic_payload_safely(payload);
    }
}

fn record_or_drop_panic(
    first_panic: &mut Option<Box<dyn std::any::Any + Send>>,
    payload: Box<dyn std::any::Any + Send>,
) {
    if first_panic.is_none() {
        *first_panic = Some(payload);
    } else {
        drop_panic_payload_safely(payload);
    }
}

fn drop_sink_isolated(sink: ImmDispatchFn) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(sink);
    })) {
        drop_panic_payload_safely(payload);
    }
}

unsafe fn free_slot_isolated(ptr: *mut ImmSlot) {
    // SAFETY: caller guarantees exclusive ownership of `ptr` (`refs == 0` or `&mut CqDispatcher`).
    let slot = unsafe { Box::from_raw(ptr) };
    drop_sink_isolated(slot.sink);
}

thread_local! {
    static CQ_DISPATCH_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static IN_REAPER_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INLINE_SINK_DROP_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn is_in_cq_dispatch() -> bool {
    CQ_DISPATCH_DEPTH.with(|depth| depth.get() > 0)
}

fn is_in_reaper_thread() -> bool {
    IN_REAPER_THREAD.with(|flag| flag.get())
}

fn is_in_inline_sink_drop() -> bool {
    INLINE_SINK_DROP_DEPTH.with(|depth| depth.get() > 0)
}

struct InlineSinkDropGuard;

impl InlineSinkDropGuard {
    fn enter() -> Self {
        INLINE_SINK_DROP_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}

impl Drop for InlineSinkDropGuard {
    fn drop(&mut self) {
        INLINE_SINK_DROP_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

struct CqThreadDispatchGuard;

impl CqThreadDispatchGuard {
    fn enter() -> Self {
        CQ_DISPATCH_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}

impl Drop for CqThreadDispatchGuard {
    fn drop(&mut self) {
        CQ_DISPATCH_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

struct DispatchGuard<'a> {
    active_dispatches: &'a AtomicUsize,
    _thread_guard: CqThreadDispatchGuard,
}

impl<'a> DispatchGuard<'a> {
    fn enter(active_dispatches: &'a AtomicUsize) -> Self {
        active_dispatches.fetch_add(1, Ordering::AcqRel);
        Self {
            active_dispatches,
            _thread_guard: CqThreadDispatchGuard::enter(),
        }
    }
}

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        self.active_dispatches.fetch_sub(1, Ordering::AcqRel);
    }
}

struct PinnedSlot<'a> {
    ptr: NonNull<ImmSlot>,
    endpoint_idx: usize,
    reaper_tx: &'a std::sync::mpsc::Sender<SnapshotSlotPtr>,
    reaper_ctrl: &'a ReaperControl,
}

impl PinnedSlot<'_> {
    fn get(&self) -> &ImmSlot {
        // SAFETY: `self.ptr` was obtained from a live `ImmSlotCell` while `cell.entering > 0`
        // and remains initialized until `PinnedSlot::drop` releases its ref.
        unsafe { self.ptr.as_ref() }
    }
}

impl Drop for PinnedSlot<'_> {
    fn drop(&mut self) {
        let ptr = self.ptr.as_ptr();
        // SAFETY: `self.ptr` retains original `Box::into_raw` provenance from `ImmSlotCell`.
        // Offload final single-slot `ImmSlot` destruction to the background reaper MPSC channel.
        if unsafe { &*ptr }.refs.fetch_sub(1, Ordering::Release) == 1 {
            std::sync::atomic::fence(Ordering::Acquire);
            self.reaper_ctrl
                .enqueue_reserved(self.reaper_tx, self.ptr, self.endpoint_idx);
        }
    }
}

/// Lock-free / O(1) dispatcher connecting [`CqReactor`] events to a [`WaiterTable`] and
/// generation-checked per-endpoint `SEND_WITH_IMM` sinks backed by pre-allocated per-slot
/// atomic cells.
pub struct CqDispatcher {
    waiters: Arc<WaiterTable>,
    slots: Box<[ImmSlotCell]>,
    write_state: Mutex<ImmRegistryState>,
    active_dispatches: AtomicUsize,
    reaper_ctrl: Arc<ReaperControl>,
    reaper_tx: Option<std::sync::mpsc::Sender<SnapshotSlotPtr>>,
    reaper_handle: Option<std::thread::JoinHandle<()>>,
    #[cfg(test)]
    before_write_lock_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    before_capacity_wait_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Drop for CqDispatcher {
    fn drop(&mut self) {
        // Defer remaining active slot sink destruction to our reaper when the last dispatcher
        // owner is dropped during CQ dispatch (so destructors never block sibling CQEs).
        // Otherwise isolate inline destruction so an unwind dropping the last `CqDispatcher`
        // never double-panic aborts if a registered sink's `Drop` also panics.
        let offload_to_reaper = is_in_cq_dispatch();
        for (idx, cell) in self.slots.iter().enumerate() {
            let slot_ptr = cell.ptr.swap(std::ptr::null_mut(), Ordering::SeqCst);
            if !slot_ptr.is_null() {
                if offload_to_reaper {
                    if let (Some(nn), Some(tx)) = (NonNull::new(slot_ptr), self.reaper_tx.as_ref())
                    {
                        self.reaper_ctrl.endpoint_teardowns[idx].fetch_add(1, Ordering::AcqRel);
                        self.reaper_ctrl.enqueue_reserved(tx, nn, idx);
                        continue;
                    }
                }
                let _drop_guard = InlineSinkDropGuard::enter();
                // SAFETY: `&mut self` proves no concurrent readers remain; active slot was never
                // sent to the reaper.
                unsafe {
                    free_slot_isolated(slot_ptr);
                }
            }
        }
        // Close the MPSC channel and drop the handle WITHOUT `.join()`: the reaper drains every
        // queued work item and exits on `Err(RecvError)` without mutual-join deadlock.
        drop(self.reaper_tx.take());
        drop(self.reaper_handle.take());
    }
}

impl CqDispatcher {
    /// Constructs a dispatcher and spawns its dedicated slot-reclamation worker thread,
    /// returning an explicit I/O error if thread creation fails (never silently degrading to
    /// dispatch-thread reclamation).
    pub fn try_new(waiters: Arc<WaiterTable>) -> RdmaResult<Self> {
        Self::try_new_with_limits(
            waiters,
            DEFAULT_MAX_OUTSTANDING_SLOTS,
            DEFAULT_MAX_ENDPOINT_SLOTS,
        )
    }

    #[cfg(test)]
    pub(crate) fn try_new_with_max_outstanding(
        waiters: Arc<WaiterTable>,
        max_outstanding: usize,
    ) -> RdmaResult<Self> {
        Self::try_new_with_limits(waiters, max_outstanding, DEFAULT_MAX_ENDPOINT_SLOTS)
    }

    /// Constructs a dispatcher with explicit limits on active + pending-reclaim slots and the
    /// bounded endpoint-index domain `[0, max_endpoints)`.
    pub fn try_new_with_limits(
        waiters: Arc<WaiterTable>,
        max_outstanding: usize,
        max_endpoints: usize,
    ) -> RdmaResult<Self> {
        let max_domain = (crate::completion::MAX_24BIT as usize) + 1;
        if max_outstanding == 0 || max_outstanding > max_domain {
            return Err(RdmaError::InvalidToken(format!(
                "max_outstanding {max_outstanding} must be in 1..={max_domain}"
            )));
        }
        if max_endpoints == 0 || max_endpoints > max_domain {
            return Err(RdmaError::InvalidToken(format!(
                "max_endpoints {max_endpoints} must be in 1..={max_domain}"
            )));
        }
        let (reaper_tx, reaper_rx) = std::sync::mpsc::channel();
        let reaper_ctrl = Arc::new(ReaperControl::new(max_outstanding, max_endpoints));
        let loop_ctrl = Arc::clone(&reaper_ctrl);
        let reaper_handle = std::thread::Builder::new()
            .name("curvine-rdma-cq-reaper".to_string())
            .spawn(move || snapshot_reaper_loop(reaper_rx, loop_ctrl))
            .map_err(RdmaError::Io)?;
        let slots: Box<[ImmSlotCell]> = (0..max_endpoints)
            .map(|_| ImmSlotCell {
                ptr: AtomicPtr::new(std::ptr::null_mut()),
                active_epoch: AtomicUsize::new(0),
                entering: [AtomicUsize::new(0), AtomicUsize::new(0)],
                unregister_lock: Mutex::new(()),
                max_gen_plus_one: AtomicU32::new(0),
                reset_epoch: AtomicU64::new(0),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let last_generations = vec![None; max_endpoints].into_boxed_slice();
        Ok(Self {
            waiters,
            slots,
            write_state: Mutex::new(ImmRegistryState { last_generations }),
            active_dispatches: AtomicUsize::new(0),
            reaper_ctrl,
            reaper_tx: Some(reaper_tx),
            reaper_handle: Some(reaper_handle),
            #[cfg(test)]
            before_write_lock_hook: Mutex::new(None),
            #[cfg(test)]
            before_capacity_wait_hook: Mutex::new(None),
        })
    }

    pub fn new(waiters: Arc<WaiterTable>) -> Self {
        Self::try_new(waiters).expect("failed to spawn curvine-rdma-cq-reaper thread")
    }

    pub fn waiters(&self) -> &Arc<WaiterTable> {
        &self.waiters
    }

    fn spin_until_zero(counter: &AtomicUsize) {
        let mut spins = 0u32;
        while counter.load(Ordering::SeqCst) > 0 {
            spins = spins.saturating_add(1);
            if spins < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    fn retire_detached_slot(&self, endpoint_idx: usize, old_slot: *mut ImmSlot) {
        if old_slot.is_null() {
            return;
        }
        // SAFETY: `old_slot` came from `Box::into_raw`, is detached from `cell.ptr`, and its
        // pre-swap reader epoch already drained before releasing `unregister_lock`.
        if unsafe { &*old_slot }.refs.fetch_sub(1, Ordering::Release) == 1 {
            std::sync::atomic::fence(Ordering::Acquire);
            if is_in_cq_dispatch() {
                if let (Some(nn), Some(tx)) = (NonNull::new(old_slot), self.reaper_tx.as_ref()) {
                    self.reaper_ctrl.enqueue_reserved(tx, nn, endpoint_idx);
                    return;
                }
            }
            // Release this slot's capacity reservation BEFORE invoking its synchronous destructor
            // so a destructor that re-registers immediately reclaims its own slot token instead
            // of deadlocking against itself. Keep `endpoint_teardowns[endpoint_idx]` elevated
            // until the destructor finishes so `reset_endpoint_after_verified_cq_drain` cannot
            // allow recycled generations while an older destructor is still running.
            self.reaper_ctrl.release_one();
            let _drop_guard = InlineSinkDropGuard::enter();
            unsafe {
                free_slot_isolated(old_slot);
            }
            self.reaper_ctrl.endpoint_teardowns[endpoint_idx].fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn pin_slot(&self, endpoint_idx: u32) -> Option<PinnedSlot<'_>> {
        let cell = self.slots.get(endpoint_idx as usize)?;
        // Revalidate `active_epoch` after publishing `entering[epoch] > 0` so a paused reader
        // cannot increment an old epoch bucket and then observe a newly registered slot in the
        // flipped epoch without `unregister_imm_sink` waiting for this reader.
        let epoch = loop {
            let e = cell.active_epoch.load(Ordering::SeqCst) & 1;
            cell.entering[e].fetch_add(1, Ordering::SeqCst);
            if (cell.active_epoch.load(Ordering::SeqCst) & 1) == e {
                break e;
            }
            cell.entering[e].fetch_sub(1, Ordering::SeqCst);
        };
        let slot_ptr = cell.ptr.load(Ordering::SeqCst);
        let pinned = NonNull::new(slot_ptr).map(|nn| {
            // SAFETY: `cell.entering[epoch] > 0` prevents writers from releasing `slot_ptr`'s ref.
            unsafe { nn.as_ref() }.refs.fetch_add(1, Ordering::SeqCst);
            PinnedSlot {
                ptr: nn,
                endpoint_idx: endpoint_idx as usize,
                reaper_tx: self
                    .reaper_tx
                    .as_ref()
                    .expect("reaper_tx live while dispatcher alive"),
                reaper_ctrl: &self.reaper_ctrl,
            }
        });
        cell.entering[epoch].fetch_sub(1, Ordering::SeqCst);
        pinned
    }

    fn is_slot_eligible(
        slots: &[ImmSlotCell],
        state: &ImmRegistryState,
        endpoint_idx: u32,
        generation_tag: u16,
    ) -> bool {
        let idx = endpoint_idx as usize;
        let Some(cell) = slots.get(idx) else {
            return false;
        };
        let vacant = cell.ptr.load(Ordering::Relaxed).is_null();
        let fresh_generation = state.last_generations[idx].is_none_or(|prev| generation_tag > prev);
        vacant && fresh_generation
    }

    fn is_slot_eligible_lockfree(
        slots: &[ImmSlotCell],
        endpoint_idx: u32,
        generation_tag: u16,
    ) -> bool {
        let Some(cell) = slots.get(endpoint_idx as usize) else {
            return false;
        };
        let vacant = cell.ptr.load(Ordering::SeqCst).is_null();
        let fresh_generation =
            cell.max_gen_plus_one.load(Ordering::Acquire) < (generation_tag as u32) + 1;
        vacant && fresh_generation
    }

    fn install_imm_slot_locked(
        slots: &[ImmSlotCell],
        state: &mut ImmRegistryState,
        endpoint_idx: u32,
        generation_tag: u16,
        sink: ImmDispatchFn,
    ) -> ImmRegistration {
        let idx = endpoint_idx as usize;
        let reg_epoch = NEXT_IMM_REG_EPOCH.fetch_add(1, Ordering::Relaxed);
        state.last_generations[idx] = Some(generation_tag);
        slots[idx]
            .max_gen_plus_one
            .store((generation_tag as u32) + 1, Ordering::Release);
        let new_slot = Box::into_raw(Box::new(ImmSlot {
            generation_tag,
            reg_epoch,
            sink,
            refs: AtomicUsize::new(1),
        }));
        slots[idx].ptr.store(new_slot, Ordering::SeqCst);
        ImmRegistration {
            endpoint_idx,
            generation_tag,
            reg_epoch,
        }
    }

    /// Strictly non-blocking registration for `endpoint_idx`: never waits on the reclamation
    /// budget, waiter condition lock, concurrent dispatch on other endpoints, or writer mutex
    /// contention (`try_lock`), never drops `sink` internally, and returns `Err(original_sink)`
    /// on any rejection.
    pub fn try_register_imm_sink(
        &self,
        endpoint_idx: u32,
        generation_tag: u16,
        sink: ImmDispatchFn,
    ) -> Result<ImmRegistration, ImmDispatchFn> {
        if (endpoint_idx as usize) >= self.slots.len() {
            return Err(sink);
        }
        let reg = {
            let Some(mut state) = self.write_state.try_lock() else {
                return Err(sink);
            };
            if !Self::is_slot_eligible(&self.slots, &state, endpoint_idx, generation_tag)
                || !self.reaper_ctrl.try_reserve()
            {
                return Err(sink);
            }
            Self::install_imm_slot_locked(
                &self.slots,
                &mut state,
                endpoint_idx,
                generation_tag,
                sink,
            )
        };
        self.reaper_ctrl.try_notify_waiters();
        Ok(reg)
    }

    /// Registers an IMM sink for `endpoint_idx` only when `endpoint_idx` is within the bounded
    /// domain, the slot is currently vacant, AND `generation_tag` strictly exceeds any previously
    /// retired generation for that endpoint.
    ///
    /// Rejects ineligible/stale registrations immediately before checking backpressure, re-checks
    /// eligibility AND endpoint reset epoch while waiting on capacity so competing callers or
    /// invalidated stale waits bail out instead of hijacking a recycled endpoint, delegates to
    /// non-blocking [`Self::try_register_imm_sink`] on CQ, reaper, or inline teardown stacks, and
    /// returns `Err(original_sink)` on rejection without dropping `sink` internally.
    pub fn register_imm_sink(
        &self,
        endpoint_idx: u32,
        generation_tag: u16,
        sink: ImmDispatchFn,
    ) -> Result<ImmRegistration, ImmDispatchFn> {
        let idx = endpoint_idx as usize;
        if idx >= self.slots.len() {
            return Err(sink);
        }
        if is_in_cq_dispatch() || is_in_reaper_thread() || is_in_inline_sink_drop() {
            return self.try_register_imm_sink(endpoint_idx, generation_tag, sink);
        }
        // Capture `reset_epoch` BEFORE acquiring `write_state` so any caller queued behind a
        // concurrent `reset_endpoint_after_verified_cq_drain` observes the reset and aborts cleanly
        // instead of claiming the recycled endpoint with a pre-reset generation.
        let observed_reset_epoch = self.slots[idx].reset_epoch.load(Ordering::Acquire);
        #[cfg(test)]
        if let Some(hook) = self.before_write_lock_hook.lock().take() {
            hook();
        }
        {
            let mut state = self.write_state.lock();
            if self.slots[idx].reset_epoch.load(Ordering::Acquire) != observed_reset_epoch
                || !Self::is_slot_eligible(&self.slots, &state, endpoint_idx, generation_tag)
            {
                return Err(sink);
            }
            if self.reaper_ctrl.try_reserve() {
                let reg = Self::install_imm_slot_locked(
                    &self.slots,
                    &mut state,
                    endpoint_idx,
                    generation_tag,
                    sink,
                );
                drop(state);
                self.reaper_ctrl.notify_waiters();
                return Ok(reg);
            }
        }
        #[cfg(test)]
        if let Some(hook) = self.before_capacity_wait_hook.lock().take() {
            hook();
        }
        if !self.reaper_ctrl.reserve_for_register_while(|| {
            Self::is_slot_eligible_lockfree(&self.slots, endpoint_idx, generation_tag)
                && self.slots[idx].reset_epoch.load(Ordering::Acquire) == observed_reset_epoch
        }) {
            return Err(sink);
        }
        let reg = {
            let mut state = self.write_state.lock();
            if self.slots[idx].reset_epoch.load(Ordering::Acquire) != observed_reset_epoch
                || !Self::is_slot_eligible(&self.slots, &state, endpoint_idx, generation_tag)
            {
                drop(state);
                self.reaper_ctrl.release_one();
                return Err(sink);
            }
            Self::install_imm_slot_locked(
                &self.slots,
                &mut state,
                endpoint_idx,
                generation_tag,
                sink,
            )
        };
        self.reaper_ctrl.notify_waiters();
        Ok(reg)
    }

    /// Unregisters the exact registration identified by `reg`, validating both `generation_tag`
    /// and its non-reusable `reg_epoch` so stale delayed destructors can never remove a recycled
    /// registration at the same `(endpoint_idx, generation_tag)`.
    pub fn unregister_imm_sink(&self, reg: ImmRegistration) -> bool {
        let idx = reg.endpoint_idx as usize;
        let Some(cell) = self.slots.get(idx) else {
            return false;
        };
        let _unreg_guard = cell.unregister_lock.lock();
        let (old_slot, old_epoch) = {
            let _state = self.write_state.lock();
            let cur_ptr = cell.ptr.load(Ordering::Relaxed);
            // SAFETY: only writers mutate `cell.ptr`, and we hold `self.write_state`.
            let matches = unsafe { cur_ptr.as_ref() }.is_some_and(|slot| {
                slot.generation_tag == reg.generation_tag && slot.reg_epoch == reg.reg_epoch
            });
            if matches {
                self.reaper_ctrl.endpoint_teardowns[idx].fetch_add(1, Ordering::AcqRel);
                let old_slot = cell.ptr.swap(std::ptr::null_mut(), Ordering::SeqCst);
                let old_epoch = cell.active_epoch.load(Ordering::Relaxed) & 1;
                cell.active_epoch.store(old_epoch ^ 1, Ordering::SeqCst);
                (old_slot, old_epoch)
            } else {
                (std::ptr::null_mut(), 0)
            }
        };
        if !old_slot.is_null() {
            // Drain only readers that observed `old_epoch` before `cell.ptr` was cleared and the
            // epoch toggled, then release `unregister_lock` BEFORE any inline sink Drop runs.
            Self::spin_until_zero(&cell.entering[old_epoch]);
            drop(_unreg_guard);
            self.retire_detached_slot(idx, old_slot);
            true
        } else {
            false
        }
    }

    /// Resets the generation watermark for a vacant `endpoint_idx` slot so generations can wrap
    /// cleanly after a verified CQ drain and dispatch quiescence barrier.
    ///
    /// Increments the endpoint's `reset_epoch` and wakes waiters so any in-flight blocking
    /// pre-reset registrations invalidate cleanly rather than installing into the new epoch.
    ///
    /// # Safety
    /// Caller must ensure `endpoint_idx` has no active sink, no `CqEvent::RecvImm` from prior
    /// generations remains queued in any CQ or in any already-polled batch buffer awaiting
    /// [`Self::dispatch_batch`], and all concurrent dispatch activity has reached quiescence.
    pub unsafe fn reset_endpoint_after_verified_cq_drain(&self, endpoint_idx: u32) -> bool {
        let idx = endpoint_idx as usize;
        if idx >= self.slots.len()
            || self.active_dispatches.load(Ordering::Acquire) > 0
            || self.reaper_ctrl.endpoint_teardowns[idx].load(Ordering::Acquire) > 0
        {
            return false;
        }
        let mut state = self.write_state.lock();
        if self.active_dispatches.load(Ordering::Acquire) > 0
            || self.reaper_ctrl.endpoint_teardowns[idx].load(Ordering::Acquire) > 0
        {
            return false;
        }
        let active = !self.slots[idx].ptr.load(Ordering::Acquire).is_null();
        if !active {
            let had = state.last_generations[idx].take().is_some();
            if had {
                self.slots[idx].reset_epoch.fetch_add(1, Ordering::AcqRel);
                self.slots[idx].max_gen_plus_one.store(0, Ordering::Release);
            }
            drop(state);
            if had {
                self.reaper_ctrl.notify_waiters();
            }
            had
        } else {
            false
        }
    }

    /// Lock-free O(1) dispatch of a [`CqEvent`] batch, completing `WaiterTable` futures by `wr_id`
    /// and routing generation-verified `RecvImm` events via per-slot atomic cells.
    ///
    /// On `panic=unwind` builds, callback invocation and sink teardown are isolated per event so
    /// remaining CQEs in the harvested batch are still processed before unwinding the first panic
    /// (workspace release profiles configure `panic = "abort"`).
    pub fn dispatch_batch(&self, events: &[CqEvent]) {
        let _guard = DispatchGuard::enter(&self.active_dispatches);
        let mut first_panic: Option<Box<dyn std::any::Any + Send>> = None;
        for ev in events {
            match ev {
                CqEvent::WorkCompletion { wr_id, result } => {
                    let (cloned, summary_panic) = match result {
                        Ok(()) => (Ok(()), None),
                        Err(e) => {
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                e.clone_summary()
                            })) {
                                Ok(summary) => (Err(summary), None),
                                Err(payload) => (
                                    Err(RdmaError::QpFatal(
                                        "completion error summary panicked during CQ dispatch"
                                            .to_string(),
                                    )),
                                    Some(payload),
                                ),
                            }
                        }
                    };
                    if let Err(payload) =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            self.waiters.complete(*wr_id, cloned);
                        }))
                    {
                        record_or_drop_panic(&mut first_panic, payload);
                    }
                    if let Some(payload) = summary_panic {
                        record_or_drop_panic(&mut first_panic, payload);
                    }
                }
                CqEvent::RecvImm {
                    endpoint_idx,
                    generation_tag,
                    imm_data,
                } => {
                    // Keep `pinned` alive across `sink(...)` so self-unregistration or concurrent
                    // unregistration detaches only this endpoint's slot (`refs: 2 -> 1`) and
                    // dropping `pinned` afterward offloads single-slot teardown to the reaper.
                    let pinned = self.pin_slot(*endpoint_idx);
                    if let Some(ref p) = pinned {
                        let slot = p.get();
                        if slot.generation_tag == *generation_tag {
                            if let Err(payload) =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    (slot.sink)(ImmEvent { seq_id: *imm_data });
                                }))
                            {
                                record_or_drop_panic(&mut first_panic, payload);
                            }
                        }
                    }
                    drop(pinned);
                }
            }
        }
        if let Some(payload) = first_panic {
            std::panic::resume_unwind(payload);
        }
    }
}

/// Async non-blocking `RawFd` waiter helper for `ibv_comp_channel` / pipe / eventfd integration.
#[cfg(unix)]
pub mod unix_fd {
    use crate::error::{RdmaError, RdmaResult};
    use std::os::fd::{AsRawFd, RawFd};
    use tokio::io::unix::AsyncFd;
    use tokio::io::Interest;

    #[derive(Debug)]
    struct RawFdHandle(RawFd);

    impl AsRawFd for RawFdHandle {
        fn as_raw_fd(&self) -> RawFd {
            self.0
        }
    }

    /// Drain outcome returned by caller callbacks in [`AsyncChannelFd::wait_and_drain`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum ChannelDrainState {
        /// FD reported stale readability with zero events consumed (e.g. `try_ack_notification`
        /// already drained it); clear cached readiness and keep waiting.
        StaleReady,
        /// Consumed all pending events and observed `WouldBlock`; wakeup is satisfied. Callers MUST
        /// NOT return `Drained` on a zero-event EOF (`read() == 0` with no prior events read),
        /// because `epoll`/`kqueue` preserves terminal `READ_CLOSED` across `clear_ready()` and
        /// would spin on subsequent waits; return `Err(RdmaError::Io(UnexpectedEof))` instead.
        Drained,
        /// Consumed event(s) and caller wants another drain pass immediately.
        More,
    }

    /// Sets `O_NONBLOCK` on `fd` and wraps it in `tokio::io::unix::AsyncFd` for `epoll`/`kqueue`
    /// edge-free readiness awaits without transferring ownership of `fd`.
    pub struct AsyncChannelFd {
        inner: AsyncFd<RawFdHandle>,
    }

    impl AsyncChannelFd {
        /// # Safety
        /// `fd` must remain open and valid for the lifetime of `AsyncChannelFd`.
        pub unsafe fn from_borrowed_raw_fd(fd: RawFd) -> RdmaResult<Self> {
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags < 0 {
                return Err(RdmaError::Io(std::io::Error::last_os_error()));
            }
            if (flags & libc::O_NONBLOCK) == 0 {
                let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
                if rc < 0 {
                    return Err(RdmaError::Io(std::io::Error::last_os_error()));
                }
            }
            let inner =
                unsafe { AsyncFd::register_with_interest(RawFdHandle(fd), Interest::READABLE) }
                    .map_err(|e| RdmaError::Io(e.into()))?;
            Ok(Self { inner })
        }

        /// Awaits real channel readiness while ignoring initial empty `WouldBlock` wakes, bounds
        /// consecutive `More` passes per wake so callers cannot starve the reactor, and completes
        /// cleanly if an earlier `More` pass already consumed events.
        pub async fn wait_and_drain<F>(&self, mut drain: F) -> RdmaResult<()>
        where
            F: FnMut() -> RdmaResult<ChannelDrainState>,
        {
            const MAX_DRAIN_PASSES_PER_WAKE: usize = 64;
            let mut consumed_any = false;
            let mut passes = 0usize;
            loop {
                let mut guard = self.inner.readable().await?;
                loop {
                    match drain()? {
                        ChannelDrainState::Drained => {
                            guard.clear_ready();
                            return Ok(());
                        }
                        ChannelDrainState::StaleReady => {
                            guard.clear_ready();
                            if consumed_any {
                                return Ok(());
                            }
                            break;
                        }
                        ChannelDrainState::More => {
                            consumed_any = true;
                            passes += 1;
                            if passes >= MAX_DRAIN_PASSES_PER_WAKE {
                                guard.retain_ready();
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Configuration for [`BatchSeal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchSealConfig {
    pub max_batch: usize,
    pub max_coalesce_delay: Duration,
}

impl Default for BatchSealConfig {
    fn default() -> Self {
        Self {
            max_batch: 16,
            max_coalesce_delay: Duration::from_micros(25),
        }
    }
}

impl BatchSealConfig {
    pub fn validate(&self) -> RdmaResult<()> {
        if self.max_batch == 0 || self.max_batch > MAX_BATCH_SEAL_SIZE {
            return Err(RdmaError::InvalidToken(format!(
                "batch_seal max_batch ({}) must be in 1..={}",
                self.max_batch, MAX_BATCH_SEAL_SIZE
            )));
        }
        Ok(())
    }
}

/// Outcome returned by [`BatchSeal::push`].
#[derive(Debug, PartialEq, Eq)]
pub enum BatchSealOutcome<T> {
    /// Item was buffered pending additional work items or deadline/seal flush.
    Queued { buffered: usize },
    /// Threshold `max_batch` was reached; caller should submit the sealed batch via one doorbell.
    Sealed(Vec<T>),
}

/// Snapshot of [`BatchSeal`] coalescing counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BatchSealStats {
    pub items_pushed: u64,
    pub batches_sealed: u64,
    pub threshold_seals: u64,
    pub expired_seals: u64,
    pub manual_seals: u64,
}

struct BatchSealState<T> {
    queue: Vec<T>,
    oldest_pushed_at: Option<Instant>,
    stats: BatchSealStats,
}

/// Thread-safe doorbell/WR batcher coalescing sequential submissions into bounded sealed batches.
pub struct BatchSeal<T> {
    config: BatchSealConfig,
    state: Mutex<BatchSealState<T>>,
}

impl<T> BatchSeal<T> {
    pub fn new(config: BatchSealConfig) -> RdmaResult<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Mutex::new(BatchSealState {
                queue: Vec::with_capacity(config.max_batch),
                oldest_pushed_at: None,
                stats: BatchSealStats::default(),
            }),
        })
    }

    pub fn push(&self, item: T) -> BatchSealOutcome<T> {
        self.push_at(item, Instant::now())
    }

    fn push_at(&self, item: T, now: Instant) -> BatchSealOutcome<T> {
        let mut guard = self.state.lock();
        if guard.queue.is_empty() {
            guard.oldest_pushed_at = Some(now);
        }
        guard.stats.items_pushed += 1;
        guard.queue.push(item);
        if guard.queue.len() >= self.config.max_batch {
            let sealed =
                std::mem::replace(&mut guard.queue, Vec::with_capacity(self.config.max_batch));
            guard.oldest_pushed_at = None;
            guard.stats.batches_sealed += 1;
            guard.stats.threshold_seals += 1;
            BatchSealOutcome::Sealed(sealed)
        } else {
            BatchSealOutcome::Queued {
                buffered: guard.queue.len(),
            }
        }
    }

    /// Seals buffered items only if the oldest buffered item exceeded `max_coalesce_delay`.
    pub fn flush_if_expired(&self) -> Option<Vec<T>> {
        self.flush_if_expired_at(Instant::now())
    }

    fn flush_if_expired_at(&self, now: Instant) -> Option<Vec<T>> {
        let mut guard = self.state.lock();
        let oldest = guard.oldest_pushed_at?;
        if now.saturating_duration_since(oldest) < self.config.max_coalesce_delay {
            return None;
        }
        let sealed = std::mem::replace(&mut guard.queue, Vec::with_capacity(self.config.max_batch));
        guard.oldest_pushed_at = None;
        guard.stats.batches_sealed += 1;
        guard.stats.expired_seals += 1;
        Some(sealed)
    }

    /// Immediately seals and returns all buffered items (empty when nothing is queued).
    pub fn seal(&self) -> Vec<T> {
        let mut guard = self.state.lock();
        if guard.queue.is_empty() {
            return Vec::new();
        }
        let sealed = std::mem::replace(&mut guard.queue, Vec::with_capacity(self.config.max_batch));
        guard.oldest_pushed_at = None;
        guard.stats.batches_sealed += 1;
        guard.stats.manual_seals += 1;
        sealed
    }

    pub fn buffered_len(&self) -> usize {
        self.state.lock().queue.len()
    }

    pub fn stats(&self) -> BatchSealStats {
        self.state.lock().stats
    }
}

/// Key isolating RDMA immediate-data fences across sessions and sequence numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RendezvousKey {
    pub session_nonce: u64,
    pub seq_id: u32,
}

enum RendezvousEntry<M> {
    PendingImm,
    PendingOrpc(M),
}

/// Capability token binding fence rendezvous calls to a specific live registration epoch,
/// preventing stale in-flight callbacks from matching a reopened session reusing the same nonce.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RendezvousSessionToken {
    pub session_nonce: u64,
    pub epoch: u64,
}

/// Outcome of a `(session_nonce, seq_id)` fence rendezvous event.
#[derive(Debug, PartialEq, Eq)]
pub enum RendezvousState<M> {
    WaitingPeer,
    BothArrived(M),
}

struct CompletedSeqWindow {
    /// Non-overlapping closed intervals `start -> end` (`start <= end`) of completed `seq_id`s.
    /// Contiguous completions coalesce cleanly in O(log W); if non-contiguous fragmentation ever
    /// hits `MAX_SESSION_COMPLETED_WINDOW` intervals, the session requires rotation (`QpFatal`)
    /// rather than evicting history and risking replay ambiguity.
    intervals: BTreeMap<u32, u32>,
}

impl CompletedSeqWindow {
    fn new() -> Self {
        Self {
            intervals: BTreeMap::new(),
        }
    }

    fn contains(&self, seq_id: u32) -> bool {
        self.intervals
            .range(..=seq_id)
            .next_back()
            .is_some_and(|(_, &end)| seq_id <= end)
    }

    /// Records `seq_id` completion in O(log W); returns `Err` (no eviction scan) if recording a
    /// non-contiguous interval would exceed `MAX_SESSION_COMPLETED_WINDOW`.
    fn try_insert(&mut self, session_nonce: u64, seq_id: u32) -> RdmaResult<()> {
        if self.contains(seq_id) {
            return Err(RdmaError::QpFatal(format!(
                "duplicate fence completion for session_nonce={session_nonce}, seq_id={seq_id}"
            )));
        }
        let mut new_start = seq_id;
        let mut new_end = seq_id;
        let mut merge_prev = None;
        let mut merge_next = None;

        if let Some((&prev_start, &prev_end)) = self.intervals.range(..seq_id).next_back() {
            if prev_end.saturating_add(1) >= seq_id {
                new_start = prev_start;
                new_end = new_end.max(prev_end);
                merge_prev = Some(prev_start);
            }
        }
        if let Some(&next_end) = seq_id.checked_add(1).and_then(|s| self.intervals.get(&s)) {
            merge_next = Some(seq_id + 1);
            new_end = new_end.max(next_end);
        }

        // Only adding a net-new disjoint interval can increase `intervals.len()`.
        if merge_prev.is_none()
            && merge_next.is_none()
            && self.intervals.len() >= MAX_SESSION_COMPLETED_WINDOW
        {
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous replay window exhausted ({MAX_SESSION_COMPLETED_WINDOW} disjoint intervals) for session_nonce={session_nonce}; rotate session"
            )));
        }

        if let Some(p) = merge_prev {
            self.intervals.remove(&p);
        }
        if let Some(n) = merge_next {
            self.intervals.remove(&n);
        }
        self.intervals.insert(new_start, new_end);
        Ok(())
    }
}

struct SessionRendezvous<M> {
    epoch: u64,
    pending: HashMap<u32, RendezvousEntry<M>>,
    completed: CompletedSeqWindow,
    retired: bool,
}

impl<M> SessionRendezvous<M> {
    fn new(epoch: u64) -> Self {
        Self {
            epoch,
            pending: HashMap::new(),
            completed: CompletedSeqWindow::new(),
            retired: false,
        }
    }

    fn retire_and_drain(&mut self, pending_count: &mut usize) -> Vec<RendezvousEntry<M>> {
        self.retired = true;
        let drained: Vec<_> = self.pending.drain().map(|(_, v)| v).collect();
        *pending_count -= drained.len();
        drained
    }
}

static NEXT_RENDEZVOUS_EPOCH: AtomicU64 = AtomicU64::new(1);

struct RendezvousInner<M> {
    sessions: HashMap<u64, SessionRendezvous<M>>,
    pending_count: usize,
}

/// Session-scoped `(session_nonce, seq_id)` rendezvous table matching out-of-order `ImmEvent`
/// fences with two-sided ORPC metadata (`PendingImm / PendingOrpc / BothArrived`) against
/// capability-token registered sessions via [`Self::register_session`] / [`Self::purge_session`].
pub struct FenceRendezvous<M> {
    inner: Mutex<RendezvousInner<M>>,
}

impl<M> Default for FenceRendezvous<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M> FenceRendezvous<M> {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(RendezvousInner {
                sessions: HashMap::new(),
                pending_count: 0,
            }),
        }
    }

    pub fn pending_len(&self) -> usize {
        self.inner.lock().pending_count
    }

    /// Explicitly opens a live rendezvous session and returns a globally unique capability token.
    pub fn register_session(&self, session_nonce: u64) -> RdmaResult<RendezvousSessionToken> {
        let mut inner = self.inner.lock();
        if inner.sessions.contains_key(&session_nonce) {
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session already registered for session_nonce={session_nonce}"
            )));
        }
        let epoch = NEXT_RENDEZVOUS_EPOCH.fetch_add(1, Ordering::Relaxed);
        inner
            .sessions
            .insert(session_nonce, SessionRendezvous::new(epoch));
        Ok(RendezvousSessionToken {
            session_nonce,
            epoch,
        })
    }

    /// Cancels a single fence sequence from a live session, returning any buffered ORPC metadata to
    /// drop safely outside the table lock and recording the sequence as finished so late peer
    /// arrivals cannot recreate permanently unmatched entries.
    ///
    /// Returns `Err(RdmaError::QpFatal(_))` if the session is unregistered, stale, already retired,
    /// or retires immediately due to replay-window exhaustion (in which case all remaining pending
    /// entries in the session are drained outside the lock so the caller can trigger teardown).
    pub fn cancel_seq(&self, token: RendezvousSessionToken, seq_id: u32) -> RdmaResult<Option<M>> {
        let mut inner = self.inner.lock();
        let RendezvousInner {
            sessions,
            pending_count,
            ..
        } = &mut *inner;
        let Some(sess) = sessions
            .get_mut(&token.session_nonce)
            .filter(|s| s.epoch == token.epoch)
        else {
            drop(inner);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session unregistered, purged, or stale epoch for session_nonce={}",
                token.session_nonce
            )));
        };
        if sess.retired {
            drop(inner);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session retired for session_nonce={}; rotate session",
                token.session_nonce
            )));
        }
        let entry = sess.pending.remove(&seq_id);
        if entry.is_some() {
            *pending_count -= 1;
        }
        if !sess.completed.contains(seq_id) {
            if let Err(err) = sess.completed.try_insert(token.session_nonce, seq_id) {
                let drained = sess.retire_and_drain(pending_count);
                drop(inner);
                drop(drained);
                drop(entry);
                return Err(err);
            }
        }
        drop(inner);
        Ok(match entry {
            Some(RendezvousEntry::PendingOrpc(meta)) => Some(meta),
            Some(RendezvousEntry::PendingImm) | None => None,
        })
    }

    /// Records arrival of `0B SEND_WITH_IMM` (`seq_id`) for `token`.
    pub fn arrive_imm(
        &self,
        token: RendezvousSessionToken,
        seq_id: u32,
    ) -> RdmaResult<RendezvousState<M>> {
        let mut inner = self.inner.lock();
        let RendezvousInner {
            sessions,
            pending_count,
            ..
        } = &mut *inner;
        let Some(sess) = sessions
            .get_mut(&token.session_nonce)
            .filter(|s| s.epoch == token.epoch)
        else {
            drop(inner);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session unregistered, purged, or stale epoch for session_nonce={}",
                token.session_nonce
            )));
        };
        if sess.retired {
            drop(inner);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session retired for session_nonce={}; rotate session",
                token.session_nonce
            )));
        }
        if sess.completed.contains(seq_id) {
            drop(inner);
            return Err(RdmaError::QpFatal(format!(
                "duplicate ImmEvent after completion for session_nonce={}, seq_id={seq_id}",
                token.session_nonce
            )));
        }
        match sess.pending.remove(&seq_id) {
            Some(RendezvousEntry::PendingOrpc(meta)) => {
                *pending_count -= 1;
                if let Err(err) = sess.completed.try_insert(token.session_nonce, seq_id) {
                    let drained = sess.retire_and_drain(pending_count);
                    drop(inner);
                    drop(drained);
                    drop(meta);
                    return Err(err);
                }
                drop(inner);
                Ok(RendezvousState::BothArrived(meta))
            }
            Some(RendezvousEntry::PendingImm) => {
                sess.pending.insert(seq_id, RendezvousEntry::PendingImm);
                drop(inner);
                Err(RdmaError::QpFatal(format!(
                    "duplicate ImmEvent for session_nonce={}, seq_id={seq_id}",
                    token.session_nonce
                )))
            }
            None => {
                if sess.pending.len() >= MAX_SESSION_PENDING_ENTRIES {
                    let drained = sess.retire_and_drain(pending_count);
                    drop(inner);
                    drop(drained);
                    return Err(RdmaError::QpFatal(format!(
                        "fence rendezvous pending limit ({MAX_SESSION_PENDING_ENTRIES}) exceeded for session_nonce={}; rotate session",
                        token.session_nonce
                    )));
                }
                sess.pending.insert(seq_id, RendezvousEntry::PendingImm);
                *pending_count += 1;
                drop(inner);
                Ok(RendezvousState::WaitingPeer)
            }
        }
    }

    /// Records arrival of ORPC response header (`meta`) for `token`.
    pub fn arrive_orpc(
        &self,
        token: RendezvousSessionToken,
        seq_id: u32,
        meta: M,
    ) -> RdmaResult<RendezvousState<M>> {
        let mut inner = self.inner.lock();
        let RendezvousInner {
            sessions,
            pending_count,
            ..
        } = &mut *inner;
        let Some(sess) = sessions
            .get_mut(&token.session_nonce)
            .filter(|s| s.epoch == token.epoch)
        else {
            drop(inner);
            drop(meta);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session unregistered, purged, or stale epoch for session_nonce={}",
                token.session_nonce
            )));
        };
        if sess.retired {
            drop(inner);
            drop(meta);
            return Err(RdmaError::QpFatal(format!(
                "fence rendezvous session retired for session_nonce={}; rotate session",
                token.session_nonce
            )));
        }
        if sess.completed.contains(seq_id) {
            drop(inner);
            drop(meta);
            return Err(RdmaError::QpFatal(format!(
                "duplicate ORPC header after completion for session_nonce={}, seq_id={seq_id}",
                token.session_nonce
            )));
        }
        match sess.pending.remove(&seq_id) {
            Some(RendezvousEntry::PendingImm) => {
                *pending_count -= 1;
                if let Err(err) = sess.completed.try_insert(token.session_nonce, seq_id) {
                    let drained = sess.retire_and_drain(pending_count);
                    drop(inner);
                    drop(drained);
                    drop(meta);
                    return Err(err);
                }
                drop(inner);
                Ok(RendezvousState::BothArrived(meta))
            }
            Some(RendezvousEntry::PendingOrpc(prev)) => {
                sess.pending
                    .insert(seq_id, RendezvousEntry::PendingOrpc(prev));
                drop(inner);
                drop(meta);
                Err(RdmaError::QpFatal(format!(
                    "duplicate ORPC header for session_nonce={}, seq_id={seq_id}",
                    token.session_nonce
                )))
            }
            None => {
                if sess.pending.len() >= MAX_SESSION_PENDING_ENTRIES {
                    let drained = sess.retire_and_drain(pending_count);
                    drop(inner);
                    drop(drained);
                    drop(meta);
                    return Err(RdmaError::QpFatal(format!(
                        "fence rendezvous pending limit ({MAX_SESSION_PENDING_ENTRIES}) exceeded for session_nonce={}; rotate session",
                        token.session_nonce
                    )));
                }
                sess.pending
                    .insert(seq_id, RendezvousEntry::PendingOrpc(meta));
                *pending_count += 1;
                drop(inner);
                Ok(RendezvousState::WaitingPeer)
            }
        }
    }

    /// Purges and unregisters the session matching `token` on teardown so late callbacks (even
    /// after reopening the same `session_nonce`) fail cleanly, dropping removed metadata outside
    /// the table mutex.
    pub fn purge_session(&self, token: RendezvousSessionToken) -> usize {
        let removed_session = {
            let mut inner = self.inner.lock();
            if inner
                .sessions
                .get(&token.session_nonce)
                .is_none_or(|s| s.epoch != token.epoch)
            {
                None
            } else {
                let removed = inner.sessions.remove(&token.session_nonce);
                if let Some(ref sess) = removed {
                    inner.pending_count -= sess.pending.len();
                }
                removed
            }
        };
        let count = removed_session
            .as_ref()
            .map(|sess| sess.pending.len())
            .unwrap_or(0);
        drop(removed_session);
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::completion::CompletionFuture;
    use std::collections::VecDeque;
    #[cfg(unix)]
    use std::os::fd::AsRawFd;
    #[cfg(unix)]
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::AtomicUsize;

    struct SimulatedCqSource {
        queue: Mutex<VecDeque<CqEvent>>,
        armed: AtomicBool,
        inject_during_arm: Mutex<VecDeque<CqEvent>>,
        notify: Notify,
        in_flight: AtomicUsize,
        fail_after_polls: AtomicUsize,
    }

    impl SimulatedCqSource {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                queue: Mutex::new(VecDeque::new()),
                armed: AtomicBool::new(false),
                inject_during_arm: Mutex::new(VecDeque::new()),
                notify: Notify::new(),
                in_flight: AtomicUsize::new(0),
                fail_after_polls: AtomicUsize::new(usize::MAX),
            })
        }

        fn push_event(&self, ev: CqEvent) {
            self.queue.lock().push_back(ev);
            if self.armed.swap(false, Ordering::AcqRel) {
                self.notify.notify_one();
            }
        }
    }

    impl CqSource for SimulatedCqSource {
        fn poll_batch(&self, out: &mut Vec<CqEvent>, max_batch: usize) -> RdmaResult<usize> {
            let left = self.fail_after_polls.load(Ordering::Acquire);
            if left == 0 {
                return Err(RdmaError::QpFatal("simulated cq poll failure".to_string()));
            }
            if left != usize::MAX {
                self.fail_after_polls.fetch_sub(1, Ordering::AcqRel);
            }
            let mut q = self.queue.lock();
            let mut n = 0usize;
            while n < max_batch {
                match q.pop_front() {
                    Some(ev) => {
                        out.push(ev);
                        n += 1;
                    }
                    None => break,
                }
            }
            Ok(n)
        }

        fn in_flight_count(&self) -> usize {
            self.in_flight.load(Ordering::Acquire)
        }

        fn arm_notification(&self) -> RdmaResult<()> {
            self.armed.store(true, Ordering::Release);
            // Simulate a completion arriving in the window AFTER arm but BEFORE sleep.
            let mut injected = self.inject_during_arm.lock();
            if !injected.is_empty() {
                let mut q = self.queue.lock();
                while let Some(ev) = injected.pop_front() {
                    q.push_back(ev);
                }
            }
            Ok(())
        }

        fn wait_notified(&self) -> CqNotifyFuture<'_> {
            Box::pin(async move {
                self.notify.notified().await;
                Ok(())
            })
        }
        fn try_ack_notification(&self) -> RdmaResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn race_free_recheck_catches_completion_between_arm_and_sleep() {
        let waiters = WaiterTable::new(16);
        let wr_id = waiters.allocate(1).unwrap();
        let fut = CompletionFuture::pending(Arc::clone(&waiters), wr_id, None);
        let dispatcher = Arc::new(CqDispatcher::new(Arc::clone(&waiters)));
        let source = SimulatedCqSource::new();

        // Inject event directly inside `arm_notification` without calling `notify.notify_one()`,
        // proving Step 2 post-arm `poll_batch` recheck prevents a lost-wakeup hang.
        source
            .inject_during_arm
            .lock()
            .push_back(CqEvent::WorkCompletion {
                wr_id,
                result: Ok(()),
            });

        let reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 64,
            busy_yield_interval: 1024,
        })
        .unwrap();
        let handle = reactor.handle();
        let d_clone = Arc::clone(&dispatcher);
        let task = tokio::spawn(reactor.run(Arc::clone(&source), move |events| {
            d_clone.dispatch_batch(events);
        }));

        tokio::time::timeout(Duration::from_secs(2), fut)
            .await
            .expect("post-arm recheck must prevent lost wakeup")
            .unwrap();
        let stats = handle.stats();
        assert!(stats.race_caught_recheck_total >= 1);
        assert_eq!(stats.wakeups_total, 0);
        assert_eq!(stats.cqe_total, 1);

        handle.shutdown();
        task.await.unwrap().unwrap();

        // Also prove completions arriving right AFTER Step 2 empty `poll_batch` recheck returns
        // `Ok(0)` and BEFORE Step 3 `wait_notified()` executes still wake Step 3 reliably.
        struct PostRecheckRaceSource {
            armed: AtomicBool,
            injected: AtomicBool,
            queue: Mutex<VecDeque<CqEvent>>,
            notify: Notify,
            wr_id: u64,
        }
        impl CqSource for PostRecheckRaceSource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, max_batch: usize) -> RdmaResult<usize> {
                let mut q = self.queue.lock();
                let mut n = 0usize;
                while n < max_batch {
                    match q.pop_front() {
                        Some(ev) => {
                            out.push(ev);
                            n += 1;
                        }
                        None => break,
                    }
                }
                drop(q);
                // Inject event + notify right after the Step 2 recheck sees an empty CQ!
                if n == 0
                    && self.armed.load(Ordering::Acquire)
                    && !self.injected.swap(true, Ordering::AcqRel)
                {
                    self.queue.lock().push_back(CqEvent::WorkCompletion {
                        wr_id: self.wr_id,
                        result: Ok(()),
                    });
                    if self.armed.swap(false, Ordering::AcqRel) {
                        self.notify.notify_one();
                    }
                }
                Ok(n)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                self.armed.store(true, Ordering::Release);
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(async move {
                    self.notify.notified().await;
                    Ok(())
                })
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }

        let wr2 = waiters.allocate(1).unwrap();
        let fut2 = CompletionFuture::pending(Arc::clone(&waiters), wr2, None);
        let src2 = Arc::new(PostRecheckRaceSource {
            armed: AtomicBool::new(false),
            injected: AtomicBool::new(false),
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            wr_id: wr2,
        });
        let reactor2 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 64,
            busy_yield_interval: 1024,
        })
        .unwrap();
        let handle2 = reactor2.handle();
        let d2 = Arc::clone(&dispatcher);
        let task2 = tokio::spawn(reactor2.run(src2, move |events| {
            d2.dispatch_batch(events);
        }));
        tokio::time::timeout(Duration::from_secs(2), fut2)
            .await
            .expect("retained post-recheck notification must wake Step 3 without hang")
            .unwrap();
        assert!(handle2.stats().wakeups_total >= 1);
        handle2.shutdown();
        task2.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn adaptive_reactor_idle_sleeps_with_negligible_cpu_and_wakes_on_events() {
        let waiters = WaiterTable::new(32);
        let dispatcher = Arc::new(CqDispatcher::new(Arc::clone(&waiters)));
        let imm_received = Arc::new(Mutex::new(Vec::new()));
        let imm_copy = Arc::clone(&imm_received);
        assert!(dispatcher
            .register_imm_sink(
                3,
                1,
                Arc::new(move |ev| {
                    imm_copy.lock().push(ev);
                }),
            )
            .is_ok());

        let source = SimulatedCqSource::new();
        let reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: 50,
            max_poll_batch: 64,
            busy_yield_interval: 256,
        })
        .unwrap();
        let handle = reactor.handle();
        let d_clone = Arc::clone(&dispatcher);
        let task = tokio::spawn(reactor.run(Arc::clone(&source), move |events| {
            d_clone.dispatch_batch(events);
        }));

        // Idle for 250ms and verify reactor spends >= 90% in Sleep and does NOT spin-burn CPU.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let idle_stats = handle.stats();
        assert_eq!(idle_stats.current_phase, ReactorPhase::Sleep);
        assert!(
            idle_stats.sleep_ns >= 150_000_000,
            "expected reactor to spend idle period asleep, got sleep_ns={}",
            idle_stats.sleep_ns
        );
        assert!(
            idle_stats.spin_ns < 5_000_000,
            "idle spin_ns too high: {}",
            idle_stats.spin_ns
        );
        assert!(idle_stats.batches_total <= 4);

        // Now enqueue a WorkCompletion + RecvImm and verify rapid wakeup & dispatch.
        let wr_id = waiters.allocate(3).unwrap();
        let fut = CompletionFuture::pending(Arc::clone(&waiters), wr_id, None);
        source.push_event(CqEvent::WorkCompletion {
            wr_id,
            result: Ok(()),
        });
        source.push_event(CqEvent::RecvImm {
            endpoint_idx: 3,
            generation_tag: 1,
            imm_data: 77,
        });

        tokio::time::timeout(Duration::from_secs(2), fut)
            .await
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while imm_received.lock().is_empty() {
            assert!(Instant::now() < deadline);
            tokio::task::yield_now().await;
        }
        assert_eq!(imm_received.lock().as_slice(), &[ImmEvent { seq_id: 77 }]);

        let active_stats = handle.stats();
        assert_eq!(active_stats.cqe_total, 2);
        assert!(active_stats.wakeups_total >= 1);

        handle.shutdown();
        task.await.unwrap().unwrap();

        // Calling `register_imm_sink` directly from `CqReactor::run`'s outer dispatch callback
        // (even before `CqDispatcher::dispatch_batch` runs) must be guarded as CQ-thread work and
        // reject non-blocking rather than stalling waiting on capacity freed by the current batch.
        let cb_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        let cb_disp_self = Arc::downgrade(&cb_disp);
        let cb_reg = Arc::new(std::sync::Mutex::new(None));
        let cb_reg_cb = Arc::clone(&cb_reg);
        let reg_0 = cb_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    if let (Some(d), Some(reg)) =
                        (cb_disp_self.upgrade(), *cb_reg_cb.lock().unwrap())
                    {
                        d.unregister_imm_sink(reg);
                    }
                }),
            )
            .ok()
            .unwrap();
        *cb_reg.lock().unwrap() = Some(reg_0);
        let cb_src = SimulatedCqSource::new();
        let cb_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: 20,
            max_poll_batch: 8,
            busy_yield_interval: 16,
        })
        .unwrap();
        let cb_handle = cb_reactor.handle();
        let cb_d = Arc::clone(&cb_disp);
        let cb_rejected = Arc::new(AtomicBool::new(false));
        let cb_rej_c = Arc::clone(&cb_rejected);
        let cb_task = tokio::spawn(cb_reactor.run(Arc::clone(&cb_src), move |events| {
            // Outer callback calls `register_imm_sink` with capacity 1/1 saturated by ep=0 BEFORE
            // forwarding the batch that unregisters ep=0. Must reject non-blocking!
            if cb_d.register_imm_sink(1, 1, Arc::new(|_| {})).is_err() {
                cb_rej_c.store(true, Ordering::Release);
            }
            cb_d.dispatch_batch(events);
        }));
        cb_src.push_event(CqEvent::RecvImm {
            endpoint_idx: 0,
            generation_tag: 1,
            imm_data: 5,
        });
        let cb_wait = Instant::now() + Duration::from_secs(2);
        while !cb_rejected.load(Ordering::Acquire) {
            assert!(Instant::now() < cb_wait);
            tokio::task::yield_now().await;
        }
        cb_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), cb_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        // A custom `RdmaError::Io` payload dropped during post-dispatch batch cleanup inside
        // `CqReactor::run` (including with `max_poll_batch = 1`) must also stay guarded as
        // CQ-thread work so reentrant `register_imm_sink` rejects non-blocking without deadlocking
        // the reactor before it polls the next CQE.
        struct RegisterOnErrorDrop {
            disp: Arc<CqDispatcher>,
            tx: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
        }
        impl std::fmt::Debug for RegisterOnErrorDrop {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("RegisterOnErrorDrop")
            }
        }
        impl std::fmt::Display for RegisterOnErrorDrop {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("RegisterOnErrorDrop")
            }
        }
        impl std::error::Error for RegisterOnErrorDrop {}
        impl Drop for RegisterOnErrorDrop {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    return;
                }
                if let Some(tx) = self.tx.lock().unwrap().take() {
                    let _ = tx.send(self.disp.register_imm_sink(1, 1, Arc::new(|_| {})).is_ok());
                }
            }
        }
        let bd_waiters = WaiterTable::new(4);
        let bd_disp =
            Arc::new(CqDispatcher::try_new_with_limits(Arc::clone(&bd_waiters), 1, 4).unwrap());
        let bd_reg0_holder = Arc::new(std::sync::Mutex::new(None));
        let bd_reg0_cb = Arc::clone(&bd_reg0_holder);
        let bd_self = Arc::downgrade(&bd_disp);
        let bd_reg0 = bd_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    if let (Some(d), Some(reg)) = (bd_self.upgrade(), *bd_reg0_cb.lock().unwrap()) {
                        d.unregister_imm_sink(reg);
                    }
                }),
            )
            .ok()
            .unwrap();
        *bd_reg0_holder.lock().unwrap() = Some(bd_reg0);
        let bd_wr = bd_waiters.allocate(0).unwrap();
        let bd_fut = CompletionFuture::pending(Arc::clone(&bd_waiters), bd_wr, None);
        let (bd_drop_tx, bd_drop_rx) = tokio::sync::oneshot::channel();
        let bd_src = SimulatedCqSource::new();
        let bd_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 1,
            busy_yield_interval: 16,
        })
        .unwrap();
        let bd_handle = bd_reactor.handle();
        let bd_disp_c = Arc::clone(&bd_disp);
        let bd_task = tokio::spawn(bd_reactor.run(Arc::clone(&bd_src), move |events| {
            bd_disp_c.dispatch_batch(events);
        }));
        bd_src.push_event(CqEvent::WorkCompletion {
            wr_id: bd_wr,
            result: Err(RdmaError::Io(std::io::Error::other(RegisterOnErrorDrop {
                disp: Arc::clone(&bd_disp),
                tx: std::sync::Mutex::new(Some(bd_drop_tx)),
            }))),
        });
        bd_src.push_event(CqEvent::RecvImm {
            endpoint_idx: 0,
            generation_tag: 1,
            imm_data: 9,
        });
        assert!(
            !tokio::time::timeout(Duration::from_secs(2), bd_drop_rx)
                .await
                .unwrap()
                .unwrap(),
            "reentrant register_imm_sink inside CqReactor batch cleanup must reject non-blocking"
        );
        drop(bd_fut);
        bd_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), bd_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        // Notification future creation, polling, and cancellation drop must execute under
        // `CqThreadDispatchGuard`, and post-arm recheck dispatches in Event/Adaptive modes must
        // retain the preallocated CQ batch buffer capacity across cycles.
        struct GuardedNotifyAndReuseSource {
            disp: Arc<CqDispatcher>,
            poll_caps: Mutex<Vec<usize>>,
            cycle: AtomicUsize,
            deliver_on_recheck: AtomicBool,
            notify_events: Mutex<Vec<bool>>,
            notify: tokio::sync::Notify,
        }
        impl CqSource for GuardedNotifyAndReuseSource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                self.poll_caps.lock().push(out.capacity());
                if self.deliver_on_recheck.swap(false, Ordering::AcqRel) {
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 2,
                        generation_tag: 1,
                        imm_data: 1,
                    });
                    return Ok(1);
                }
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                let step = self.cycle.fetch_add(1, Ordering::AcqRel);
                if step < 2 {
                    self.deliver_on_recheck.store(true, Ordering::Release);
                }
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                self.notify_events
                    .lock()
                    .push(self.disp.register_imm_sink(1, 1, Arc::new(|_| {})).is_err());
                struct NotifyDropGuard<'a>(&'a GuardedNotifyAndReuseSource);
                impl Drop for NotifyDropGuard<'_> {
                    fn drop(&mut self) {
                        self.0.notify_events.lock().push(
                            self.0
                                .disp
                                .register_imm_sink(1, 1, Arc::new(|_| {}))
                                .is_err(),
                        );
                    }
                }
                let drop_guard = NotifyDropGuard(self);
                Box::pin(async move {
                    let _keep = drop_guard;
                    self.notify_events
                        .lock()
                        .push(self.disp.register_imm_sink(1, 1, Arc::new(|_| {})).is_err());
                    self.notify.notified().await;
                    Ok(())
                })
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }
        let gn_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        let gn_reg0 = gn_disp
            .register_imm_sink(0, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        let gn_src = Arc::new(GuardedNotifyAndReuseSource {
            disp: Arc::clone(&gn_disp),
            poll_caps: Mutex::new(Vec::new()),
            cycle: AtomicUsize::new(0),
            deliver_on_recheck: AtomicBool::new(false),
            notify_events: Mutex::new(Vec::new()),
            notify: tokio::sync::Notify::new(),
        });
        let gn_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 64,
            busy_yield_interval: 16,
        })
        .unwrap();
        let gn_handle = gn_reactor.handle();
        let gn_d = Arc::clone(&gn_disp);
        let gn_task = tokio::spawn(gn_reactor.run(Arc::clone(&gn_src), move |events| {
            gn_d.dispatch_batch(events);
        }));
        let gn_wait = Instant::now() + Duration::from_secs(2);
        while gn_src.notify_events.lock().len() < 2 {
            assert!(Instant::now() < gn_wait);
            tokio::task::yield_now().await;
        }
        // Outside `CqThreadDispatchGuard`, the reactor must remain responsive when shut down even
        // while `gn_reg0` saturates slot capacity.
        gn_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), gn_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ne = gn_src.notify_events.lock().clone();
        assert_eq!(
            ne.as_slice(),
            &[true, true, true],
            "wait_notified create, poll, and drop must all reject non-blocking under CQ guard"
        );
        let caps = gn_src.poll_caps.lock().clone();
        assert!(
            caps.len() >= 4 && caps.iter().all(|&c| c >= 64),
            "batch capacity must stay >= 64 across recheck cycles: {caps:?}"
        );
        assert!(gn_disp.unregister_imm_sink(gn_reg0));

        // 1) `PendingAckGuard::drop` dropping a failed `try_ack_notification` error payload AND
        // 2) `CqReactor::run` exit dropping captured closure + last `Arc<S>` must all run under
        // `CqThreadDispatchGuard` so reentrant `register_imm_sink` never deadlocks on exit!
        struct DropAckErr {
            disp: Arc<CqDispatcher>,
            flag: Arc<AtomicBool>,
        }
        impl std::fmt::Debug for DropAckErr {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("DropAckErr")
            }
        }
        impl std::fmt::Display for DropAckErr {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("DropAckErr")
            }
        }
        impl std::error::Error for DropAckErr {}
        impl Drop for DropAckErr {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    self.flag.store(
                        self.disp.register_imm_sink(3, 1, Arc::new(|_| {})).is_err(),
                        Ordering::Release,
                    );
                }
            }
        }
        struct AckErrorSource {
            disp: Arc<CqDispatcher>,
            dropped_in_cq: Arc<AtomicBool>,
            ack_err_dropped_in_cq: Arc<AtomicBool>,
        }
        impl CqSource for AckErrorSource {
            fn poll_batch(&self, _out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(async { Err(RdmaError::QpFatal("wait failed".into())) })
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Err(RdmaError::Io(std::io::Error::other(DropAckErr {
                    disp: Arc::clone(&self.disp),
                    flag: Arc::clone(&self.ack_err_dropped_in_cq),
                })))
            }
        }
        impl Drop for AckErrorSource {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    self.dropped_in_cq.store(
                        self.disp.register_imm_sink(1, 1, Arc::new(|_| {})).is_err(),
                        Ordering::Release,
                    );
                }
            }
        }
        let ack_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        let ack_reg0 = ack_disp
            .register_imm_sink(0, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        let src_dropped_in_cq = Arc::new(AtomicBool::new(false));
        let ack_err_dropped_in_cq = Arc::new(AtomicBool::new(false));
        let closure_dropped_in_cq = Arc::new(AtomicBool::new(false));
        struct ClosureCleanup {
            disp: Arc<CqDispatcher>,
            flag: Arc<AtomicBool>,
        }
        impl Drop for ClosureCleanup {
            fn drop(&mut self) {
                if !std::thread::panicking() {
                    self.flag.store(
                        self.disp.register_imm_sink(2, 1, Arc::new(|_| {})).is_err(),
                        Ordering::Release,
                    );
                }
            }
        }
        let ack_src = Arc::new(AckErrorSource {
            disp: Arc::clone(&ack_disp),
            dropped_in_cq: Arc::clone(&src_dropped_in_cq),
            ack_err_dropped_in_cq: Arc::clone(&ack_err_dropped_in_cq),
        });
        let closure_cap = ClosureCleanup {
            disp: Arc::clone(&ack_disp),
            flag: Arc::clone(&closure_dropped_in_cq),
        };
        let ack_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let ack_res = tokio::time::timeout(
            Duration::from_secs(2),
            ack_reactor.run(ack_src, move |_| {
                let _ = &closure_cap;
            }),
        )
        .await
        .unwrap();
        assert!(matches!(ack_res, Err(RdmaError::QpFatal(_))));
        assert!(ack_err_dropped_in_cq.load(Ordering::Acquire));
        assert!(src_dropped_in_cq.load(Ordering::Acquire));
        assert!(closure_dropped_in_cq.load(Ordering::Acquire));
        assert!(ack_disp.unregister_imm_sink(ack_reg0));

        // Dropping an unpolled `CqReactor::run(...)` Future before its first poll must ALSO drop
        // `source` and `dispatch` under `CqThreadDispatchGuard`.
        let unpolled_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        let unpolled_reg0 = unpolled_disp
            .register_imm_sink(0, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        let unpolled_flag = Arc::new(AtomicBool::new(false));
        let unpolled_cap = ClosureCleanup {
            disp: Arc::clone(&unpolled_disp),
            flag: Arc::clone(&unpolled_flag),
        };
        let unpolled_reactor = CqReactor::new(CqReactorConfig::default()).unwrap();
        let unpolled_fut = unpolled_reactor.run(SimulatedCqSource::new(), move |_| {
            let _ = &unpolled_cap;
        });
        drop(unpolled_fut);
        assert!(unpolled_flag.load(Ordering::Acquire));
        assert!(unpolled_disp.unregister_imm_sink(unpolled_reg0));

        // Normal wakeup on `wait_notified` must drop `wait_fut` (releasing exclusive channel
        // resources) BEFORE calling `source.ack_notification()`.
        struct LockOnNotifySource {
            locked: Arc<AtomicBool>,
            ack_saw_unlocked: Arc<AtomicBool>,
            notified: tokio::sync::Notify,
        }
        impl CqSource for LockOnNotifySource {
            fn poll_batch(&self, _out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                let locked = Arc::clone(&self.locked);
                struct ReleaseLockGuard(Arc<AtomicBool>);
                impl Drop for ReleaseLockGuard {
                    fn drop(&mut self) {
                        self.0.store(false, Ordering::Release);
                    }
                }
                locked.store(true, Ordering::Release);
                let guard = ReleaseLockGuard(locked);
                Box::pin(async move {
                    let _keep = guard;
                    self.notified.notified().await;
                    Ok(())
                })
            }
            fn ack_notification(&self) -> RdmaResult<()> {
                if !self.locked.load(Ordering::Acquire) {
                    self.ack_saw_unlocked.store(true, Ordering::Release);
                }
                Ok(())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }
        let lon_src = Arc::new(LockOnNotifySource {
            locked: Arc::new(AtomicBool::new(false)),
            ack_saw_unlocked: Arc::new(AtomicBool::new(false)),
            notified: tokio::sync::Notify::new(),
        });
        let lon_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let lon_handle = lon_reactor.handle();
        let lon_task = tokio::spawn(lon_reactor.run(Arc::clone(&lon_src), |_| {}));
        let lon_wait = Instant::now() + Duration::from_secs(2);
        while !lon_src.locked.load(Ordering::Acquire) {
            assert!(Instant::now() < lon_wait);
            tokio::task::yield_now().await;
        }
        lon_src.notified.notify_one();
        while !lon_src.ack_saw_unlocked.load(Ordering::Acquire) {
            assert!(Instant::now() < lon_wait);
            tokio::task::yield_now().await;
        }
        lon_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), lon_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn slow_inflight_io_does_not_busy_spin_forever_past_spin_grace() {
        let waiters = WaiterTable::new(8);
        let source = SimulatedCqSource::new();
        source.in_flight.store(1, Ordering::Release);

        let reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: 100,
            max_poll_batch: 64,
            busy_yield_interval: 256,
        })
        .unwrap();
        let handle = reactor.handle();
        let dispatcher = Arc::new(CqDispatcher::new(Arc::clone(&waiters)));
        let task = tokio::spawn(reactor.run(Arc::clone(&source), move |events| {
            dispatcher.dispatch_batch(events);
        }));

        tokio::time::sleep(Duration::from_millis(120)).await;
        let stats = handle.stats();
        assert_eq!(stats.current_phase, ReactorPhase::Sleep);
        assert!(stats.sleep_ns > 50_000_000);
        assert!(stats.spin_ns < 10_000_000);

        handle.shutdown();
        task.await.unwrap().unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_async_channel_fd_wakes_and_drains_cleanly() {
        use std::io::{Read, Write};
        let (mut tx, rx) = UnixStream::pair().unwrap();
        let stale_seen = Arc::new(AtomicUsize::new(0));
        let stale_seen_task = Arc::clone(&stale_seen);

        let waiter = tokio::spawn(async move {
            // Keep `rx_owner` declared BEFORE `async_fd` so `async_fd` always drops and
            // deregisters from Tokio BEFORE `rx_owner` closes the underlying FD.
            let rx_owner = rx;
            let async_fd =
                unsafe { unix_fd::AsyncChannelFd::from_borrowed_raw_fd(rx_owner.as_raw_fd()) }
                    .unwrap();
            let mut got = Vec::new();
            let mut inject_external_drain = true;
            async_fd
                .wait_and_drain(|| {
                    if inject_external_drain {
                        inject_external_drain = false;
                        // Consume the already-observed readable event externally before the drain
                        // callback runs, forcing `WouldBlock` -> `StaleReady`.
                        let mut stale_buf = [0u8; 16];
                        let _ = (&rx_owner).read(&mut stale_buf);
                    }
                    let mut read_any = false;
                    let mut buf = [0u8; 16];
                    loop {
                        match (&rx_owner).read(&mut buf) {
                            Ok(0) => {
                                return if read_any {
                                    Ok(unix_fd::ChannelDrainState::Drained)
                                } else {
                                    Err(RdmaError::Io(std::io::Error::new(
                                        std::io::ErrorKind::UnexpectedEof,
                                        "completion channel closed",
                                    )))
                                };
                            }
                            Ok(n) => {
                                got.extend_from_slice(&buf[..n]);
                                read_any = true;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                if !read_any {
                                    stale_seen_task.fetch_add(1, Ordering::AcqRel);
                                }
                                return Ok(if read_any {
                                    unix_fd::ChannelDrainState::Drained
                                } else {
                                    unix_fd::ChannelDrainState::StaleReady
                                });
                            }
                            Err(e) => return Err(RdmaError::Io(e)),
                        }
                    }
                })
                .await
                .unwrap();

            drop(async_fd);
            (got, rx_owner)
        });

        // Trigger initial readiness on registered FD (drained externally inside first wake).
        tx.write_all(b"stale").unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while stale_seen.load(Ordering::Acquire) == 0 {
            assert!(Instant::now() < deadline);
            tokio::task::yield_now().await;
        }
        assert!(
            !waiter.is_finished(),
            "stale readiness must not complete wait_and_drain"
        );

        tx.write_all(b"cq-ready").unwrap();
        let (got, rx_owner) = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, b"cq-ready");

        // Bounded `More` passes return cleanly after hitting per-wake limit while preserving
        // unread bytes, and single-byte `More` -> `WouldBlock` terminates cleanly.
        let async_fd2 =
            unsafe { unix_fd::AsyncChannelFd::from_borrowed_raw_fd(rx_owner.as_raw_fd()) }.unwrap();
        tx.write_all(&[b'y'; 100]).unwrap();
        let mut drained_len = 0usize;
        async_fd2
            .wait_and_drain(|| {
                let mut byte = [0u8; 1];
                match (&rx_owner).read(&mut byte) {
                    Ok(1) => {
                        drained_len += 1;
                        Ok(unix_fd::ChannelDrainState::More)
                    }
                    Ok(0) => Err(RdmaError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "closed",
                    ))),
                    Ok(_) => unreachable!(),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        Ok(unix_fd::ChannelDrainState::StaleReady)
                    }
                    Err(e) => Err(RdmaError::Io(e)),
                }
            })
            .await
            .unwrap();
        assert_eq!(drained_len, 64);
        // Second call resumes immediately on retained readiness and finishes remaining 36 bytes.
        async_fd2
            .wait_and_drain(|| {
                let mut byte = [0u8; 1];
                match (&rx_owner).read(&mut byte) {
                    Ok(1) => {
                        drained_len += 1;
                        Ok(unix_fd::ChannelDrainState::More)
                    }
                    Ok(0) => Err(RdmaError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "closed",
                    ))),
                    Ok(_) => unreachable!(),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        Ok(unix_fd::ChannelDrainState::StaleReady)
                    }
                    Err(e) => Err(RdmaError::Io(e)),
                }
            })
            .await
            .unwrap();
        assert_eq!(drained_len, 100);

        // Closed channel returns terminal I/O error immediately on consecutive waits instead of
        // spinning, even after an earlier pass drained bytes preceding EOF.
        let (mut tx_eof, rx_eof) = UnixStream::pair().unwrap();
        let async_eof =
            unsafe { unix_fd::AsyncChannelFd::from_borrowed_raw_fd(rx_eof.as_raw_fd()) }.unwrap();
        tx_eof.write_all(b"z").unwrap();
        drop(tx_eof);
        let mut drained_eof = Vec::new();
        for pass in 0..3 {
            let res = async_eof
                .wait_and_drain(|| {
                    let mut read_any = false;
                    let mut byte = [0u8; 4];
                    loop {
                        match (&rx_eof).read(&mut byte) {
                            Ok(0) => {
                                return if read_any {
                                    Ok(unix_fd::ChannelDrainState::Drained)
                                } else {
                                    Err(RdmaError::Io(std::io::Error::new(
                                        std::io::ErrorKind::UnexpectedEof,
                                        "closed",
                                    )))
                                };
                            }
                            Ok(n) => {
                                drained_eof.extend_from_slice(&byte[..n]);
                                read_any = true;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                return Ok(if read_any {
                                    unix_fd::ChannelDrainState::Drained
                                } else {
                                    unix_fd::ChannelDrainState::StaleReady
                                });
                            }
                            Err(e) => return Err(RdmaError::Io(e)),
                        }
                    }
                })
                .await;
            if pass == 0 {
                res.unwrap();
                assert_eq!(drained_eof, b"z");
            } else {
                assert!(matches!(res, Err(RdmaError::Io(_))));
            }
        }
        drop(async_eof);
        drop(rx_eof);

        drop(tx);
        let closed_err = async_fd2
            .wait_and_drain(|| {
                let mut byte = [0u8; 1];
                match (&rx_owner).read(&mut byte) {
                    Ok(0) => Err(RdmaError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "closed",
                    ))),
                    Ok(_) => Ok(unix_fd::ChannelDrainState::Drained),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        Ok(unix_fd::ChannelDrainState::StaleReady)
                    }
                    Err(e) => Err(RdmaError::Io(e)),
                }
            })
            .await
            .unwrap_err();
        assert!(matches!(closed_err, RdmaError::Io(_)));

        drop(async_fd2);
        drop(rx_owner);

        // Partial drain (`More`) followed by terminal error inside `CqReactor::run` must still invoke
        // `try_ack_notification` so consumed CQ events are never left unacknowledged.
        let (mut tx3, rx3) = UnixStream::pair().unwrap();
        struct PartialDrainErrorSource {
            fd: unix_fd::AsyncChannelFd,
            socket: UnixStream,
            unacked: AtomicUsize,
        }
        impl CqSource for PartialDrainErrorSource {
            fn poll_batch(&self, _out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(self.fd.wait_and_drain(|| {
                    let mut byte = [0u8; 1];
                    match (&self.socket).read(&mut byte)? {
                        0 => Err(RdmaError::Io(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "closed",
                        ))),
                        _ => {
                            self.unacked.fetch_add(1, Ordering::AcqRel);
                            Ok(unix_fd::ChannelDrainState::More)
                        }
                    }
                }))
            }
            fn ack_notification(&self) -> RdmaResult<()> {
                self.unacked.store(0, Ordering::Release);
                Ok(())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                self.ack_notification()
            }
        }
        tx3.write_all(b"x").unwrap();
        drop(tx3);
        let src3 = Arc::new(PartialDrainErrorSource {
            fd: unsafe { unix_fd::AsyncChannelFd::from_borrowed_raw_fd(rx3.as_raw_fd()) }.unwrap(),
            socket: rx3,
            unacked: AtomicUsize::new(0),
        });
        let reactor3 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let err = reactor3.run(Arc::clone(&src3), |_| {}).await.unwrap_err();
        assert!(matches!(err, RdmaError::Io(_)));
        assert_eq!(src3.unacked.load(Ordering::Acquire), 0);

        // Task cancellation / future drop mid-wait must still invoke `try_ack_notification` via
        // `PendingAckGuard` so consumed notifications are never leaked on abort.
        struct AbortCancelSource {
            unacked: AtomicUsize,
            armed_notify: Notify,
            fail_try_ack: AtomicBool,
            interrupt_once: AtomicBool,
            ack_attempts: AtomicUsize,
        }
        impl CqSource for AbortCancelSource {
            fn poll_batch(&self, _out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                self.unacked.fetch_add(1, Ordering::AcqRel);
                self.armed_notify.notify_one();
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                self.ack_attempts.fetch_add(1, Ordering::AcqRel);
                if self.interrupt_once.swap(false, Ordering::AcqRel) {
                    return Err(RdmaError::Io(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "simulated transient interrupt on cancel",
                    )));
                }
                if self.fail_try_ack.load(Ordering::Acquire) {
                    return Err(RdmaError::QpFatal("simulated shutdown ack failure".into()));
                }
                self.unacked.store(0, Ordering::Release);
                Ok(())
            }
        }

        let src4 = Arc::new(AbortCancelSource {
            unacked: AtomicUsize::new(0),
            armed_notify: Notify::new(),
            fail_try_ack: AtomicBool::new(false),
            interrupt_once: AtomicBool::new(true),
            ack_attempts: AtomicUsize::new(0),
        });
        let reactor4 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let abort_task = tokio::spawn(reactor4.run(Arc::clone(&src4), |_| {}));
        src4.armed_notify.notified().await;
        tokio::task::yield_now().await;
        assert_eq!(src4.unacked.load(Ordering::Acquire), 1);
        abort_task.abort();
        let _ = abort_task.await;
        assert_eq!(src4.ack_attempts.load(Ordering::Acquire), 2);
        assert_eq!(src4.unacked.load(Ordering::Acquire), 0);

        // Shutdown acknowledgement failure must propagate as Err and increment `errors_total`.
        let src5 = Arc::new(AbortCancelSource {
            unacked: AtomicUsize::new(0),
            armed_notify: Notify::new(),
            fail_try_ack: AtomicBool::new(true),
            interrupt_once: AtomicBool::new(false),
            ack_attempts: AtomicUsize::new(0),
        });
        let reactor5 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let handle5 = reactor5.handle();
        let err_task = tokio::spawn(reactor5.run(Arc::clone(&src5), |_| {}));
        src5.armed_notify.notified().await;
        tokio::task::yield_now().await;
        handle5.shutdown();
        let shut_err = err_task.await.unwrap().unwrap_err();
        assert!(matches!(shut_err, RdmaError::QpFatal(_)));
        assert_eq!(handle5.stats().errors_total, 1);

        // If `wait_notified()` consumes events (`Ok(())`) and then `ack_notification()` fails (e.g.
        // `Interrupted`), `PendingAckGuard` must still invoke `try_ack_notification()` before exit.
        struct AckFailureSource {
            unacked: AtomicUsize,
        }
        impl CqSource for AckFailureSource {
            fn poll_batch(&self, _out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(async move {
                    self.unacked.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                })
            }
            fn ack_notification(&self) -> RdmaResult<()> {
                Err(RdmaError::Io(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "simulated ack interruption",
                )))
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                self.unacked.store(0, Ordering::Release);
                Ok(())
            }
        }
        let src6 = Arc::new(AckFailureSource {
            unacked: AtomicUsize::new(0),
        });
        let reactor6 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let ack_err = reactor6.run(Arc::clone(&src6), |_| {}).await.unwrap_err();
        assert!(matches!(ack_err, RdmaError::Io(_)));
        assert_eq!(src6.unacked.load(Ordering::Acquire), 0);

        // If `try_ack_notification()` fails transiently (`Interrupted`) after a raced recheck catch,
        // `PendingAckGuard` must stay armed and execute a fallback cleanup attempt on exit.
        struct TransientTryAckSource {
            unacked: AtomicUsize,
            attempts: AtomicUsize,
            delivered: AtomicBool,
        }
        impl CqSource for TransientTryAckSource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                if self.unacked.load(Ordering::Acquire) > 0
                    && !self.delivered.swap(true, Ordering::AcqRel)
                {
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 99,
                    });
                    return Ok(1);
                }
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                self.unacked.fetch_add(1, Ordering::AcqRel);
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                let attempt = self.attempts.fetch_add(1, Ordering::AcqRel);
                if attempt == 0 {
                    return Err(RdmaError::Io(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "transient ack error",
                    )));
                }
                self.unacked.store(0, Ordering::Release);
                Err(RdmaError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "terminal ack error after retry",
                )))
            }
        }
        let src7 = Arc::new(TransientTryAckSource {
            unacked: AtomicUsize::new(0),
            attempts: AtomicUsize::new(0),
            delivered: AtomicBool::new(false),
        });
        let reactor7 = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let err7 = reactor7.run(Arc::clone(&src7), |_| {}).await.unwrap_err();
        assert!(matches!(err7, RdmaError::Io(_)));
        assert_eq!(src7.attempts.load(Ordering::Acquire), 2);
        assert_eq!(src7.unacked.load(Ordering::Acquire), 0);

        // If `poll_batch` pushes valid completions into `out` and then returns `Err(...)`, the
        // reactor must still dispatch those harvested completions before surfacing the error.
        let p_waiters = WaiterTable::new(4);
        let p_wr = p_waiters.allocate(0).unwrap();
        let p_fut = CompletionFuture::pending(Arc::clone(&p_waiters), p_wr, None);
        struct PartialPollErrorSource {
            wr_id: u64,
        }
        impl CqSource for PartialPollErrorSource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                out.push(CqEvent::WorkCompletion {
                    wr_id: self.wr_id,
                    result: Ok(()),
                });
                Err(RdmaError::QpFatal("partial poll error".to_string()))
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }
        let p_disp = CqDispatcher::new(Arc::clone(&p_waiters));
        let p_reactor = CqReactor::new(CqReactorConfig::default()).unwrap();
        let p_err = p_reactor
            .run(Arc::new(PartialPollErrorSource { wr_id: p_wr }), |ev| {
                p_disp.dispatch_batch(ev);
            })
            .await
            .unwrap_err();
        assert!(matches!(p_err, RdmaError::QpFatal(_)));
        tokio::time::timeout(Duration::from_secs(1), p_fut)
            .await
            .expect("partial poll completion must be delivered before error exit")
            .unwrap();
    }

    #[test]
    fn batch_seal_coalesces_threshold_expiry_and_manual_seal() {
        let seal = BatchSeal::new(BatchSealConfig {
            max_batch: 3,
            max_coalesce_delay: Duration::from_millis(10),
        })
        .unwrap();
        let t0 = Instant::now();

        assert_eq!(
            seal.push_at(1, t0),
            BatchSealOutcome::Queued { buffered: 1 }
        );
        assert_eq!(
            seal.push_at(2, t0 + Duration::from_millis(5)),
            BatchSealOutcome::Queued { buffered: 2 }
        );
        assert!(seal
            .flush_if_expired_at(t0 + Duration::from_millis(9))
            .is_none());
        assert_eq!(
            seal.push_at(3, t0 + Duration::from_millis(9)),
            BatchSealOutcome::Sealed(vec![1, 2, 3])
        );
        assert_eq!(seal.buffered_len(), 0);

        let t1 = t0 + Duration::from_millis(20);
        assert_eq!(
            seal.push_at(4, t1),
            BatchSealOutcome::Queued { buffered: 1 }
        );
        assert_eq!(
            seal.flush_if_expired_at(t1 + Duration::from_millis(10)),
            Some(vec![4])
        );

        assert_eq!(seal.push(5), BatchSealOutcome::Queued { buffered: 1 });
        assert_eq!(seal.seal(), vec![5]);
        assert!(seal.seal().is_empty());

        let stats = seal.stats();
        assert_eq!(stats.items_pushed, 5);
        assert_eq!(stats.batches_sealed, 3);
        assert_eq!(stats.threshold_seals, 1);
        assert_eq!(stats.expired_seals, 1);
        assert_eq!(stats.manual_seals, 1);
    }

    #[test]
    fn fence_rendezvous_matches_either_arrival_order_and_isolates_sessions() {
        let table = FenceRendezvous::<&'static str>::new();
        let s100 = table.register_session(100).unwrap();
        let s200 = table.register_session(200).unwrap();
        let s300 = table.register_session(300).unwrap();
        let s400 = table.register_session(400).unwrap();
        let s500 = table.register_session(500).unwrap();
        let s600 = table.register_session(600).unwrap();
        let bogus = RendezvousSessionToken {
            session_nonce: 999,
            epoch: 1,
        };
        assert!(matches!(
            table.arrive_imm(bogus, 1),
            Err(RdmaError::QpFatal(_))
        ));

        // Case 1: Imm arrives before ORPC header.
        assert_eq!(
            table.arrive_imm(s100, 1).unwrap(),
            RendezvousState::WaitingPeer
        );
        // Same seq_id on a different session_nonce must not match session 100!
        assert_eq!(
            table.arrive_orpc(s200, 1, "sess-200").unwrap(),
            RendezvousState::WaitingPeer
        );
        assert_eq!(
            table.arrive_orpc(s100, 1, "sess-100").unwrap(),
            RendezvousState::BothArrived("sess-100")
        );

        // Case 2: ORPC header arrives before Imm.
        assert_eq!(
            table.arrive_orpc(s100, 2, "early-orpc").unwrap(),
            RendezvousState::WaitingPeer
        );
        assert_eq!(
            table.arrive_imm(s100, 2).unwrap(),
            RendezvousState::BothArrived("early-orpc")
        );

        // Duplicate arrival fails cleanly both before AND after rendezvous completion.
        assert!(matches!(
            table.arrive_orpc(s200, 1, "dup"),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_imm(s100, 1),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_orpc(s100, 2, "dup-after"),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 1);
        assert_eq!(table.purge_session(s200), 1);
        assert_eq!(table.pending_len(), 0);
        assert_eq!(table.purge_session(s100), 0);

        // Stale sequence IDs retired beyond MAX_SESSION_COMPLETED_WINDOW must still be rejected.
        for seq in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32 + 5) {
            assert_eq!(
                table.arrive_imm(s300, seq).unwrap(),
                RendezvousState::WaitingPeer
            );
            assert_eq!(
                table.arrive_orpc(s300, seq, "ok").unwrap(),
                RendezvousState::BothArrived("ok")
            );
        }
        assert!(matches!(
            table.arrive_imm(s300, 1),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_orpc(s300, 2, "stale"),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 0);

        // Long-tail out-of-order pending entry (`seq=1`) must survive completing 2..=4098 without
        // false retirement when `seq=1` IMM finally arrives.
        assert_eq!(
            table.arrive_orpc(s400, 1, "long-tail-1").unwrap(),
            RendezvousState::WaitingPeer
        );
        for seq in 2..=(MAX_SESSION_COMPLETED_WINDOW as u32 + 10) {
            assert_eq!(
                table.arrive_imm(s400, seq).unwrap(),
                RendezvousState::WaitingPeer
            );
            assert_eq!(
                table.arrive_orpc(s400, seq, "fast").unwrap(),
                RendezvousState::BothArrived("fast")
            );
        }
        assert_eq!(
            table.arrive_imm(s400, 1).unwrap(),
            RendezvousState::BothArrived("long-tail-1")
        );
        assert_eq!(table.pending_len(), 0);

        // Sparse non-contiguous completions up to MAX_SESSION_COMPLETED_WINDOW keep delayed pending
        // entries valid; exceeding MAX_SESSION_COMPLETED_WINDOW disjoint intervals retires session
        // cleanly with QpFatal so duplicate replay is never accepted.
        assert_eq!(
            table.arrive_orpc(s500, 1, "delayed-1").unwrap(),
            RendezvousState::WaitingPeer
        );
        for k in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32 - 1) {
            let seq = k * 2 + 2;
            assert_eq!(
                table.arrive_imm(s500, seq).unwrap(),
                RendezvousState::WaitingPeer
            );
            assert_eq!(
                table.arrive_orpc(s500, seq, "even").unwrap(),
                RendezvousState::BothArrived("even")
            );
        }
        assert_eq!(
            table.arrive_imm(s500, 1).unwrap(),
            RendezvousState::BothArrived("delayed-1")
        );
        assert!(matches!(
            table.arrive_imm(s500, 1),
            Err(RdmaError::QpFatal(_))
        ));

        // Completing 4096 sparse even IDs and then pushing a 4097th disjoint interval retires the
        // session cleanly without losing replay protection on `seq=2`.
        for k in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32) {
            let seq = k * 2;
            table.arrive_imm(s600, seq).unwrap();
            table.arrive_orpc(s600, seq, "even").unwrap();
        }
        assert_eq!(
            table.arrive_imm(s600, 100_001).unwrap(),
            RendezvousState::WaitingPeer
        );
        assert!(matches!(
            table.arrive_orpc(s600, 100_001, "overflow"),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_imm(s600, 2),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_orpc(s600, 2, "replay"),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.purge_session(s600), 0);

        // Cancelling a sequence (after ORPC arrival or preemptively before arrival) must prevent
        // late peer arrivals from recreating permanent unmatched pending entries.
        let s700 = table.register_session(700).unwrap();
        assert_eq!(
            table.arrive_orpc(s700, 10, "cancelled-10").unwrap(),
            RendezvousState::WaitingPeer
        );
        assert_eq!(table.cancel_seq(s700, 10).unwrap(), Some("cancelled-10"));
        assert_eq!(table.pending_len(), 0);
        assert!(matches!(
            table.arrive_imm(s700, 10),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 0);
        assert_eq!(table.cancel_seq(s700, 11).unwrap(), None);
        assert!(matches!(
            table.arrive_orpc(s700, 11, "late-11"),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 0);

        // Replay-window exhaustion on cancel_seq must surface QpFatal and drain all pending entries.
        let s750 = table.register_session(750).unwrap();
        assert_eq!(
            table
                .arrive_orpc(s750, 999_999, "orphan-before-cancel")
                .unwrap(),
            RendezvousState::WaitingPeer
        );
        for k in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32) {
            let seq = k * 2;
            table.arrive_imm(s750, seq).unwrap();
            table.arrive_orpc(s750, seq, "even").unwrap();
        }
        assert_eq!(table.pending_len(), 1);
        assert!(matches!(
            table.cancel_seq(s750, 100_001),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 0);
        assert!(matches!(
            table.cancel_seq(s750, 100_003),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_imm(s750, 999_999),
            Err(RdmaError::QpFatal(_))
        ));

        // Replay-window exhaustion must retire and drain all outstanding unmatched entries.
        let s800 = table.register_session(800).unwrap();
        assert_eq!(
            table.arrive_orpc(s800, 999_999, "orphan-pending").unwrap(),
            RendezvousState::WaitingPeer
        );
        for k in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32) {
            let seq = k * 2;
            table.arrive_imm(s800, seq).unwrap();
            table.arrive_orpc(s800, seq, "even").unwrap();
        }
        assert_eq!(table.pending_len(), 1);
        table.arrive_imm(s800, 100_001).unwrap();
        assert!(matches!(
            table.arrive_orpc(s800, 100_001, "overflow"),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.pending_len(), 0);

        // Process-wide unique epochs prevent stale tokens from a destroyed table from matching a
        // newly created FenceRendezvous table reusing the same `session_nonce` in the same order.
        let table_a = FenceRendezvous::<&'static str>::new();
        let table_b = FenceRendezvous::<&'static str>::new();
        let tok_a = table_a.register_session(42).unwrap();
        let tok_b = table_b.register_session(42).unwrap();
        assert_ne!(tok_a, tok_b);
        assert_eq!(
            table_b.arrive_orpc(tok_b, 1, "b").unwrap(),
            RendezvousState::WaitingPeer
        );
        assert!(matches!(
            table_b.arrive_imm(tok_a, 1),
            Err(RdmaError::QpFatal(_))
        ));
    }

    #[tokio::test]
    async fn alternating_spin_and_recheck_yield_cooperatively_and_phase_timing_freezes_on_exit() {
        struct AlwaysReadySource {
            limit: AtomicUsize,
        }
        impl CqSource for AlwaysReadySource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, max_batch: usize) -> RdmaResult<usize> {
                if self.limit.load(Ordering::Acquire) == 0 {
                    return Ok(0);
                }
                for _ in 0..max_batch {
                    if self.limit.load(Ordering::Acquire) == 0 {
                        break;
                    }
                    self.limit.fetch_sub(1, Ordering::AcqRel);
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 1,
                    });
                }
                Ok(out.len())
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }

        // Source returning 0 on first poll and 1 on immediate second poll (hits adaptive spin / post-arm recheck).
        struct AlternatingSource {
            toggle: AtomicBool,
            remaining: AtomicUsize,
        }
        impl CqSource for AlternatingSource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                if self.remaining.load(Ordering::Acquire) == 0 {
                    return Ok(0);
                }
                if self.toggle.fetch_xor(true, Ordering::AcqRel) {
                    self.remaining.fetch_sub(1, Ordering::AcqRel);
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 2,
                    });
                    Ok(1)
                } else {
                    Ok(0)
                }
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }

        let reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: 10,
            max_poll_batch: 4,
            busy_yield_interval: 1,
        })
        .unwrap();
        let handle = reactor.handle();
        let pre_run = handle.stats();
        assert_eq!(pre_run.poll_ns, 0);
        assert_eq!(pre_run.spin_ns, 0);
        assert_eq!(pre_run.sleep_ns, 0);

        let source = Arc::new(AlwaysReadySource {
            limit: AtomicUsize::new(10_000_000),
        });
        let r_task = tokio::spawn(reactor.run(Arc::clone(&source), |_| {}));
        tokio::task::yield_now().await;
        assert!(
            source.limit.load(Ordering::Acquire) > 0,
            "active-poll loop exhausted finite source without yielding control"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), r_task)
            .await
            .expect("reactor must yield cooperatively under sustained CQE batches")
            .unwrap()
            .unwrap();

        let exited_1 = handle.stats();
        std::thread::sleep(Duration::from_millis(30));
        let exited_2 = handle.stats();
        assert_eq!(exited_1.poll_ns, exited_2.poll_ns);
        assert_eq!(exited_1.spin_ns, exited_2.spin_ns);
        assert_eq!(exited_1.sleep_ns, exited_2.sleep_ns);

        for mode in [PollMode::Adaptive, PollMode::Event] {
            let alt_reactor = CqReactor::new(CqReactorConfig {
                poll_mode: mode,
                spin_grace_us: 50_000,
                max_poll_batch: 4,
                busy_yield_interval: 1,
            })
            .unwrap();
            let alt_handle = alt_reactor.handle();
            let alt_src = Arc::new(AlternatingSource {
                toggle: AtomicBool::new(false),
                remaining: AtomicUsize::new(10_000_000),
            });
            let alt_task = tokio::spawn(alt_reactor.run(Arc::clone(&alt_src), |_| {}));
            tokio::task::yield_now().await;
            assert!(
                alt_src.remaining.load(Ordering::Acquire) > 0,
                "alternating {mode:?} loop exhausted finite source without yielding control"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
            alt_handle.shutdown();
            tokio::time::timeout(Duration::from_secs(2), alt_task)
                .await
                .expect("alternating spin/recheck path must yield cooperatively")
                .unwrap()
                .unwrap();
        }

        // Immediate ready notifications in Event mode must traverse Step 3 -> Step 4 (`wakeups_total`)
        // cleanly and still honor cooperative yielding.
        struct ImmediateNotifySource {
            notify: Notify,
            deliver_on_next_poll: AtomicBool,
            remaining: AtomicUsize,
        }
        impl CqSource for ImmediateNotifySource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                if self.deliver_on_next_poll.swap(false, Ordering::AcqRel)
                    && self.remaining.fetch_sub(1, Ordering::AcqRel) > 0
                {
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 3,
                    });
                    return Ok(1);
                }
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                self.notify.notify_one();
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(async move {
                    self.notify.notified().await;
                    self.deliver_on_next_poll.store(true, Ordering::Release);
                    Ok(())
                })
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }

        let imm_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 2,
        })
        .unwrap();
        let imm_handle = imm_reactor.handle();
        let imm_src = Arc::new(ImmediateNotifySource {
            notify: Notify::new(),
            deliver_on_next_poll: AtomicBool::new(false),
            remaining: AtomicUsize::new(10_000_000),
        });
        let imm_task = tokio::spawn(imm_reactor.run(Arc::clone(&imm_src), |_| {}));
        tokio::task::yield_now().await;
        assert!(
            imm_src.remaining.load(Ordering::Acquire) > 0,
            "immediate-wakeup event loop exhausted finite source without yielding control"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
        imm_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), imm_task)
            .await
            .expect("immediate-wakeup event loop must yield cooperatively")
            .unwrap()
            .unwrap();
        assert!(
            imm_handle.stats().wakeups_total >= 10,
            "expected actual Step 3 wakeups, got {}",
            imm_handle.stats().wakeups_total
        );

        // Post-arm recheck hits must drain raced CQ notifications non-blockingly via `try_ack_notification`.
        struct RacedNotifySource {
            pending_notifications: AtomicUsize,
            deliver_now: AtomicBool,
            remaining: AtomicUsize,
        }
        impl CqSource for RacedNotifySource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                if self.deliver_now.swap(false, Ordering::AcqRel)
                    && self.remaining.fetch_sub(1, Ordering::AcqRel) > 0
                {
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 4,
                    });
                    return Ok(1);
                }
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                if self.remaining.load(Ordering::Acquire) > 0 {
                    self.pending_notifications.fetch_add(1, Ordering::AcqRel);
                    self.deliver_now.store(true, Ordering::Release);
                }
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                self.pending_notifications.store(0, Ordering::Release);
                Ok(())
            }
        }

        let raced_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Event,
            spin_grace_us: 0,
            max_poll_batch: 4,
            busy_yield_interval: 16,
        })
        .unwrap();
        let raced_handle = raced_reactor.handle();
        let raced_src = Arc::new(RacedNotifySource {
            pending_notifications: AtomicUsize::new(0),
            deliver_now: AtomicBool::new(false),
            remaining: AtomicUsize::new(10_000_000),
        });
        let raced_task = tokio::spawn(raced_reactor.run(Arc::clone(&raced_src), |_| {}));
        let deadline = Instant::now() + Duration::from_secs(2);
        while raced_handle.stats().race_caught_recheck_total < 100 {
            assert!(
                !raced_task.is_finished(),
                "reactor exited before reaching recheck target"
            );
            assert!(
                Instant::now() < deadline,
                "timed out waiting for race_caught_recheck_total progress"
            );
            tokio::task::yield_now().await;
        }
        raced_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), raced_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(raced_src.pending_notifications.load(Ordering::Acquire), 0);
        assert!(raced_handle.stats().race_caught_recheck_total >= 100);

        // Post-arm rechecks in Adaptive mode must retain `recently_active` so a subsequent empty
        // poll receives the adaptive spin budget rather than skipping straight back to arming.
        struct RecheckThenEmptySource {
            phase: AtomicUsize,
            deliver_on_recheck: AtomicBool,
        }
        impl CqSource for RecheckThenEmptySource {
            fn poll_batch(&self, out: &mut Vec<CqEvent>, _max_batch: usize) -> RdmaResult<usize> {
                if self.deliver_on_recheck.swap(false, Ordering::AcqRel) {
                    out.push(CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 5,
                    });
                    return Ok(1);
                }
                Ok(0)
            }
            fn in_flight_count(&self) -> usize {
                0
            }
            fn arm_notification(&self) -> RdmaResult<()> {
                let p = self.phase.fetch_add(1, Ordering::AcqRel);
                if p < 3 {
                    self.deliver_on_recheck.store(true, Ordering::Release);
                }
                Ok(())
            }
            fn wait_notified(&self) -> CqNotifyFuture<'_> {
                Box::pin(std::future::pending())
            }
            fn try_ack_notification(&self) -> RdmaResult<()> {
                Ok(())
            }
        }

        let spin_recheck_reactor = CqReactor::new(CqReactorConfig {
            poll_mode: PollMode::Adaptive,
            spin_grace_us: 200,
            max_poll_batch: 4,
            busy_yield_interval: 64,
        })
        .unwrap();
        let spin_recheck_handle = spin_recheck_reactor.handle();
        let spin_recheck_src = Arc::new(RecheckThenEmptySource {
            phase: AtomicUsize::new(0),
            deliver_on_recheck: AtomicBool::new(false),
        });
        let spin_recheck_task = tokio::spawn(spin_recheck_reactor.run(spin_recheck_src, |_| {}));
        tokio::time::sleep(Duration::from_millis(20)).await;
        spin_recheck_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(2), spin_recheck_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(spin_recheck_handle.stats().spin_ns > 0);
    }

    #[test]
    fn dispatcher_drops_stale_generation_imm_and_guards_batch_seal_overflow() {
        let waiters = WaiterTable::new(4);
        let dispatcher = Arc::new(CqDispatcher::new(waiters));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen);

        struct DropUnregisterSink(Arc<CqDispatcher>);
        impl Drop for DropUnregisterSink {
            fn drop(&mut self) {
                self.0.unregister_imm_sink(ImmRegistration {
                    endpoint_idx: 99,
                    generation_tag: 1,
                    reg_epoch: 0,
                });
            }
        }
        let guard_arc = Arc::new(DropUnregisterSink(Arc::clone(&dispatcher)));
        let reg_1_10 = dispatcher
            .register_imm_sink(
                1,
                10,
                Arc::new(move |_| {
                    let _keep = &guard_arc;
                }),
            )
            .ok()
            .unwrap();
        // Occupied slots reject un-unregistered stale or competing registrations without overwriting.
        assert!(dispatcher
            .register_imm_sink(1, 9, Arc::new(|_| {}))
            .is_err());
        // Unregistering with stale generation 9 must NOT remove generation 10.
        assert!(!dispatcher.unregister_imm_sink(ImmRegistration {
            endpoint_idx: 1,
            generation_tag: 9,
            reg_epoch: reg_1_10.reg_epoch,
        }));
        // Unregistering generation 10 drops its sink cleanly outside the lock, freeing slot 1.
        assert!(dispatcher.unregister_imm_sink(reg_1_10));
        let reg_1_11 = dispatcher
            .register_imm_sink(
                1,
                11,
                Arc::new(move |ev| {
                    seen_clone.lock().push(ev);
                }),
            )
            .ok()
            .unwrap();
        // Delayed registration for generation 10 cannot clobber live generation 11.
        assert!(dispatcher
            .register_imm_sink(1, 10, Arc::new(|_| {}))
            .is_err());
        dispatcher.dispatch_batch(&[
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 10,
                imm_data: 555,
            },
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 11,
                imm_data: 777,
            },
        ]);
        assert_eq!(seen.lock().as_slice(), &[ImmEvent { seq_id: 777 }]);
        assert!(dispatcher.unregister_imm_sink(reg_1_11));
        // Even after unregistering, reusing generation 11 or rolling back to 10 must be rejected
        // so queued stale CQEs cannot hit a recycled generation, while fresh generation 12 works.
        assert!(dispatcher
            .register_imm_sink(1, 11, Arc::new(|_| {}))
            .is_err());
        assert!(dispatcher
            .register_imm_sink(1, 10, Arc::new(|_| {}))
            .is_err());
        let stale_dispatched = Arc::new(AtomicBool::new(false));
        let sd_clone = Arc::clone(&stale_dispatched);
        let reg_1_12 = dispatcher
            .register_imm_sink(
                1,
                12,
                Arc::new(move |_| {
                    sd_clone.store(true, Ordering::Release);
                }),
            )
            .ok()
            .unwrap();
        dispatcher.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 1,
            generation_tag: 11,
            imm_data: 888,
        }]);
        assert!(!stale_dispatched.load(Ordering::Acquire));
        assert!(dispatcher.unregister_imm_sink(reg_1_12));
        // Reaching u16::MAX retires the endpoint slot until a verified CQ drain reset.
        let reg_1_max = dispatcher
            .register_imm_sink(1, u16::MAX, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(dispatcher.unregister_imm_sink(reg_1_max));
        assert!(dispatcher
            .register_imm_sink(1, u16::MAX, Arc::new(|_| {}))
            .is_err());
        assert!(dispatcher
            .register_imm_sink(1, 1, Arc::new(|_| {}))
            .is_err());
        // SAFETY: Test owns the local dispatcher and verified no stale CQEs exist.
        assert!(unsafe { dispatcher.reset_endpoint_after_verified_cq_drain(1) });
        let reg_1_1 = dispatcher
            .register_imm_sink(1, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(dispatcher.unregister_imm_sink(reg_1_1));

        // Blocking inside an active `dispatch_batch` prevents generation reset until the batch ends.
        let entered_ev1 = Arc::new(std::sync::Barrier::new(2));
        let release_ev1 = Arc::new(std::sync::Barrier::new(2));
        let entered_clone = Arc::clone(&entered_ev1);
        let release_clone = Arc::clone(&release_ev1);
        let reg_1_2a = dispatcher
            .register_imm_sink(
                1,
                2,
                Arc::new(move |_| {
                    entered_clone.wait();
                    release_clone.wait();
                }),
            )
            .ok()
            .unwrap();
        let disp_thread_ref = Arc::clone(&dispatcher);
        let disp_handle = std::thread::spawn(move || {
            disp_thread_ref.dispatch_batch(&[
                CqEvent::RecvImm {
                    endpoint_idx: 1,
                    generation_tag: 2,
                    imm_data: 1,
                },
                CqEvent::RecvImm {
                    endpoint_idx: 1,
                    generation_tag: 2,
                    imm_data: 2,
                },
            ]);
        });
        entered_ev1.wait();
        assert!(dispatcher.unregister_imm_sink(reg_1_2a));
        // Must reject reset while `dispatch_batch` is active holding the second polled event!
        assert!(!unsafe { dispatcher.reset_endpoint_after_verified_cq_drain(1) });
        assert!(dispatcher
            .register_imm_sink(1, 2, Arc::new(|_| {}))
            .is_err());
        release_ev1.wait();
        disp_handle.join().unwrap();
        // Once `dispatch_batch` completes and inline/reaper teardown finishes, reset succeeds cleanly.
        let reset_deadline = Instant::now() + Duration::from_secs(2);
        while !unsafe { dispatcher.reset_endpoint_after_verified_cq_drain(1) } {
            assert!(Instant::now() < reset_deadline);
            std::thread::yield_now();
        }
        let reg_1_2b = dispatcher
            .register_imm_sink(1, 2, Arc::new(|_| {}))
            .ok()
            .unwrap();
        // Old registration handle from before reset must NOT unregister the recycled slot!
        assert!(!dispatcher.unregister_imm_sink(reg_1_2a));
        assert!(dispatcher.unregister_imm_sink(reg_1_2b));

        // Pinning a snapshot across unregistration when the sink captures `Arc<CqDispatcher>` must
        // reclaim immediately when the final pin drops, without retaining a permanent cycle.
        let cycle_waiters = WaiterTable::new(4);
        let cycle_disp = Arc::new(CqDispatcher::new(Arc::clone(&cycle_waiters)));
        let cycle_weak = Arc::downgrade(&cycle_disp);
        let captured = Arc::clone(&cycle_disp);
        let cycle_reg = cycle_disp
            .register_imm_sink(
                7,
                1,
                Arc::new(move |_| {
                    let _ = &captured;
                }),
            )
            .ok()
            .unwrap();
        let held_pin = cycle_disp.pin_slot(7).unwrap();
        assert!(cycle_disp.unregister_imm_sink(cycle_reg));
        assert!(cycle_weak.upgrade().is_some());
        drop(held_pin);
        drop(cycle_disp);
        let cycle_deadline = Instant::now() + Duration::from_secs(2);
        while cycle_weak.upgrade().is_some() {
            assert!(
                Instant::now() < cycle_deadline,
                "retired IMM snapshot retained CqDispatcher reference cycle"
            );
            std::thread::yield_now();
        }

        // Panicking inside one callback in `dispatch_batch` must isolate the panic so remaining
        // harvested CQEs (both WorkCompletion and RecvImm) are still delivered before unwinding.
        let panic_waiters = WaiterTable::new(4);
        let panic_disp = Arc::new(CqDispatcher::new(Arc::clone(&panic_waiters)));
        assert!(panic_disp
            .register_imm_sink(0, 1, Arc::new(|_| panic!("simulated IMM sink panic")),)
            .is_ok());
        let sibling_wr = panic_waiters.allocate(0).unwrap();
        let sibling_fut = CompletionFuture::pending(Arc::clone(&panic_waiters), sibling_wr, None);
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            panic_disp.dispatch_batch(&[
                CqEvent::RecvImm {
                    endpoint_idx: 0,
                    generation_tag: 1,
                    imm_data: 1,
                },
                CqEvent::WorkCompletion {
                    wr_id: sibling_wr,
                    result: Ok(()),
                },
            ]);
        }));
        assert!(panic_res.is_err());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            Future::poll(std::pin::pin!(sibling_fut), &mut cx),
            std::task::Poll::Ready(Ok(()))
        ));

        // Self-unregistering sink whose captured state panics on Drop must ALSO be isolated so
        // subsequent `RecvImm` events in the same batch are still delivered.
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("simulated sink Drop panic");
            }
        }
        let drop_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let d_self = Arc::clone(&drop_disp);
        let drop_reg_holder = Arc::new(std::sync::Mutex::new(None));
        let drop_reg_cb = Arc::clone(&drop_reg_holder);
        let guard_drop = PanicOnDrop;
        let drop_reg = drop_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _hold = &guard_drop;
                    if let Some(reg) = *drop_reg_cb.lock().unwrap() {
                        d_self.unregister_imm_sink(reg);
                    }
                }),
            )
            .ok()
            .unwrap();
        *drop_reg_holder.lock().unwrap() = Some(drop_reg);
        let sibling_imm = Arc::new(AtomicUsize::new(0));
        let sibling_imm_c = Arc::clone(&sibling_imm);
        assert!(drop_disp
            .register_imm_sink(
                2,
                1,
                Arc::new(move |ev| {
                    sibling_imm_c.store(ev.seq_id as usize, Ordering::Release);
                }),
            )
            .is_ok());
        let drop_panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop_disp.dispatch_batch(&[
                CqEvent::RecvImm {
                    endpoint_idx: 1,
                    generation_tag: 1,
                    imm_data: 1,
                },
                CqEvent::RecvImm {
                    endpoint_idx: 2,
                    generation_tag: 1,
                    imm_data: 4242,
                },
            ]);
        }));
        // Self-unregistering sink offloads its panicking Drop to the background reaper so
        // `dispatch_batch` returns `Ok(())` without running the destructor on the CQ thread.
        assert!(drop_panic.is_ok());
        assert_eq!(sibling_imm.load(Ordering::Acquire), 4242);

        // Secondary panic payloads whose Drop itself panics must also be isolated so the batch
        // continues delivering all remaining CQEs.
        let sec_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        assert!(sec_disp
            .register_imm_sink(1, 1, Arc::new(|_| panic!("first panic")))
            .is_ok());
        assert!(sec_disp
            .register_imm_sink(2, 1, Arc::new(|_| std::panic::panic_any(PanicOnDrop)))
            .is_ok());
        let tail_seen = Arc::new(AtomicUsize::new(0));
        let tail_seen_c = Arc::clone(&tail_seen);
        assert!(sec_disp
            .register_imm_sink(
                3,
                1,
                Arc::new(move |ev| {
                    tail_seen_c.store(ev.seq_id as usize, Ordering::Release);
                }),
            )
            .is_ok());
        let sec_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sec_disp.dispatch_batch(&[
                CqEvent::RecvImm {
                    endpoint_idx: 1,
                    generation_tag: 1,
                    imm_data: 1,
                },
                CqEvent::RecvImm {
                    endpoint_idx: 2,
                    generation_tag: 1,
                    imm_data: 2,
                },
                CqEvent::RecvImm {
                    endpoint_idx: 3,
                    generation_tag: 1,
                    imm_data: 333,
                },
            ]);
        }));
        assert!(sec_res.is_err());
        assert_eq!(tail_seen.load(Ordering::Acquire), 333);

        // Self-unregistering sink that BOTH panics inside the callback AND captures a Drop-panicking
        // guard must NOT double-panic abort; subsequent sibling CQEs must still be delivered.
        let both_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let b_self = Arc::clone(&both_disp);
        let both_reg_holder = Arc::new(std::sync::Mutex::new(None));
        let both_reg_cb = Arc::clone(&both_reg_holder);
        let b_guard = PanicOnDrop;
        let both_reg = both_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _hold = &b_guard;
                    if let Some(reg) = *both_reg_cb.lock().unwrap() {
                        b_self.unregister_imm_sink(reg);
                    }
                    panic!("callback panic before panicking Drop");
                }),
            )
            .ok()
            .unwrap();
        *both_reg_holder.lock().unwrap() = Some(both_reg);
        let both_sib = Arc::new(AtomicUsize::new(0));
        let both_sib_c = Arc::clone(&both_sib);
        assert!(both_disp
            .register_imm_sink(
                2,
                1,
                Arc::new(move |ev| {
                    both_sib_c.store(ev.seq_id as usize, Ordering::Release);
                }),
            )
            .is_ok());
        let both_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            both_disp.dispatch_batch(&[
                CqEvent::RecvImm {
                    endpoint_idx: 1,
                    generation_tag: 1,
                    imm_data: 1,
                },
                CqEvent::RecvImm {
                    endpoint_idx: 2,
                    generation_tag: 1,
                    imm_data: 7777,
                },
            ]);
        }));
        assert!(both_res.is_err());
        assert_eq!(both_sib.load(Ordering::Acquire), 7777);

        // Single registered sink (without unregistering) whose callback panics AND whose captured
        // guard panics on Drop when the last owned CqDispatcher unwinds must NOT double-panic abort!
        let unwind_disp = CqDispatcher::try_new(WaiterTable::new(4)).unwrap();
        let u_guard = PanicOnDrop;
        assert!(unwind_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &u_guard;
                    panic!("registered callback panic unwinding owned dispatcher");
                }),
            )
            .is_ok());
        let unwind_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            unwind_disp.dispatch_batch(&[CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 1,
                imm_data: 1,
            }]);
        }));
        assert!(unwind_res.is_err());

        // Self-unregistering sink whose destructor waits on a sibling event in the same batch must
        // offload that destructor to the background reaper so the sibling delivers immediately!
        // Report both the recv result and executing thread ID out-of-band so assertions run on the
        // test thread rather than inside `drop_sink_isolated` (which swallows Drop panics).
        type DropOutcome = (
            Result<(), std::sync::mpsc::RecvTimeoutError>,
            std::thread::ThreadId,
        );
        type BlockingChannels = (
            std::sync::mpsc::Receiver<()>,
            std::sync::mpsc::Sender<DropOutcome>,
        );
        struct BlockingUntilSibling(std::sync::Mutex<Option<BlockingChannels>>);
        impl Drop for BlockingUntilSibling {
            fn drop(&mut self) {
                if let Some((rx, report_tx)) = self.0.lock().unwrap().take() {
                    let res = rx.recv_timeout(Duration::from_secs(2));
                    let _ = report_tx.send((res, std::thread::current().id()));
                }
            }
        }
        let dispatch_tid = std::thread::current().id();
        let offload_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let (sib_tx, sib_rx) = std::sync::mpsc::channel();
        let (drop_report_tx, drop_report_rx) = std::sync::mpsc::channel();
        let block_cap = BlockingUntilSibling(std::sync::Mutex::new(Some((sib_rx, drop_report_tx))));
        let d_off = Arc::clone(&offload_disp);
        let off_reg_holder = Arc::new(std::sync::Mutex::new(None));
        let off_reg_cb = Arc::clone(&off_reg_holder);
        let off_reg = offload_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &block_cap;
                    if let Some(reg) = *off_reg_cb.lock().unwrap() {
                        d_off.unregister_imm_sink(reg);
                    }
                }),
            )
            .ok()
            .unwrap();
        *off_reg_holder.lock().unwrap() = Some(off_reg);
        let sib_delivered = Arc::new(AtomicBool::new(false));
        let sib_del_c = Arc::clone(&sib_delivered);
        assert!(offload_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    sib_del_c.store(true, Ordering::Release);
                    let _ = sib_tx.send(());
                }),
            )
            .is_ok());
        offload_disp.dispatch_batch(&[
            CqEvent::RecvImm {
                endpoint_idx: 0,
                generation_tag: 1,
                imm_data: 1,
            },
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 1,
                imm_data: 2,
            },
        ]);
        assert!(sib_delivered.load(Ordering::Acquire));
        let (drop_res, drop_tid) = drop_report_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("offloaded destructor must report completion");
        assert!(
            drop_res.is_ok(),
            "sibling CQE must unblock offloaded destructor cleanly: {drop_res:?}"
        );
        assert_ne!(
            drop_tid, dispatch_tid,
            "sink destructor must run on the reaper thread, never inline on the CQ dispatch thread"
        );

        // Reentrant unregistration inside a `WaiterTable::complete` waker during `dispatch_batch`
        // (even without any active `PinnedSnapshot`) must also offload snapshot teardown to the
        // reaper so subsequent sibling CQEs in the same batch still dispatch cleanly!
        let re_waiters = WaiterTable::new(4);
        let re_disp = Arc::new(CqDispatcher::new(Arc::clone(&re_waiters)));
        let (re_sib_tx, re_sib_rx) = std::sync::mpsc::channel();
        let (re_report_tx, re_report_rx) = std::sync::mpsc::channel();
        let re_cap = BlockingUntilSibling(std::sync::Mutex::new(Some((re_sib_rx, re_report_tx))));
        let re_reg = re_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &re_cap;
                }),
            )
            .ok()
            .unwrap();
        let re_sib_delivered = Arc::new(AtomicBool::new(false));
        let re_sib_c = Arc::clone(&re_sib_delivered);
        assert!(re_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    re_sib_c.store(true, Ordering::Release);
                    let _ = re_sib_tx.send(());
                }),
            )
            .is_ok());
        struct UnregisterOnWake {
            disp: Arc<CqDispatcher>,
            reg: ImmRegistration,
        }
        unsafe fn uow_clone(ptr: *const ()) -> std::task::RawWaker {
            let arc = Arc::from_raw(ptr as *const UnregisterOnWake);
            let cloned = Arc::clone(&arc);
            std::mem::forget(arc);
            std::task::RawWaker::new(Arc::into_raw(cloned) as *const (), &UOW_VTABLE)
        }
        unsafe fn uow_wake(ptr: *const ()) {
            let arc = Arc::from_raw(ptr as *const UnregisterOnWake);
            arc.disp.unregister_imm_sink(arc.reg);
        }
        unsafe fn uow_wake_by_ref(ptr: *const ()) {
            let arc = Arc::from_raw(ptr as *const UnregisterOnWake);
            arc.disp.unregister_imm_sink(arc.reg);
            std::mem::forget(arc);
        }
        unsafe fn uow_drop(ptr: *const ()) {
            drop(Arc::from_raw(ptr as *const UnregisterOnWake));
        }
        static UOW_VTABLE: std::task::RawWakerVTable =
            std::task::RawWakerVTable::new(uow_clone, uow_wake, uow_wake_by_ref, uow_drop);
        let wake_state = Arc::new(UnregisterOnWake {
            disp: Arc::clone(&re_disp),
            reg: re_reg,
        });
        let custom_waker = unsafe {
            std::task::Waker::from_raw(std::task::RawWaker::new(
                Arc::into_raw(wake_state) as *const (),
                &UOW_VTABLE,
            ))
        };
        let wr_id = re_waiters.allocate(0).unwrap();
        let mut fut = std::pin::pin!(CompletionFuture::pending(
            Arc::clone(&re_waiters),
            wr_id,
            None
        ));
        let mut cx = std::task::Context::from_waker(&custom_waker);
        assert!(matches!(
            std::future::Future::poll(fut.as_mut(), &mut cx),
            std::task::Poll::Pending
        ));
        re_disp.dispatch_batch(&[
            CqEvent::WorkCompletion {
                wr_id,
                result: Ok(()),
            },
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 1,
                imm_data: 7,
            },
        ]);
        assert!(re_sib_delivered.load(Ordering::Acquire));
        let (re_drop_res, re_drop_tid) = re_report_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("waker-triggered teardown must offload to reaper");
        assert!(
            re_drop_res.is_ok(),
            "sibling CQE must unblock waker-offloaded destructor: {re_drop_res:?}"
        );
        assert_ne!(
            re_drop_tid, dispatch_tid,
            "waker-triggered sink destructor must not run on the CQ dispatch thread"
        );
        assert!(matches!(
            std::future::Future::poll(fut.as_mut(), &mut cx),
            std::task::Poll::Ready(Ok(()))
        ));

        // Bounds check: outstanding active + queued reclaims must be bounded (mass teardown of N
        // endpoints during CQ dispatch retains at most N single-slot items <= limit, never
        // O(N^2) snapshot copies), non-CQ registration applies backpressure, reentrant CQ rejected
        // registration offloads to reaper, and reaper-thread registration never deadlocks on its
        // own budget!
        let bp_disp =
            Arc::new(CqDispatcher::try_new_with_max_outstanding(WaiterTable::new(4), 3).unwrap());
        let (rel1_tx, rel1_rx) = std::sync::mpsc::channel();
        let (rep1_tx, rep1_rx) = std::sync::mpsc::channel();
        let cap1 = BlockingUntilSibling(std::sync::Mutex::new(Some((rel1_rx, rep1_tx))));
        let bp_reg0 = bp_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &cap1;
                }),
            )
            .ok()
            .unwrap();
        let bp_sib_hit = Arc::new(AtomicBool::new(false));
        let bp_sib_c = Arc::clone(&bp_sib_hit);
        assert!(bp_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    bp_sib_c.store(true, Ordering::Release);
                }),
            )
            .is_ok());
        let (rel2_tx, rel2_rx) = std::sync::mpsc::channel();
        let (rep2_tx, rep2_rx) = std::sync::mpsc::channel();
        let cap2 = BlockingUntilSibling(std::sync::Mutex::new(Some((rel2_rx, rep2_tx))));
        let bp_reg2 = bp_disp
            .register_imm_sink(
                2,
                1,
                Arc::new(move |_| {
                    let _ = &cap2;
                }),
            )
            .ok()
            .unwrap();
        // Pin & unregister slots 0 and 2 so reaper blocks on 0 while 2 sits queued, and slot 1
        // stays active (`outstanding_count() == 3`, matching `max_outstanding = 3`).
        let pin1 = bp_disp.pin_slot(0).unwrap();
        assert!(bp_disp.unregister_imm_sink(bp_reg0));
        drop(pin1);
        let pin2 = bp_disp.pin_slot(2).unwrap();
        assert!(bp_disp.unregister_imm_sink(bp_reg2));
        drop(pin2);
        assert_eq!(bp_disp.reaper_ctrl.outstanding_count(), 3);

        // Non-blocking `try_register_imm_sink` on a saturated dispatcher must return `Err(sink)`
        // immediately outside CQ dispatch without blocking on `wait_cv`!
        let sat_nonblock = Arc::new(AtomicBool::new(false));
        let sat_nonblock_c = Arc::clone(&sat_nonblock);
        let sat_ret = bp_disp
            .try_register_imm_sink(
                3,
                1,
                Arc::new(move |_| {
                    sat_nonblock_c.store(true, Ordering::Release);
                }),
            )
            .unwrap_err();
        assert_eq!(bp_disp.reaper_ctrl.outstanding_count(), 3);

        // Reentrant duplicate / budget-exhausted registration inside CQ dispatch must return
        // `Err(original_sink)` non-blocking without dropping `rej_cap` internally or overflowing!
        let (rej_sib_tx, rej_sib_rx) = std::sync::mpsc::channel();
        let (rej_rep_tx, rej_rep_rx) = std::sync::mpsc::channel();
        let rej_cap = BlockingUntilSibling(std::sync::Mutex::new(Some((rej_sib_rx, rej_rep_tx))));
        {
            let _sim_dispatch = DispatchGuard::enter(&bp_disp.active_dispatches);
            let rej_returned = bp_disp
                .register_imm_sink(
                    1,
                    1,
                    Arc::new(move |_| {
                        let _ = &rej_cap;
                    }),
                )
                .unwrap_err();
            assert_eq!(bp_disp.reaper_ctrl.outstanding_count(), 3);
            for i in 0..100u32 {
                assert!(bp_disp
                    .try_register_imm_sink(100 + i, 1, Arc::new(|_| {}))
                    .is_err());
            }
            assert_eq!(bp_disp.reaper_ctrl.outstanding_count(), 3);
            let _ = rej_sib_tx.send(());
            assert!(rej_rep_rx.try_recv().is_err());
            drop(rej_returned);
            assert!(rej_rep_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .0
                .is_ok());
        }
        // Outside CQ dispatch, `register_imm_sink` blocks on backpressure until reaper drains.
        let (reg_done_tx, reg_done_rx) = std::sync::mpsc::channel();
        let bp_disp_bg = Arc::clone(&bp_disp);
        let bp_thread = std::thread::spawn(move || {
            let ok = bp_disp_bg.register_imm_sink(3, 1, Arc::new(|_| {})).is_ok();
            let _ = reg_done_tx.send(ok);
        });
        assert!(reg_done_rx.recv_timeout(Duration::from_millis(80)).is_err());
        // Sibling CQ dispatch continues unhindered while registration waits.
        bp_disp.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 1,
            generation_tag: 1,
            imm_data: 9,
        }]);
        assert!(bp_sib_hit.load(Ordering::Acquire));
        // Unblock destructors -> reaper drains -> blocked registration wakes & succeeds.
        let _ = rel1_tx.send(());
        let _ = rel2_tx.send(());
        assert!(rep1_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .0
            .is_ok());
        assert!(rep2_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .0
            .is_ok());
        assert!(reg_done_rx.recv_timeout(Duration::from_secs(2)).unwrap());
        bp_thread.join().unwrap();
        // Wait for the reaper to finish `release_one()` for slot 2 (since `rep2_rx` fires right
        // before `release_one()` runs) so two of the three slots are definitely released!
        let bp_rel_wait = Instant::now() + Duration::from_secs(2);
        while bp_disp.reaper_ctrl.outstanding_count() > 2 && Instant::now() < bp_rel_wait {
            std::thread::yield_now();
        }
        assert!(bp_disp.reaper_ctrl.outstanding_count() <= 2);
        // Verify original closure returned by `try_register_imm_sink` can be registered cleanly
        // and is the real original closure (not a dummy closure).
        assert!(bp_disp.try_register_imm_sink(4, 1, sat_ret).is_ok());
        bp_disp.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 4,
            generation_tag: 1,
            imm_data: 1,
        }]);
        assert!(sat_nonblock.load(Ordering::Acquire));

        // Inline synchronous sink destruction inside `unregister_imm_sink` when budget is full must
        // release its reservation BEFORE invoking the destructor (so `register_imm_sink` inside the
        // destructor succeeds without stalling on its own slot!).
        let inline_disp =
            Arc::new(CqDispatcher::try_new_with_max_outstanding(WaiterTable::new(4), 1).unwrap());
        let (in_tx, in_rx) = std::sync::mpsc::channel();
        struct ReRegisterInInlineDrop {
            disp: std::sync::Weak<CqDispatcher>,
            tx: std::sync::mpsc::Sender<bool>,
        }
        impl Drop for ReRegisterInInlineDrop {
            fn drop(&mut self) {
                if let Some(d) = self.disp.upgrade() {
                    let _ = self
                        .tx
                        .send(d.register_imm_sink(2, 1, Arc::new(|_| {})).is_ok());
                }
            }
        }
        let in_cap = ReRegisterInInlineDrop {
            disp: Arc::downgrade(&inline_disp),
            tx: in_tx,
        };
        let in_reg = inline_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &in_cap;
                }),
            )
            .ok()
            .unwrap();
        assert!(inline_disp.unregister_imm_sink(in_reg));
        assert!(in_rx.recv_timeout(Duration::from_secs(2)).unwrap());

        // Reaper-thread reentrant `register_imm_sink` when budget is exhausted must return `Err`
        // immediately without deadlocking the reaper thread itself!
        let rtr_disp =
            Arc::new(CqDispatcher::try_new_with_max_outstanding(WaiterTable::new(4), 1).unwrap());
        let (rtr_res_tx, rtr_res_rx) = std::sync::mpsc::channel();
        struct ReaperRegisterOnDrop {
            disp: std::sync::Weak<CqDispatcher>,
            tx: std::sync::mpsc::Sender<bool>,
        }
        impl Drop for ReaperRegisterOnDrop {
            fn drop(&mut self) {
                if let Some(d) = self.disp.upgrade() {
                    let registered = d.register_imm_sink(9, 1, Arc::new(|_| {})).is_ok();
                    let _ = self.tx.send(registered);
                }
            }
        }
        let rtr_cap = ReaperRegisterOnDrop {
            disp: Arc::downgrade(&rtr_disp),
            tx: rtr_res_tx,
        };
        let rtr_reg = rtr_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &rtr_cap;
                }),
            )
            .ok()
            .unwrap();
        let rtr_pin = rtr_disp.pin_slot(0).unwrap();
        assert!(rtr_disp.unregister_imm_sink(rtr_reg));
        drop(rtr_pin);
        assert!(!rtr_res_rx.recv_timeout(Duration::from_secs(2)).unwrap());

        // Real `dispatch_batch` reentrant duplicate registration (occupied slot) must return the
        // EXACT original rejected closure to the caller (never swapped for a dummy closure),
        // defer its destruction off CQ when moved out of CQ, and keep zero cycle on `dup_disp`!
        let dup_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let dup_weak = Arc::downgrade(&dup_disp);
        let (dup_sib_tx, dup_sib_rx) = std::sync::mpsc::channel();
        let (dup_rep_tx, dup_rep_rx) = std::sync::mpsc::channel();
        let dup_cap = std::sync::Mutex::new(Some(BlockingUntilSibling(std::sync::Mutex::new(
            Some((dup_sib_rx, dup_rep_tx)),
        ))));
        let dup_weak_cb = Arc::downgrade(&dup_disp);
        let dup_orig_fired = Arc::new(AtomicBool::new(false));
        let dup_orig_c = Arc::clone(&dup_orig_fired);
        let (defer_drop_tx, defer_drop_rx) = std::sync::mpsc::channel();
        let dup_reg0 = dup_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    if let (Some(d), Some(cap)) =
                        (dup_weak_cb.upgrade(), dup_cap.lock().ok().unwrap().take())
                    {
                        let dup_orig_inner = Arc::clone(&dup_orig_c);
                        let ret = d
                            .try_register_imm_sink(
                                0,
                                1,
                                Arc::new(move |_| {
                                    let _ = &cap;
                                    dup_orig_inner.store(true, Ordering::Release);
                                }),
                            )
                            .unwrap_err();
                        let _ = defer_drop_tx.send(ret);
                    }
                }),
            )
            .ok()
            .unwrap();
        let dup_sib_ok = Arc::new(AtomicBool::new(false));
        let dup_sib_c = Arc::clone(&dup_sib_ok);
        let dup_reg1 = dup_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    dup_sib_c.store(true, Ordering::Release);
                    let _ = dup_sib_tx.send(());
                }),
            )
            .ok()
            .unwrap();
        dup_disp.dispatch_batch(&[
            CqEvent::RecvImm {
                endpoint_idx: 0,
                generation_tag: 1,
                imm_data: 1,
            },
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 1,
                imm_data: 2,
            },
        ]);
        assert!(dup_sib_ok.load(Ordering::Acquire));
        let returned_orig = defer_drop_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(dup_rep_rx.try_recv().is_err());
        assert!(dup_disp.unregister_imm_sink(dup_reg0));
        assert!(dup_disp.unregister_imm_sink(dup_reg1));
        let dup_reg2 = dup_disp
            .register_imm_sink(0, 2, returned_orig)
            .ok()
            .unwrap();
        dup_disp.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 0,
            generation_tag: 2,
            imm_data: 3,
        }]);
        assert!(
            dup_orig_fired.load(Ordering::Acquire),
            "rejected sink must preserve original closure identity rather than returning a dummy"
        );
        assert!(dup_rep_rx.try_recv().is_err());
        assert!(dup_disp.unregister_imm_sink(dup_reg2));
        let (dup_res, _dup_tid) = dup_rep_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(dup_res.is_ok());
        drop(dup_disp);
        let dup_deadline = Instant::now() + Duration::from_secs(2);
        while dup_weak.upgrade().is_some() {
            assert!(Instant::now() < dup_deadline, "dup_disp leaked a cycle");
            std::thread::yield_now();
        }

        // Endpoint domain bound prevents unbounded `last_generations` growth under sequential
        // monotonic endpoint churn, stale/occupied `register_imm_sink` rejects BEFORE blocking on
        // capacity, and concurrent dispatch on ep 0 never stalls registration on ep 1!
        // Endpoint domain & limit validation: invalid limits reject with `RdmaError::InvalidToken`
        // without allocating or panicking; out-of-range indices reject cleanly; held `wait_lock`
        // never blocks `try_register_imm_sink`!
        assert!(matches!(
            CqDispatcher::try_new_with_limits(WaiterTable::new(4), 0, 8),
            Err(RdmaError::InvalidToken(_))
        ));
        assert!(matches!(
            CqDispatcher::try_new_with_limits(WaiterTable::new(4), 4, 0),
            Err(RdmaError::InvalidToken(_))
        ));
        assert!(matches!(
            CqDispatcher::try_new_with_limits(WaiterTable::new(4), 4, usize::MAX),
            Err(RdmaError::InvalidToken(_))
        ));
        let dom_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 8).unwrap());
        let dom_reg0 = {
            // Holding `wait_lock` must NOT block `try_register_imm_sink`!
            let _hold_wait = dom_disp.reaper_ctrl.wait_lock.lock().unwrap();
            dom_disp
                .try_register_imm_sink(0, 2, Arc::new(|_| {}))
                .ok()
                .unwrap()
        };
        // With capacity 1/1 saturated by ep=0@gen2, registering stale/occupied gen=1 on ep=0
        // must fail immediately WITHOUT waiting on capacity!
        assert!(dom_disp.register_imm_sink(0, 1, Arc::new(|_| {})).is_err());
        // Two competing callers waiting on capacity for the same vacant slot (ep=2@gen1): once
        // ep=0 is released, one winner installs ep=2 while the loser must immediately wake and
        // fail without blocking until ep=2 unregisters!
        let dom_a = Arc::clone(&dom_disp);
        let dom_b = Arc::clone(&dom_disp);
        let (comp_tx, comp_rx) = std::sync::mpsc::channel();
        let comp_tx_b = comp_tx.clone();
        let h_a = std::thread::spawn(move || {
            let _ = comp_tx.send(dom_a.register_imm_sink(2, 1, Arc::new(|_| {})).ok());
        });
        let h_b = std::thread::spawn(move || {
            let _ = comp_tx_b.send(dom_b.register_imm_sink(2, 1, Arc::new(|_| {})).ok());
        });
        std::thread::sleep(Duration::from_millis(20));
        assert!(dom_disp.unregister_imm_sink(dom_reg0));
        let r1 = comp_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let r2 = comp_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let dom_reg2 = r1.xor(r2).expect(
            "exactly one competing caller must win and the loser must return Err without blocking",
        );
        h_a.join().unwrap();
        h_b.join().unwrap();
        assert!(dom_disp.unregister_imm_sink(dom_reg2));

        // High-contention two-thread `max_outstanding = 1` stress loop verifying capacity-release
        // wakeups are NEVER lost across `register_imm_sink` / `unregister_imm_sink` races!
        let stress_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        for round in 1..=200u16 {
            let gen_u = round;
            let stress_reg0 = stress_disp
                .register_imm_sink(0, gen_u, Arc::new(|_| {}))
                .ok()
                .unwrap();
            let sd_reg = Arc::clone(&stress_disp);
            let sd_unreg = Arc::clone(&stress_disp);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let reg_thread = std::thread::spawn(move || {
                let res = sd_reg.register_imm_sink(1, gen_u, Arc::new(|_| {})).ok();
                let _ = done_tx.send(res);
            });
            let unreg_thread = std::thread::spawn(move || {
                assert!(sd_unreg.unregister_imm_sink(stress_reg0));
            });
            let stress_reg1 = done_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap_or_else(|| panic!("lost capacity-release wakeup at round {round}"));
            reg_thread.join().unwrap();
            unreg_thread.join().unwrap();
            assert!(stress_disp.unregister_imm_sink(stress_reg1));
        }
        for ep in 1..8u32 {
            if ep == 2 {
                continue;
            }
            let reg_ep = dom_disp
                .register_imm_sink(ep, 1, Arc::new(|_| {}))
                .ok()
                .unwrap();
            assert!(dom_disp.unregister_imm_sink(reg_ep));
        }
        assert!(dom_disp.register_imm_sink(8, 1, Arc::new(|_| {})).is_err());
        assert_eq!(dom_disp.slots.len(), 8);
        assert_eq!(dom_disp.write_state.lock().last_generations.len(), 8);

        // Pre-reset `register_imm_sink` wait must be invalidated both when queued on `write_state`
        // (fast path) AND when blocked on capacity if `reset_endpoint_after_verified_cq_drain`
        // runs concurrently.
        let rst_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 1, 4).unwrap());
        // Case A: fast-path registration that captured pre-reset `reset_epoch` before acquiring
        // `write_state` must reject cleanly when `reset_endpoint_after_verified_cq_drain` runs
        // before it acquires `write_state`.
        let rst_reg3_retired = rst_disp
            .register_imm_sink(3, u16::MAX, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(rst_disp.unregister_imm_sink(rst_reg3_retired));
        let (wl_entered_tx, wl_entered_rx) = std::sync::mpsc::channel();
        let (wl_go_tx, wl_go_rx) = std::sync::mpsc::channel();
        *rst_disp.before_write_lock_hook.lock() = Some(Box::new(move || {
            let _ = wl_entered_tx.send(());
            let _ = wl_go_rx.recv_timeout(Duration::from_secs(2));
        }));
        let rst_bg_fast = Arc::clone(&rst_disp);
        let (rst_fast_tx, rst_fast_rx) = std::sync::mpsc::channel();
        let rst_fast_waiter = std::thread::spawn(move || {
            let _ = rst_fast_tx.send(
                rst_bg_fast
                    .register_imm_sink(3, 1, Arc::new(|_| {}))
                    .is_ok(),
            );
        });
        wl_entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(unsafe { rst_disp.reset_endpoint_after_verified_cq_drain(3) });
        let _ = wl_go_tx.send(());
        assert!(
            !rst_fast_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            "registration queued behind reset must abort instead of claiming recycled endpoint"
        );
        rst_fast_waiter.join().unwrap();

        // Case B: blocked capacity wait invalidated deterministically by concurrent reset.
        let rst_reg3_old = rst_disp
            .register_imm_sink(3, 10, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(rst_disp.unregister_imm_sink(rst_reg3_old));
        let rst_reg0 = rst_disp
            .register_imm_sink(0, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        let (cap_entered_tx, cap_entered_rx) = std::sync::mpsc::channel();
        *rst_disp.before_capacity_wait_hook.lock() = Some(Box::new(move || {
            let _ = cap_entered_tx.send(());
        }));
        let rst_bg = Arc::clone(&rst_disp);
        let (rst_tx, rst_rx) = std::sync::mpsc::channel();
        let rst_waiter = std::thread::spawn(move || {
            let _ = rst_tx.send(rst_bg.register_imm_sink(3, 11, Arc::new(|_| {})).is_ok());
        });
        cap_entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(unsafe { rst_disp.reset_endpoint_after_verified_cq_drain(3) });
        assert!(
            !rst_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            "blocked register_imm_sink must abort with Err when endpoint resets mid-wait"
        );
        rst_waiter.join().unwrap();
        assert!(rst_disp.unregister_imm_sink(rst_reg0));
        let rst_reg3 = rst_disp
            .register_imm_sink(3, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(rst_disp.unregister_imm_sink(rst_reg3));

        // Sustained concurrent `dispatch_batch` traffic across 8 threads on endpoint 0 must NOT
        // delay `register` / `try_register` on endpoint 1 OR starve `unregister_imm_sink` on ep 0!
        let conc_disp =
            Arc::new(CqDispatcher::try_new_with_limits(WaiterTable::new(4), 4, 8).unwrap());
        let stop_spin = Arc::new(AtomicBool::new(false));
        let conc_reg0 = conc_disp
            .register_imm_sink(0, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        let spinners: Vec<_> = (0..8)
            .map(|_| {
                let stop_c = Arc::clone(&stop_spin);
                let conc_bg = Arc::clone(&conc_disp);
                std::thread::spawn(move || {
                    let batch = [CqEvent::RecvImm {
                        endpoint_idx: 0,
                        generation_tag: 1,
                        imm_data: 1,
                    }];
                    while !stop_c.load(Ordering::Relaxed) {
                        conc_bg.dispatch_batch(&batch);
                    }
                })
            })
            .collect();
        let reg_start = Instant::now();
        let conc_reg1 = conc_disp
            .try_register_imm_sink(1, 1, Arc::new(|_| {}))
            .ok()
            .unwrap();
        assert!(
            reg_start.elapsed() < Duration::from_millis(100),
            "registering ep 1 must not be delayed by continuous ep 0 traffic"
        );
        let unreg_start = Instant::now();
        assert!(conc_disp.unregister_imm_sink(conc_reg0));
        assert!(
            unreg_start.elapsed() < Duration::from_millis(100),
            "unregistering ep 0 must not starve under continuous ep 0 readers: {:?}",
            unreg_start.elapsed()
        );
        // Rapidly interleave re-registration and unregistration on ep 0 under continuous 8-thread
        // reader hammering to exercise 2-bucket epoch flipping and revalidation.
        for gen_tag in 2..=64u16 {
            let reg = conc_disp
                .register_imm_sink(0, gen_tag, Arc::new(|_| {}))
                .ok()
                .unwrap();
            conc_disp.dispatch_batch(&[CqEvent::RecvImm {
                endpoint_idx: 0,
                generation_tag: gen_tag,
                imm_data: gen_tag as u32,
            }]);
            assert!(conc_disp.unregister_imm_sink(reg));
        }
        stop_spin.store(true, Ordering::Release);
        for spinner in spinners {
            spinner.join().unwrap();
        }
        assert!(conc_disp.unregister_imm_sink(conc_reg1));

        // Delayed reaper teardown for ep 0 must block `reset_endpoint_after_verified_cq_drain(0)`
        // until the old sink's destructor completely finishes (preventing a recycled ep=0@gen1
        // sink from being clobbered by a resuming stale destructor).
        let td_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let (td_enter_tx, td_enter_rx) = std::sync::mpsc::channel();
        let (td_go_tx, td_go_rx) = std::sync::mpsc::channel();
        let td_reg_shared = Arc::new(std::sync::Mutex::new(None));
        struct DelayedUnregisterDrop {
            disp: std::sync::Weak<CqDispatcher>,
            reg: Arc<std::sync::Mutex<Option<ImmRegistration>>>,
            entered: std::sync::mpsc::Sender<()>,
            go: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        }
        impl Drop for DelayedUnregisterDrop {
            fn drop(&mut self) {
                let _ = self.entered.send(());
                let _ = self.go.lock().unwrap().recv_timeout(Duration::from_secs(2));
                if let (Some(d), Some(reg)) = (self.disp.upgrade(), *self.reg.lock().unwrap()) {
                    let _ = d.unregister_imm_sink(reg);
                }
            }
        }
        let td_self = Arc::downgrade(&td_disp);
        let td_reg_cb = Arc::clone(&td_reg_shared);
        let td_drop_guard = DelayedUnregisterDrop {
            disp: Arc::downgrade(&td_disp),
            reg: Arc::clone(&td_reg_shared),
            entered: td_enter_tx,
            go: std::sync::Mutex::new(td_go_rx),
        };
        let td_reg0 = td_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &td_drop_guard;
                    if let (Some(d), Some(reg)) = (td_self.upgrade(), *td_reg_cb.lock().unwrap()) {
                        d.unregister_imm_sink(reg);
                    }
                }),
            )
            .ok()
            .unwrap();
        *td_reg_shared.lock().unwrap() = Some(td_reg0);
        td_disp.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 0,
            generation_tag: 1,
            imm_data: 1,
        }]);
        td_enter_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        // While old destructor is paused on the reaper thread, reset MUST return false!
        assert!(!unsafe { td_disp.reset_endpoint_after_verified_cq_drain(0) });
        assert!(td_disp.register_imm_sink(0, 1, Arc::new(|_| {})).is_err());
        let _ = td_go_tx.send(());
        let td_wait = Instant::now() + Duration::from_secs(2);
        while !unsafe { td_disp.reset_endpoint_after_verified_cq_drain(0) } {
            assert!(Instant::now() < td_wait);
            std::thread::yield_now();
        }
        let s2_hit = Arc::new(AtomicBool::new(false));
        let s2_hit_c = Arc::clone(&s2_hit);
        let td_reg0_new = td_disp
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    s2_hit_c.store(true, Ordering::Release);
                }),
            )
            .ok()
            .unwrap();
        // Stale old `ImmRegistration` from before reset must NOT unregister the recycled slot!
        assert!(!td_disp.unregister_imm_sink(td_reg0));
        td_disp.dispatch_batch(&[CqEvent::RecvImm {
            endpoint_idx: 0,
            generation_tag: 1,
            imm_data: 2,
        }]);
        assert!(s2_hit.load(Ordering::Acquire));
        assert!(td_disp.unregister_imm_sink(td_reg0_new));

        let disp_outer = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let disp_victim = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let (vic_sib_tx, vic_sib_rx) = std::sync::mpsc::channel();
        let (vic_rep_tx, vic_rep_rx) = std::sync::mpsc::channel();
        let vic_cap = BlockingUntilSibling(std::sync::Mutex::new(Some((vic_sib_rx, vic_rep_tx))));
        assert!(disp_victim
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    let _ = &vic_cap;
                }),
            )
            .is_ok());
        let drop_slot = std::sync::Mutex::new(Some(disp_victim));
        assert!(disp_outer
            .register_imm_sink(
                0,
                1,
                Arc::new(move |_| {
                    drop(drop_slot.lock().unwrap().take());
                }),
            )
            .is_ok());
        let outer_sib_ok = Arc::new(AtomicBool::new(false));
        let outer_sib_c = Arc::clone(&outer_sib_ok);
        assert!(disp_outer
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    outer_sib_c.store(true, Ordering::Release);
                    let _ = vic_sib_tx.send(());
                }),
            )
            .is_ok());
        disp_outer.dispatch_batch(&[
            CqEvent::RecvImm {
                endpoint_idx: 0,
                generation_tag: 1,
                imm_data: 1,
            },
            CqEvent::RecvImm {
                endpoint_idx: 1,
                generation_tag: 1,
                imm_data: 2,
            },
        ]);
        assert!(outer_sib_ok.load(Ordering::Acquire));
        let (vic_res, vic_tid) = vic_rep_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(vic_res.is_ok());
        assert_ne!(vic_tid, dispatch_tid);

        // Reaper thread must stay alive even when a sink destructor panics via `panic_any` with
        // a payload whose own `Drop` panics!
        struct PanicPayloadDrop;
        impl Drop for PanicPayloadDrop {
            fn drop(&mut self) {
                panic!("nested panic payload drop");
            }
        }
        struct PanicAnyOnDrop;
        impl Drop for PanicAnyOnDrop {
            fn drop(&mut self) {
                std::panic::panic_any(PanicPayloadDrop);
            }
        }
        let rp_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let rp_weak = Arc::downgrade(&rp_disp);
        let rp_cap = PanicAnyOnDrop;
        let rp_reg1 = rp_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &rp_cap;
                }),
            )
            .ok()
            .unwrap();
        let rp_same_snap_cap = Arc::clone(&rp_disp);
        let rp_reg3 = rp_disp
            .register_imm_sink(
                3,
                1,
                Arc::new(move |_| {
                    let _ = &rp_same_snap_cap;
                }),
            )
            .ok()
            .unwrap();
        // Both ep=1 (panicking destructor) and ep=3 (capturing Arc<CqDispatcher>) live in the
        // SAME pinned snapshot! Unregister both while pinned so ep=1 panics first inside drain_list
        // and ep=3 must still drop and release `rp_disp`.
        let rp_pin = rp_disp.pin_slot(1).unwrap();
        assert!(rp_disp.unregister_imm_sink(rp_reg1));
        assert!(rp_disp.unregister_imm_sink(rp_reg3));
        drop(rp_pin);
        let rp_next_cap = Arc::clone(&rp_disp);
        let rp_reg2 = rp_disp
            .register_imm_sink(
                2,
                1,
                Arc::new(move |_| {
                    let _ = &rp_next_cap;
                }),
            )
            .ok()
            .unwrap();
        let rp_pin2 = rp_disp.pin_slot(2).unwrap();
        assert!(rp_disp.unregister_imm_sink(rp_reg2));
        drop(rp_pin2);
        drop(rp_disp);
        let rp_deadline = Instant::now() + Duration::from_secs(2);
        while rp_weak.upgrade().is_some() {
            assert!(
                Instant::now() < rp_deadline,
                "reaper died on panicking panic payload Drop and failed to reclaim successor"
            );
            std::thread::yield_now();
        }

        // WorkCompletion error whose Display panics inside `clone_summary()` must still fail the
        // affected waiter cleanly with a fallback error AND dispatch subsequent siblings before unwinding.
        #[derive(Debug)]
        struct PanicDisplayErr;
        impl std::fmt::Display for PanicDisplayErr {
            fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("simulated error Display panic");
            }
        }
        impl std::error::Error for PanicDisplayErr {}
        let disp_err_waiters = WaiterTable::new(4);
        let disp_err = CqDispatcher::new(Arc::clone(&disp_err_waiters));
        let bad_wr = disp_err_waiters.allocate(0).unwrap();
        let ok_wr = disp_err_waiters.allocate(0).unwrap();
        let bad_fut = CompletionFuture::pending(Arc::clone(&disp_err_waiters), bad_wr, None);
        let ok_fut = CompletionFuture::pending(Arc::clone(&disp_err_waiters), ok_wr, None);
        let disp_panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            disp_err.dispatch_batch(&[
                CqEvent::WorkCompletion {
                    wr_id: bad_wr,
                    result: Err(RdmaError::Io(std::io::Error::other(PanicDisplayErr))),
                },
                CqEvent::WorkCompletion {
                    wr_id: ok_wr,
                    result: Ok(()),
                },
            ]);
        }));
        assert!(disp_panic.is_err());
        assert!(matches!(
            Future::poll(std::pin::pin!(bad_fut), &mut cx),
            std::task::Poll::Ready(Err(RdmaError::QpFatal(_)))
        ));
        assert!(matches!(
            Future::poll(std::pin::pin!(ok_fut), &mut cx),
            std::task::Poll::Ready(Ok(()))
        ));

        // Reaper must recheck `dead_head` if a sink destructor consumes its `unpark` token (e.g.,
        // via `recv_timeout`), AND isolate sink destructor panics so subsequent snapshots reclaim.
        struct UnparkConsumingDrop {
            entered: std::sync::mpsc::Sender<()>,
            allow_finish: std::sync::mpsc::Receiver<()>,
        }
        impl Drop for UnparkConsumingDrop {
            fn drop(&mut self) {
                let _ = self.entered.send(());
                let _ = self.allow_finish.recv_timeout(Duration::from_millis(50));
            }
        }
        let reap_disp = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let reap_weak = Arc::downgrade(&reap_disp);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (allow_tx, allow_rx) = std::sync::mpsc::channel();
        let consume_guard = std::sync::Mutex::new(Some(UnparkConsumingDrop {
            entered: entered_tx,
            allow_finish: allow_rx,
        }));
        let reap_reg1 = reap_disp
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &consume_guard;
                }),
            )
            .ok()
            .unwrap();
        let pin1 = reap_disp.pin_slot(1).unwrap();
        assert!(reap_disp.unregister_imm_sink(reap_reg1));

        let panic_guard = PanicOnDrop;
        let reap_reg2 = reap_disp
            .register_imm_sink(
                2,
                1,
                Arc::new(move |_| {
                    let _ = &panic_guard;
                }),
            )
            .ok()
            .unwrap();
        let pin2 = reap_disp.pin_slot(2).unwrap();
        assert!(reap_disp.unregister_imm_sink(reap_reg2));

        let captured_reap = Arc::clone(&reap_disp);
        let reap_reg3 = reap_disp
            .register_imm_sink(
                3,
                1,
                Arc::new(move |_| {
                    let _ = &captured_reap;
                }),
            )
            .ok()
            .unwrap();
        let pin3 = reap_disp.pin_slot(3).unwrap();
        assert!(reap_disp.unregister_imm_sink(reap_reg3));

        // Drop pin1 to wake reaper into UnparkConsumingDrop; while inside `recv_timeout`, retire
        // pin2 (panics on Drop) and pin3 (captures Arc<CqDispatcher>), then release allow_tx.
        drop(pin1);
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        drop(pin2);
        drop(pin3);
        let _ = allow_tx.send(());
        drop(reap_disp);
        let reap_deadline = Instant::now() + Duration::from_secs(2);
        while reap_weak.upgrade().is_some() {
            assert!(
                Instant::now() < reap_deadline,
                "snapshot reaper stalled or died after unpark consumption / Drop panic"
            );
            std::thread::yield_now();
        }

        // Cross-dispatcher mutual sink retention dropped on two separate reaper threads must NOT
        // deadlock inside `CqDispatcher::drop`.
        struct GateDrop {
            entered: std::sync::mpsc::Sender<()>,
            allow: std::sync::mpsc::Receiver<()>,
        }
        impl Drop for GateDrop {
            fn drop(&mut self) {
                let _ = self.entered.send(());
                let _ = self.allow.recv_timeout(Duration::from_secs(2));
            }
        }
        struct BarrierCap<T> {
            barrier: Arc<std::sync::Barrier>,
            _held: T,
        }
        impl<T> Drop for BarrierCap<T> {
            fn drop(&mut self) {
                self.barrier.wait();
            }
        }
        let disp_a = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let disp_b = Arc::new(CqDispatcher::new(WaiterTable::new(4)));
        let weak_a = Arc::downgrade(&disp_a);
        let weak_b = Arc::downgrade(&disp_b);
        let (ent_a_tx, ent_a_rx) = std::sync::mpsc::channel();
        let (go_a_tx, go_a_rx) = std::sync::mpsc::channel();
        let (ent_b_tx, ent_b_rx) = std::sync::mpsc::channel();
        let (go_b_tx, go_b_rx) = std::sync::mpsc::channel();
        let gate_a = std::sync::Mutex::new(Some(GateDrop {
            entered: ent_a_tx,
            allow: go_a_rx,
        }));
        let gate_b = std::sync::Mutex::new(Some(GateDrop {
            entered: ent_b_tx,
            allow: go_b_rx,
        }));
        let reg_a1 = disp_a
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &gate_a;
                }),
            )
            .ok()
            .unwrap();
        let pin_a1 = disp_a.pin_slot(1).unwrap();
        assert!(disp_a.unregister_imm_sink(reg_a1));
        let reg_b1 = disp_b
            .register_imm_sink(
                1,
                1,
                Arc::new(move |_| {
                    let _ = &gate_b;
                }),
            )
            .ok()
            .unwrap();
        let pin_b1 = disp_b.pin_slot(1).unwrap();
        assert!(disp_b.unregister_imm_sink(reg_b1));

        let drop_barrier = Arc::new(std::sync::Barrier::new(2));
        let wrap_b = BarrierCap {
            barrier: Arc::clone(&drop_barrier),
            _held: Arc::clone(&disp_b),
        };
        let wrap_a = BarrierCap {
            barrier: Arc::clone(&drop_barrier),
            _held: Arc::clone(&disp_a),
        };
        let reg_a2 = disp_a
            .register_imm_sink(
                2,
                1,
                Arc::new(move |_| {
                    let _ = &wrap_b;
                }),
            )
            .ok()
            .unwrap();
        let pin_a2 = disp_a.pin_slot(2).unwrap();
        assert!(disp_a.unregister_imm_sink(reg_a2));
        let reg_b2 = disp_b
            .register_imm_sink(
                2,
                1,
                Arc::new(move |_| {
                    let _ = &wrap_a;
                }),
            )
            .ok()
            .unwrap();
        let pin_b2 = disp_b.pin_slot(2).unwrap();
        assert!(disp_b.unregister_imm_sink(reg_b2));

        drop(pin_a1);
        drop(pin_b1);
        ent_a_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        ent_b_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        drop(pin_a2);
        drop(pin_b2);
        drop(disp_a);
        drop(disp_b);
        let _ = go_a_tx.send(());
        let _ = go_b_tx.send(());
        let cross_deadline = Instant::now() + Duration::from_secs(2);
        while weak_a.upgrade().is_some() || weak_b.upgrade().is_some() {
            assert!(
                Instant::now() < cross_deadline,
                "cross-dispatcher reaper teardown deadlocked or leaked"
            );
            std::thread::yield_now();
        }

        struct ReentrantMeta {
            table: Arc<FenceRendezvous<ReentrantMeta>>,
        }
        impl Drop for ReentrantMeta {
            fn drop(&mut self) {
                let _ = self.table.pending_len();
            }
        }
        let table = Arc::new(FenceRendezvous::new());
        let s42 = table.register_session(42).unwrap();
        let s43 = table.register_session(43).unwrap();
        table
            .arrive_orpc(
                s42,
                1,
                ReentrantMeta {
                    table: Arc::clone(&table),
                },
            )
            .unwrap();
        assert_eq!(table.purge_session(s42), 1);

        // Overflowing disjoint intervals on `arrive_imm` when `ReentrantMeta` is held must drop
        // `meta` AFTER releasing `inner` mutex instead of deadlocking.
        for k in 1..=(MAX_SESSION_COMPLETED_WINDOW as u32) {
            let seq = k * 2;
            table
                .arrive_orpc(
                    s43,
                    seq,
                    ReentrantMeta {
                        table: Arc::clone(&table),
                    },
                )
                .unwrap();
            let _ = table.arrive_imm(s43, seq).unwrap();
        }
        table
            .arrive_orpc(
                s43,
                100_001,
                ReentrantMeta {
                    table: Arc::clone(&table),
                },
            )
            .unwrap();
        assert!(matches!(
            table.arrive_imm(s43, 100_001),
            Err(RdmaError::QpFatal(_))
        ));
        assert!(matches!(
            table.arrive_orpc(
                s43,
                100_003,
                ReentrantMeta {
                    table: Arc::clone(&table),
                }
            ),
            Err(RdmaError::QpFatal(_))
        ));

        // Unmatched per-session pending fence entries must be bounded cleanly without holding lock
        // across drops, and `cancel_seq` frees individual entries safely.
        let s44 = table.register_session(44).unwrap();
        for seq in 0..(MAX_SESSION_PENDING_ENTRIES as u32) {
            assert!(matches!(
                table.arrive_orpc(
                    s44,
                    seq,
                    ReentrantMeta {
                        table: Arc::clone(&table),
                    }
                ),
                Ok(RendezvousState::WaitingPeer)
            ));
        }
        let canceled = table.cancel_seq(s44, 0).unwrap();
        drop(canceled);
        assert!(matches!(
            table.arrive_orpc(
                s44,
                999,
                ReentrantMeta {
                    table: Arc::clone(&table),
                }
            ),
            Ok(RendezvousState::WaitingPeer)
        ));
        assert!(matches!(
            table.arrive_orpc(
                s44,
                1000,
                ReentrantMeta {
                    table: Arc::clone(&table),
                }
            ),
            Err(RdmaError::QpFatal(_))
        ));
        assert_eq!(table.purge_session(s44), 0);

        // Concurrent late IMM callback resuming AFTER `unregister_imm_sink` + `purge_session` and
        // reopening the EXACT same session_nonce must STILL fail due to epoch capability mismatch.
        let late_rendezvous = Arc::new(FenceRendezvous::<()>::new());
        let s501_v1 = late_rendezvous.register_session(501).unwrap();
        let entered = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        let lr = Arc::clone(&late_rendezvous);
        let b_enter = Arc::clone(&entered);
        let b_resume = Arc::clone(&resume);
        let late_reg = dispatcher
            .register_imm_sink(
                5,
                1,
                Arc::new(move |ev| {
                    b_enter.wait();
                    b_resume.wait();
                    assert!(matches!(
                        lr.arrive_imm(s501_v1, ev.seq_id),
                        Err(RdmaError::QpFatal(_))
                    ));
                }),
            )
            .ok()
            .unwrap();
        late_rendezvous.arrive_orpc(s501_v1, 7, ()).unwrap();
        let d_thread = Arc::clone(&dispatcher);
        let cb_handle = std::thread::spawn(move || {
            d_thread.dispatch_batch(&[CqEvent::RecvImm {
                endpoint_idx: 5,
                generation_tag: 1,
                imm_data: 7,
            }]);
        });
        entered.wait();
        assert!(dispatcher.unregister_imm_sink(late_reg));
        assert_eq!(late_rendezvous.purge_session(s501_v1), 1);
        // Reopen the SAME nonce 501 with matching ORPC header for seq=7 before late callback resumes!
        let s501_v2 = late_rendezvous.register_session(501).unwrap();
        late_rendezvous.arrive_orpc(s501_v2, 7, ()).unwrap();
        resume.wait();
        cb_handle.join().unwrap();
        assert_eq!(late_rendezvous.pending_len(), 1);
        assert_eq!(
            late_rendezvous.arrive_imm(s501_v2, 7).unwrap(),
            RendezvousState::BothArrived(())
        );
        assert_eq!(late_rendezvous.pending_len(), 0);

        let huge_batch = BatchSeal::<u64>::new(BatchSealConfig {
            max_batch: usize::MAX,
            max_coalesce_delay: Duration::from_millis(1),
        });
        assert!(matches!(huge_batch, Err(RdmaError::InvalidToken(_))));
    }
}
