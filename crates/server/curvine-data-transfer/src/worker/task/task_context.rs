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

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};
use std::sync::{Mutex, MutexGuard};

use curvine_error::{FsError, FsResult};
use curvine_model::{TransferTaskInfo, TransferTaskResult, WorkerTaskProgress, WorkerTaskState};
use curvine_runtime::common::LocalTime;
use curvine_runtime::sync::StateCtl;
use tokio::sync::{Notify, OwnedSemaphorePermit};

/// Where a task's copied bytes are counted, decided once when it is admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum TaskMetering {
    /// This worker's own byte gate.
    Gate = 0,
    /// The cluster-wide budget: the task holds quota from the controller.
    Budget = 1,
    /// Neither: the task was admitted on a count slot alone.
    Unmetered = 2,
}

impl TaskMetering {
    /// A task that copies nothing is admitted on a count slot alone. A task
    /// whose UFS traffic crosses the shared egress spends from the
    /// cluster-wide budget when the worker is under one.
    pub(super) fn decide(copies_data: bool, managed: bool, uses_egress: bool) -> Self {
        if !copies_data {
            Self::Unmetered
        } else if managed && uses_egress {
            Self::Budget
        } else {
            Self::Gate
        }
    }
}

pub struct TaskContext {
    pub info: TransferTaskInfo,
    state: StateCtl,
    cancel_requested: AtomicBool,
    // Only the attempt's execution-permit waiter subscribes to this signal.
    cancel_notify: Notify,
    progress: Mutex<TaskProgress>,
    /// Bytes copied so far, updated as they are written. `progress.loaded_size`
    /// only moves at the report interval, which is too coarse to measure
    /// goodput over a few seconds.
    live_bytes: AtomicI64,
    /// The attempt found its output already published and copied nothing.
    nothing_copied: AtomicBool,
    metering: AtomicU8,
    // Probe-only results remain charged until the last owner releases this context.
    probe_retention: parking_lot::Mutex<Option<OwnedSemaphorePermit>>,
}

#[derive(Default)]
struct TaskProgress {
    progress: WorkerTaskProgress,
    result: Option<TransferTaskResult>,
}

impl TaskContext {
    pub fn new(info: TransferTaskInfo) -> Self {
        Self {
            info,
            state: StateCtl::new(WorkerTaskState::Pending.into()),
            cancel_requested: AtomicBool::new(false),
            cancel_notify: Notify::new(),
            progress: Mutex::new(TaskProgress::default()),
            live_bytes: AtomicI64::new(0),
            nothing_copied: AtomicBool::new(false),
            metering: AtomicU8::new(TaskMetering::Gate as u8),
            probe_retention: parking_lot::Mutex::new(None),
        }
    }

    pub(super) fn retain_for_probe(&self, permit: OwnedSemaphorePermit) {
        *self.probe_retention.lock() = Some(permit);
    }

    pub fn get_state(&self) -> WorkerTaskState {
        self.state.state()
    }

    fn progress_lock(&self) -> MutexGuard<'_, TaskProgress> {
        match self.progress.lock() {
            Ok(progress) => progress,
            Err(e) => {
                log::error!("fatal task progress lock poisoned: {}", e);
                std::process::abort();
            }
        }
    }

    // Every mutator holds progress_lock. A terminal transition freezes all fields
    // before probes or report producers can observe it, including timestamp/message.
    pub fn progress(&self) -> WorkerTaskProgress {
        self.progress_snapshot(&self.progress_lock().progress)
    }

    pub(crate) fn progress_with_result(&self) -> (WorkerTaskProgress, Option<TransferTaskResult>) {
        let lock = self.progress_lock();
        (self.progress_snapshot(&lock.progress), lock.result.clone())
    }

    fn progress_snapshot(&self, progress: &WorkerTaskProgress) -> WorkerTaskProgress {
        WorkerTaskProgress {
            state: self.get_state(),
            ..progress.clone()
        }
    }

    /// Keep a result for this attempt before its final report is sent, so a
    /// failed final report can still be answered by a worker query. A result
    /// is only accepted for progress that is still current for this attempt.
    pub(crate) fn publish_result(
        &self,
        progress: &WorkerTaskProgress,
        result: TransferTaskResult,
    ) -> FsResult<()> {
        let mut lock = self.progress_lock();
        self.ensure_progress_publishable(&lock, progress)?;
        self.state.set_state(progress.state);
        lock.progress = progress.clone();
        lock.result = Some(result);
        Ok(())
    }

    /// Record a progress snapshot that carries no result, so a terminal report
    /// without a result still moves the retained attempt forward (#2929): a
    /// failed final report is recovered from this context, which would
    /// otherwise keep the stale pre-attempt state. The same freshness checks
    /// as `publish_result` apply.
    pub(crate) fn publish_progress(&self, progress: &WorkerTaskProgress) -> FsResult<()> {
        let mut lock = self.progress_lock();
        self.ensure_progress_publishable(&lock, progress)?;
        self.state.set_state(progress.state);
        lock.progress = progress.clone();
        Ok(())
    }

    /// Reject a snapshot that is no longer current for this attempt: canceled
    /// unless it reports the cancellation itself, finished with a different
    /// terminal state, or older than what the context already holds.
    fn ensure_progress_publishable(
        &self,
        lock: &MutexGuard<'_, TaskProgress>,
        progress: &WorkerTaskProgress,
    ) -> FsResult<()> {
        let current = self.get_state();
        if (self.is_cancel() && progress.state != WorkerTaskState::Canceled)
            || (current.is_finish() && current != progress.state)
            || progress.update_time < lock.progress.update_time
        {
            return Err(FsError::common("cannot publish stale task progress"));
        }
        Ok(())
    }

    pub(super) fn set_metering(&self, metering: TaskMetering) {
        self.metering.store(metering as u8, Ordering::Relaxed);
    }

    pub(super) fn metering(&self) -> TaskMetering {
        match self.metering.load(Ordering::Relaxed) {
            1 => TaskMetering::Budget,
            2 => TaskMetering::Unmetered,
            _ => TaskMetering::Gate,
        }
    }

    pub fn set_live_bytes(&self, bytes: i64) {
        self.live_bytes.fetch_max(bytes, Ordering::Relaxed);
    }

    pub fn add_live_bytes(&self, bytes: i64) {
        self.live_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The attempt reports progress for bytes an earlier attempt moved; they
    /// are not goodput of this one.
    pub fn set_nothing_copied(&self) {
        self.nothing_copied.store(true, Ordering::Relaxed);
    }

    /// Bytes copied so far, never behind the reported progress.
    pub fn live_bytes(&self) -> i64 {
        let live = self.live_bytes.load(Ordering::Relaxed);
        if self.nothing_copied.load(Ordering::Relaxed) {
            return live;
        }
        live.max(self.progress_lock().progress.loaded_size)
    }

    /// Record bytes that reached the writer before a failure freezes progress.
    /// This is local state only; the terminal report carries it.
    pub fn set_loaded_size(&self, loaded_size: i64) {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() || self.is_cancel() {
            return;
        }
        lock.progress.loaded_size = lock.progress.loaded_size.max(loaded_size);
        lock.progress.update_time = LocalTime::mills() as i64;
    }

    pub fn set_failed(&self, message: impl Into<String>) -> WorkerTaskProgress {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() {
            return self.progress_snapshot(&lock.progress);
        }
        self.state.set_state(WorkerTaskState::Failed);
        lock.result = None;
        lock.progress.message = message.into();
        lock.progress.update_time = LocalTime::mills() as i64;

        self.progress_snapshot(&lock.progress)
    }

    pub fn set_canceled(&self, message: impl Into<String>) -> WorkerTaskProgress {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() {
            return self.progress_snapshot(&lock.progress);
        }
        lock.result = None;
        self.cancel_requested.store(true, Ordering::Release);
        self.state.set_state(WorkerTaskState::Canceled);
        lock.progress.message = message.into();
        lock.progress.update_time = LocalTime::mills() as i64;

        self.cancel_notify.notify_one();
        self.progress_snapshot(&lock.progress)
    }

    pub fn request_cancel(&self, message: impl Into<String>) {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() {
            return;
        }
        self.cancel_requested.store(true, Ordering::Release);
        lock.progress.message = message.into();
        lock.progress.update_time = LocalTime::mills() as i64;
        self.cancel_notify.notify_one();
    }

    pub(super) async fn wait_for_cancel(&self) {
        while !self.is_cancel() {
            // notify_one stores a permit even if cancellation happens before
            // the sole waiter starts polling.
            self.cancel_notify.notified().await;
        }
    }

    pub fn is_submit(&self) -> bool {
        self.get_state() <= WorkerTaskState::Loading
    }

    pub fn is_cancel(&self) -> bool {
        self.cancel_requested.load(Ordering::Acquire)
            || self.get_state() == WorkerTaskState::Canceled
    }

    pub fn update_state(&self, state: WorkerTaskState, message: impl Into<String>) {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() || (self.is_cancel() && state != WorkerTaskState::Canceled)
        {
            return;
        }
        if self.get_state() != state && state != WorkerTaskState::Completed {
            lock.result = None;
        }
        self.state.set_state(state);
        lock.progress.message = message.into();
        lock.progress.update_time = LocalTime::mills() as i64;
    }

    pub fn update_progress(
        &self,
        loaded_size: i64,
        total_size: i64,
        is_last: bool,
    ) -> WorkerTaskProgress {
        let mut lock = self.progress_lock();
        if self.get_state().is_finish() || self.is_cancel() {
            return self.progress_snapshot(&lock.progress);
        }

        lock.progress.loaded_size = loaded_size;
        lock.progress.total_size = total_size;
        lock.progress.update_time = LocalTime::mills() as i64;

        if is_last {
            lock.progress.message = "task completed successfully".into();
            self.state.set_state(WorkerTaskState::Completed);
        }

        self.progress_snapshot(&lock.progress)
    }
}
