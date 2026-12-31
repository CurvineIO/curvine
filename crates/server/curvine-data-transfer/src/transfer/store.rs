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

use curvine_error::FsResult;
use curvine_model::{
    transfer_failure_is_retryable, StaleTaskAttempt, TaskAttemptStart, TransferJobRecord,
    TransferLease, TransferListFilter, TransferPlanningProgress, TransferProgress,
    TransferStateUpdate, TransferTaskRecord, TransferTaskReport, TransferTaskState,
    TransferTaskSummary, TransferTenantSummary,
};
use curvine_runtime::common::LocalTime;
use std::collections::HashSet;

/// Task rows read per page by the store-level fallback scans below.
pub(crate) const STORE_SCAN_PAGE: usize = 5_000;

/// Failed rows one bulk-requeue call may examine. The call runs inside a
/// single async worker job with a 30s budget, so a run that failed without
/// retryable rows must not walk its whole failed set in one call; the caller
/// resumes the scan from the returned cursor on the next tick.
pub(crate) const RETRY_REQUEUE_SCAN_PAGE: usize = 5_000;

/// Task ids per `IN (...)` batch when marking stale attempts. Keeps the
/// placeholder list bounded for backends with a bind-parameter limit; Postgres
/// passes the whole slice as one array parameter (`= any($3)`) and needs no
/// batching.
#[cfg(any(feature = "transfer-store-sqlite", feature = "transfer-store-mysql"))]
pub(crate) const STALE_TASK_ID_BATCH: usize = 256;

/// Whether a failed task holds partial data, failed for a reason another
/// attempt can clear, and still has retries left.
pub(crate) fn failed_task_can_retry(task: &TransferTaskRecord, max_retries: usize) -> bool {
    task.state == TransferTaskState::Failed
        && task.progress.loaded_size > 0
        && transfer_failure_is_retryable(&task.progress.message)
        && (task.retry_count as usize) < max_retries
}

/// What the terminal transition reads from one run's task rows: a projection
/// of [`TransferTaskSummary`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferTaskOutcome {
    pub completed: u64,
    pub failed: u64,
    /// The summary message when a task failed, empty otherwise.
    pub failure_message: String,
}

impl From<TransferTaskSummary> for TransferTaskOutcome {
    fn from(summary: TransferTaskSummary) -> Self {
        let failed = summary.counts.failed;
        Self {
            completed: summary.counts.completed,
            failed,
            failure_message: if failed > 0 {
                summary.progress.message
            } else {
                String::new()
            },
        }
    }
}

/// One page of [`TransferStore::list_failed_tasks_updated_after`]: the parsed
/// failed rows and the highest `updated_at` the page examined. `through_ms`
/// includes rows a store skipped because their record did not parse, so the
/// caller's watermark advances past them instead of selecting the same page
/// every tick.
#[derive(Clone, Debug)]
pub struct FailedTaskScan {
    pub tasks: Vec<TransferTaskRecord>,
    pub through_ms: i64,
}

/// One bounded chunk of [`TransferStore::requeue_failed_tasks_with_progress`]:
/// how many rows moved back to Pending and the task-id cursor the next call
/// resumes from. `resume_after` is `None` only when the failed set is
/// exhausted, so a chunk that examined only non-retryable rows cannot be
/// mistaken for the end of the scan.
#[derive(Clone, Debug)]
pub struct FailedRequeuePage {
    pub requeued: usize,
    pub resume_after: Option<String>,
}

/// Selection policy only; all modes share the existing atomic claim and capacity checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulingPriority {
    /// Original owned -> expired -> Pending order, without a Running-check cooldown.
    Legacy,
    Admission,
    Maintenance,
}

pub trait TransferStore: Send + Sync + 'static {
    fn load_batches(&self) -> Option<&dyn super::LoadBatchStore> {
        None
    }

    fn check_available(&self) -> FsResult<()>;

    fn create_or_get_by_request_id(&self, job: TransferJobRecord) -> FsResult<TransferJobRecord>;

    fn create_or_get_by_request_id_checked(
        &self,
        job: TransferJobRecord,
    ) -> FsResult<TransferJobRecord>;

    fn get_transfer(&self, job_id: &str) -> FsResult<Option<TransferJobRecord>>;

    fn get_transfer_by_request(
        &self,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>>;

    fn list_active_transfers(&self) -> FsResult<Vec<TransferJobRecord>>;

    fn has_active_transfer_by_key(&self, job_key: &str) -> FsResult<bool>;

    fn find_conflicting_active_transfer(
        &self,
        target_path: &str,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>>;

    fn count_active_transfers(&self) -> FsResult<u64>;

    fn count_executing_transfers(&self) -> FsResult<u64>;

    fn list_transfers(&self, filter: TransferListFilter) -> FsResult<Vec<TransferJobRecord>>;

    fn list_tenant_summaries(
        &self,
        limit: usize,
        offset: usize,
    ) -> FsResult<Vec<TransferTenantSummary>>;

    fn purge_terminal_transfers(&self, older_than_ms: i64, limit: usize) -> FsResult<usize>;

    fn list_transfer_tasks(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>>;

    /// Task records for scheduler summaries, without requiring result payloads.
    fn list_task_progress(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        self.list_transfer_tasks(job_id, run_id)
    }

    /// Read only the requested task rows, ordered by task ID.
    fn list_task_page(
        &self,
        job_id: &str,
        run_id: u64,
        offset: usize,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let mut tasks = self.list_transfer_tasks(job_id, run_id)?;
        tasks.sort_unstable_by(|a, b| a.task_id.cmp(&b.task_id));
        Ok(tasks.into_iter().skip(offset).take(limit).collect())
    }

    /// Up to `limit` task records after `after_task_id`, like
    /// [`Self::list_task_progress`]: `result_json` is left empty.
    ///
    /// Keyset pagination over the `(job_id, run_id, task_id)` primary key keeps
    /// whole-job scans bounded by `limit` instead of loading every row at once.
    /// The order is the store's own `task_id` index order, which need not be
    /// byte order; pass the last returned `task_id` back as the cursor and do
    /// not compare cursors across stores.
    fn list_task_progress_page_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_task_id: Option<&str>,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let mut tasks = self.list_task_progress(job_id, run_id)?;
        tasks.sort_unstable_by(|a, b| a.task_id.cmp(&b.task_id));
        Ok(tasks
            .into_iter()
            .filter(|task| after_task_id.is_none_or(|after| task.task_id.as_str() > after))
            .take(limit)
            .collect())
    }

    fn request_cancel(&self, job_id: &str, run_id: u64, now_ms: i64) -> FsResult<bool>;

    fn acquire_runnable_transfer(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
    ) -> FsResult<Option<TransferLease>>;

    /// Select a policy without changing atomic claim or capacity checks.
    fn acquire_runnable_transfer_with_priority(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
        priority: SchedulingPriority,
    ) -> FsResult<Option<TransferLease>> {
        let _ = priority;
        self.acquire_runnable_transfer(owner, lease_ms, now_ms, max_executing_transfers)
    }

    fn renew_lease(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        lease_ms: i64,
        now_ms: i64,
    ) -> FsResult<bool>;

    fn update_transfer_state(&self, update: TransferStateUpdate) -> FsResult<bool>;

    /// Update the last-seen planning counters without refreshing the lease.
    fn update_planning_progress(&self, update: TransferPlanningProgress) -> FsResult<bool>;

    fn requeue_transfer(&self, update: TransferRequeueUpdate) -> FsResult<bool>;

    fn set_transfer_cv_metadata_epoch(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        cv_metadata_epoch: u64,
        now_ms: i64,
    ) -> FsResult<bool>;

    fn insert_tasks(&self, tasks: Vec<TransferTaskRecord>) -> FsResult<()>;

    /// Publish a fully written plan: one short transaction that flips the job
    /// to `Dispatching` and records the plan summary. Tasks are already
    /// persisted through `append_planned_tasks`.
    fn finish_planned_tasks(&self, update: TransferPlannedTasks) -> FsResult<bool>;

    /// Delete up to `limit` tasks written by an earlier attempt to plan this
    /// job/run. `None` means the planning lease is stale and the caller must
    /// stop; `Some(n)` is the number of rows removed.
    fn clear_planned_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        limit: usize,
    ) -> FsResult<Option<usize>>;

    /// Append one batch of planned tasks while the job is still `Planning`.
    /// This is intentionally a short transaction: the job row is only held for
    /// this batch, never for the whole plan.
    fn append_planned_tasks(&self, batch: TransferPlanBatch) -> FsResult<bool>;

    fn update_task_state(&self, update: TransferTaskStateUpdate) -> FsResult<bool>;

    fn claim_pending_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>>;

    /// Mark the given attempts stale when they are still Running and their
    /// stale deadline has passed. The caller passes only the task ids whose
    /// worker probe confirmed the attempt is no longer alive, so a task that
    /// merely has not been probed yet is never marked stale by mistake.
    fn mark_stale_attempts(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        task_ids: &[String],
    ) -> FsResult<Vec<StaleTaskAttempt>>;

    fn list_stale_running_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        stale_before_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>>;

    /// List tasks in the given state for a job run, oldest-updated first, capped by `limit`.
    fn list_tasks_by_state(
        &self,
        job_id: &str,
        run_id: u64,
        state: TransferTaskState,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>>;

    /// Failed task rows updated after `after_ms`, oldest first, plus the
    /// highest `updated_at` the page examined. The scheduler uses this
    /// watermark so permanent failures are not re-read every tick; the scan
    /// is bounded by `limit`, and a skipped unparsable row still moves the
    /// watermark past itself.
    fn list_failed_tasks_updated_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_ms: i64,
        limit: usize,
    ) -> FsResult<FailedTaskScan>;

    fn has_failed_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool>;

    fn has_recoverable_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool>;

    /// Summary of one run's task rows: per-state counts, byte totals and the
    /// summary message. It walks the task table in pages, so its cost grows
    /// with the run; the scheduler's terminal transition reads
    /// [`Self::task_outcome`] instead.
    fn task_summary(&self, job_id: &str, run_id: u64) -> FsResult<TransferTaskSummary> {
        let mut accumulator =
            curvine_model::TransferSummaryAccumulator::new(LocalTime::mills() as i64);
        let mut after: Option<String> = None;
        loop {
            let page = self.list_task_progress_page_after(
                job_id,
                run_id,
                after.as_deref(),
                STORE_SCAN_PAGE,
            )?;
            let Some(last) = page.last() else {
                break;
            };
            after = Some(last.task_id.clone());
            for task in &page {
                accumulator.push(task);
            }
        }
        Ok(accumulator.finish())
    }

    /// The part of [`Self::task_summary`] the terminal transition needs, with
    /// the same values in every store.
    ///
    /// The default projects the full summary. A store that can answer without
    /// walking every task row overrides it. Postgres samples a bounded number
    /// of failed records for the message, so there `failure_message` is the
    /// first message among the earliest failures (`updated_at`, then
    /// `task_id`) rather than the first by task id.
    fn task_outcome(&self, job_id: &str, run_id: u64) -> FsResult<TransferTaskOutcome> {
        self.task_summary(job_id, run_id).map(Into::into)
    }

    /// Move failed tasks that hold partial data and still have retries left
    /// back to Pending, examining at most `limit` rows after `after_task_id`
    /// in task-id order. The returned cursor lets the caller resume the scan
    /// on the next call; it is `None` only once the failed set is exhausted,
    /// so the caller can tell an unfinished scan from a finished one and
    /// never finalizes a run it has not fully examined. The default walks
    /// `list_task_progress_page_after`; a store with a bulk update overrides
    /// it so one call reads one bounded chunk of failed rows.
    #[allow(clippy::too_many_arguments)]
    fn requeue_failed_tasks_with_progress(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        max_retries: usize,
        now_ms: i64,
        after_task_id: &str,
        limit: usize,
    ) -> FsResult<FailedRequeuePage> {
        let after = (!after_task_id.is_empty()).then_some(after_task_id);
        let page = self.list_task_progress_page_after(job_id, run_id, after, limit)?;
        let Some(last) = page.last() else {
            return Ok(FailedRequeuePage {
                requeued: 0,
                resume_after: None,
            });
        };
        let resume_after = (page.len() == limit).then(|| last.task_id.clone());
        let mut requeued = 0usize;
        for task in &page {
            if !failed_task_can_retry(task, max_retries) {
                continue;
            }
            if self.update_task_state(TransferTaskStateUpdate {
                job_id: task.job_id.clone(),
                run_id: task.run_id,
                owner: owner.to_string(),
                lease_epoch,
                task_id: task.task_id.clone(),
                from_states: vec![TransferTaskState::Failed],
                state: TransferTaskState::Pending,
                message: format!(
                    "retrying failed task after receiving {} bytes",
                    task.progress.loaded_size
                ),
                now_ms,
            })? {
                requeued += 1;
            }
        }
        Ok(FailedRequeuePage {
            requeued,
            resume_after,
        })
    }

    /// Mark one run's recoverable tasks canceled and return the worker
    /// sessions that still hold a live attempt, so the caller can stop them.
    ///
    /// The default walks the task table in pages. A store with a bulk update
    /// overrides it so the cancel path is one transaction per chunk; it takes
    /// the job row lock first, like every other writer of several task rows,
    /// so that it cannot deadlock with a batched report. Either way one call
    /// may leave recoverable rows behind: the scheduler keeps calling until
    /// `has_recoverable_tasks` is false.
    fn cancel_recoverable_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        message: &str,
        now_ms: i64,
    ) -> FsResult<Vec<(u32, String)>> {
        let mut workers = HashSet::new();
        let mut after: Option<String> = None;
        loop {
            let page = self.list_task_progress_page_after(
                job_id,
                run_id,
                after.as_deref(),
                STORE_SCAN_PAGE,
            )?;
            let Some(last) = page.last() else {
                break;
            };
            after = Some(last.task_id.clone());
            for task in &page {
                match task.state {
                    TransferTaskState::Pending | TransferTaskState::Stale => {
                        let _ = self.update_task_state(TransferTaskStateUpdate {
                            job_id: task.job_id.clone(),
                            run_id: task.run_id,
                            owner: owner.to_string(),
                            lease_epoch,
                            task_id: task.task_id.clone(),
                            from_states: vec![task.state],
                            state: TransferTaskState::Canceled,
                            message: message.to_string(),
                            now_ms,
                        })?;
                    }
                    TransferTaskState::Running if task.stale_deadline_at <= now_ms => {
                        let _ = self.update_task_state(TransferTaskStateUpdate {
                            job_id: task.job_id.clone(),
                            run_id: task.run_id,
                            owner: owner.to_string(),
                            lease_epoch,
                            task_id: task.task_id.clone(),
                            from_states: vec![task.state],
                            state: TransferTaskState::Canceled,
                            message: message.to_string(),
                            now_ms,
                        })?;
                    }
                    TransferTaskState::Running if task.worker_id != 0 => {
                        workers.insert((task.worker_id, task.worker_session_id.clone()));
                    }
                    _ => {}
                }
            }
        }
        Ok(workers.into_iter().collect())
    }

    fn start_task_attempt(&self, start: TaskAttemptStart) -> FsResult<bool>;

    /// Apply progress and any result atomically to the matching current attempt.
    /// A report without a result leaves that attempt's stored result unchanged.
    fn update_task_report(&self, report: TransferTaskReport) -> FsResult<bool>;

    /// Defer a stale attempt without treating the write as a worker report:
    /// update the matching `Running` attempt's progress and stale deadline while
    /// preserving `last_report_at`, so repeated probe failures stay bounded from
    /// the last accepted report or successful probe. Returns false when the
    /// attempt no longer matches a `Running` task.
    fn defer_stale_task(&self, deferral: StaleTaskDeferral) -> FsResult<bool>;

    /// Start the attempts of one dispatch batch; `result[i]` answers `starts[i]`
    /// exactly as `start_task_attempt` would, applied in order. A start that
    /// fails or cannot happen does not keep the others from starting, so the
    /// caller knows which attempts are Running and must be submitted.
    ///
    /// Backends that override this start all attempts of a job in one
    /// transaction, under one lock of the job row.
    fn start_task_attempts(&self, starts: Vec<TaskAttemptStart>) -> Vec<FsResult<bool>> {
        starts
            .into_iter()
            .map(|start| self.start_task_attempt(start))
            .collect()
    }

    /// How many reports one `update_task_reports` call may take. A reporter
    /// waits for its whole batch, so a store that applies reports one
    /// transaction at a time answers 1 and a store that applies a batch in one
    /// transaction answers the size of that batch.
    fn report_batch_size(&self) -> usize {
        1
    }

    /// Apply queued reports; `result[i]` answers `reports[i]` exactly as
    /// `update_task_report` would if the reports were applied in order.
    ///
    /// Backends that override this apply the reports of one job in one
    /// transaction that updates the job summary once. Jobs never share a
    /// transaction, and a report that is rejected, ignored or invalid does not
    /// affect the other reports of its job.
    fn update_task_reports(&self, reports: Vec<TransferTaskReport>) -> Vec<FsResult<bool>> {
        reports
            .into_iter()
            .map(|report| self.update_task_report(report))
            .collect()
    }
}

/// A stale-probe deferral: keep the attempt `Running`, refresh its progress
/// message and stale deadline, and preserve `last_report_at`.
#[derive(Clone, Debug)]
pub struct StaleTaskDeferral {
    pub job_id: String,
    pub run_id: u64,
    pub task_id: String,
    pub attempt_id: u64,
    pub worker_id: u32,
    pub worker_session_id: String,
    pub progress: TransferProgress,
    pub stale_deadline_at: i64,
    pub now_ms: i64,
    pub observed_updated_at: i64,
    pub observed_last_report_at: i64,
    pub observed_stale_deadline_at: i64,
}

pub struct TransferRequeueUpdate {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub message: String,
    pub next_attempt_at_ms: i64,
    pub now_ms: i64,
}

pub struct TransferPlannedTasks {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub tasks: Vec<TransferTaskRecord>,
    pub total_files: u64,
    pub total_size: i64,
    pub skipped_files: u64,
    pub skipped_size: i64,
    pub message: String,
    pub now_ms: i64,
}

pub struct TransferPlanBatch {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub tasks: Vec<TransferTaskRecord>,
    pub now_ms: i64,
}

pub struct TransferTaskStateUpdate {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub task_id: String,
    pub from_states: Vec<TransferTaskState>,
    pub state: TransferTaskState,
    pub message: String,
    pub now_ms: i64,
}

/// Bound ordinary checks without tying them to progress reports (which refresh updated_at).
/// Short leases retain at least three quarters of their lifetime for renewal.
pub(crate) fn running_check_deadline(now_ms: i64, lease_ms: i64) -> i64 {
    let interval = (lease_ms / 4).clamp(1, 200);
    now_ms.saturating_add(lease_ms).saturating_sub(interval)
}

/// ACK a replay only when it is the same committed result from the same attempt.
/// In particular, a stale progress report cannot turn a terminal task back into Running.
pub(crate) fn is_duplicate_terminal_report(
    task: &TransferTaskRecord,
    report: &TransferTaskReport,
) -> bool {
    task.job_id == report.job_id
        && task.run_id == report.run_id
        && task.task_id == report.task_id
        && task.attempt_id == report.attempt_id
        && task.worker_id == report.worker_id
        && task.worker_session_id == report.worker_session_id
        && task.state.is_terminal()
        && task.state == report.state
        && task.progress == report.progress
}
