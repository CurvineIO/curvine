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

//! Dedicated async PostgreSQL worker for the synchronous transfer trait.
//!
//! The transfer scheduler, RPC handler, and web handlers are synchronous at
//! their store boundary. `tokio-postgres` is asynchronous, so database
//! operations run on a pool of worker threads, each owning one store
//! connection. The PostgreSQL driver itself runs on its own Tokio runtime
//! inside each worker.

use curvine_error::{FsError, FsResult};
use curvine_model::{
    StaleTaskAttempt, TaskAttemptStart, TransferJobRecord, TransferLease, TransferListFilter,
    TransferPlanningProgress, TransferStateUpdate, TransferTaskCounts, TransferTaskRecord,
    TransferTaskReport, TransferTaskState, TransferTenantSummary,
};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::pg_compat::CancelHandle;
use super::postgres_store::repeat_store_error;
use super::SchedulingPriority;
use super::{
    FailedRequeuePage, FailedTaskScan, PostgresTransferStore, StaleTaskDeferral, TransferPlanBatch,
    TransferPlannedTasks, TransferRequeueUpdate, TransferStore, TransferTaskStateUpdate,
};

struct Job {
    deadline: Instant,
    run: Box<dyn FnOnce(&PostgresTransferStore) + Send>,
}

fn run_before_deadline(deadline: Instant, run: impl FnOnce()) {
    if Instant::now() <= deadline {
        run();
    }
}

const WORKER_COUNT: usize = 8;
const QUEUE_CAPACITY: usize = 256;
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub struct AsyncPostgresWorker {
    tx: Option<SyncSender<Job>>,
    joins: Vec<JoinHandle<()>>,
    cancels: Arc<Mutex<Vec<Option<CancelHandle>>>>,
}

impl AsyncPostgresWorker {
    pub fn open(url: &str) -> FsResult<Self> {
        let (tx, rx) = mpsc::sync_channel::<Job>(QUEUE_CAPACITY);
        let rx = Arc::new(Mutex::new(rx));
        let cancels = Arc::new(Mutex::new(
            (0..WORKER_COUNT).map(|_| None).collect::<Vec<_>>(),
        ));
        let mut joins = Vec::with_capacity(WORKER_COUNT);
        for index in 0..WORKER_COUNT {
            let (ready_tx, ready_rx) = mpsc::sync_channel::<FsResult<()>>(1);
            let url = url.to_owned();
            let rx = Arc::clone(&rx);
            let cancels = Arc::clone(&cancels);
            let join = thread::Builder::new()
                .name(format!("curvine-pg-worker-{index}"))
                .spawn(move || {
                    let mut store = match PostgresTransferStore::open(&url) {
                        Ok(store) => store,
                        Err(err) => {
                            let _ = ready_tx.send(Err(err));
                            return;
                        }
                    };
                    cancels.lock().expect("PostgreSQL cancel registry poisoned")[index] =
                        Some(store.cancel_handle());
                    let _ = ready_tx.send(Ok(()));
                    loop {
                        let job = {
                            let receiver = rx.lock().expect("PostgreSQL job queue poisoned");
                            receiver.recv()
                        };
                        let Ok(job) = job else {
                            return;
                        };
                        if Instant::now() > job.deadline {
                            continue;
                        }
                        if store.is_closed() {
                            match PostgresTransferStore::open(&url) {
                                Ok(new_store) => {
                                    log::warn!(
                                        "PostgreSQL worker connection was closed; reconnected"
                                    );
                                    store = new_store;
                                    cancels.lock().expect("PostgreSQL cancel registry poisoned")
                                        [index] = Some(store.cancel_handle());
                                }
                                Err(err) => {
                                    log::warn!("PostgreSQL worker reconnect failed: {err}");
                                }
                            }
                        }
                        run_before_deadline(job.deadline, || (job.run)(&store));
                    }
                })
                .map_err(|err| {
                    FsError::common(format!("Unable to start PostgreSQL worker: {err}"))
                })?;

            match ready_rx.recv() {
                Ok(Ok(())) => joins.push(join),
                Ok(Err(err)) => {
                    drop(tx);
                    let _ = join.join();
                    return Err(err);
                }
                Err(_) => {
                    drop(tx);
                    let _ = join.join();
                    return Err(FsError::common("PostgreSQL worker exited during startup"));
                }
            }
        }

        Ok(Self {
            tx: Some(tx),
            joins,
            cancels,
        })
    }

    fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&PostgresTransferStore) -> FsResult<T> + Send + 'static,
    ) -> FsResult<T> {
        self.call_with_timeout(CALL_TIMEOUT, f)
    }

    fn call_with_timeout<T: Send + 'static>(
        &self,
        timeout_duration: Duration,
        f: impl FnOnce(&PostgresTransferStore) -> FsResult<T> + Send + 'static,
    ) -> FsResult<T> {
        let (tx, rx) = mpsc::sync_channel(1);
        let unavailable = || {
            FsError::transfer_store_unavailable(
                "Transfer metadata store is unavailable; PostgreSQL worker stopped",
            )
        };
        let job = Job {
            deadline: Instant::now() + timeout_duration,
            run: Box::new(move |store| {
                let result = catch_unwind(AssertUnwindSafe(|| f(store)));
                let result = match result {
                    Ok(result) => result,
                    Err(_) => Err(FsError::transfer_store_unavailable(
                        "Transfer metadata store is unavailable; PostgreSQL worker panicked",
                    )),
                };
                let _ = tx.send(result);
            }),
        };
        match self.tx.as_ref().ok_or_else(unavailable)?.try_send(job) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                return Err(FsError::transfer_store_unavailable(
                    "Transfer metadata store is unavailable; PostgreSQL worker queue is full",
                ))
            }
            Err(TrySendError::Disconnected(_)) => return Err(unavailable()),
        }
        rx.recv_timeout(timeout_duration).map_err(|_| {
            FsError::transfer_store_unavailable(
                "Transfer metadata store is unavailable; PostgreSQL worker queue wait timed out",
            )
        })?
    }

    #[cfg(feature = "transfer-server")]
    pub(super) fn spec_schema_versions(&self) -> FsResult<(u64, u64)> {
        self.call(|store| store.spec_schema_versions())
    }
}

impl Drop for AsyncPostgresWorker {
    fn drop(&mut self) {
        self.tx.take();
        let cancels = self
            .cancels
            .lock()
            .expect("PostgreSQL cancel registry poisoned")
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        for cancel in cancels {
            cancel.cancel();
        }

        let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
        for join in &self.joins {
            while !join.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
        }
        for join in self.joins.drain(..) {
            if join.is_finished() {
                if join.join().is_err() {
                    log::error!("PostgreSQL worker thread panicked during shutdown");
                }
            } else {
                log::warn!("PostgreSQL worker did not stop within the shutdown deadline");
            }
        }
    }
}

impl super::LoadBatchStore for AsyncPostgresWorker {
    fn configure(&self, enable: bool) -> FsResult<bool> {
        self.call(move |s| s.configure(enable))
    }
    fn admit(
        &self,
        job: TransferJobRecord,
        files: Vec<(String, String)>,
        size: usize,
        cold: bool,
    ) -> FsResult<TransferJobRecord> {
        self.call(move |s| s.admit(job, files, size, cold))
    }
    fn advance(&self, max_jobs: u64) -> FsResult<bool> {
        self.call(move |s| s.advance(max_jobs))
    }
    fn batch_metadata(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.batch_metadata(&job_id))
    }
    fn batch_status(&self, job_id: &str) -> FsResult<(TransferJobRecord, TransferTaskCounts)> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.batch_status(&job_id))
    }
    fn claim_cancellations(&self, limit: usize) -> FsResult<Vec<(String, u32, String)>> {
        self.call(move |store| store.claim_cancellations(limit))
    }
    fn claim(
        &self,
        lease_ms: i64,
        max_attempts: usize,
        limit: usize,
    ) -> FsResult<Vec<super::BatchFile>> {
        self.call(move |s| s.claim(lease_ms, max_attempts, limit))
    }
    fn finish_probe(
        &self,
        id: i64,
        attempt: u64,
        probe: super::BatchProbe,
        renewal_ms: Option<i64>,
    ) -> FsResult<()> {
        self.call(move |s| s.finish_probe(id, attempt, probe, renewal_ms))
    }
    fn renew_preparation(&self, id: i64, attempt: u64, lease_ms: i64) -> FsResult<bool> {
        self.call(move |s| s.renew_preparation(id, attempt, lease_ms))
    }
    fn start_file(
        &self,
        id: i64,
        attempt: u64,
        total_bytes: i64,
        worker: u32,
        session: String,
        lease_ms: i64,
    ) -> FsResult<bool> {
        self.call(move |store| {
            store.start_file(id, attempt, total_bytes, worker, session, lease_ms)
        })
    }
    fn complete_files(
        &self,
        successes: Vec<(String, i64)>,
    ) -> FsResult<std::collections::HashSet<String>> {
        self.call(move |s| s.complete_files(successes))
    }
    fn report(&self, report: TransferTaskReport) -> FsResult<bool> {
        self.call(move |s| s.report(report))
    }
    fn skipped(&self, id: i64, attempt: u64, bytes: i64) -> FsResult<()> {
        self.call(move |s| s.skipped(id, attempt, bytes))
    }
    fn defer(&self, id: i64, attempt: u64, message: String, backpressure: bool) -> FsResult<()> {
        self.call(move |s| s.defer(id, attempt, message, backpressure))
    }
}

impl TransferStore for AsyncPostgresWorker {
    fn load_batches(&self) -> Option<&dyn super::LoadBatchStore> {
        Some(self)
    }

    fn check_available(&self) -> FsResult<()> {
        self.call(|store| store.check_available())
    }

    fn create_or_get_by_request_id(&self, job: TransferJobRecord) -> FsResult<TransferJobRecord> {
        self.call(move |store| store.create_or_get_by_request_id(job))
    }

    fn create_or_get_by_request_id_checked(
        &self,
        job: TransferJobRecord,
    ) -> FsResult<TransferJobRecord> {
        self.call(move |store| store.create_or_get_by_request_id_checked(job))
    }

    fn get_transfer(&self, job_id: &str) -> FsResult<Option<TransferJobRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.get_transfer(&job_id))
    }

    fn get_transfer_by_request(
        &self,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        let submitter = submitter.to_owned();
        let client_request_id = client_request_id.to_owned();
        self.call(move |store| store.get_transfer_by_request(&submitter, &client_request_id))
    }

    fn list_active_transfers(&self) -> FsResult<Vec<TransferJobRecord>> {
        self.call(|store| store.list_active_transfers())
    }

    fn has_active_transfer_by_key(&self, job_key: &str) -> FsResult<bool> {
        let job_key = job_key.to_owned();
        self.call(move |store| store.has_active_transfer_by_key(&job_key))
    }

    fn find_conflicting_active_transfer(
        &self,
        target_path: &str,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        let target_path = target_path.to_owned();
        let submitter = submitter.to_owned();
        let client_request_id = client_request_id.to_owned();
        self.call(move |store| {
            store.find_conflicting_active_transfer(&target_path, &submitter, &client_request_id)
        })
    }

    fn count_active_transfers(&self) -> FsResult<u64> {
        self.call(|store| store.count_active_transfers())
    }

    fn count_executing_transfers(&self) -> FsResult<u64> {
        self.call(|store| store.count_executing_transfers())
    }

    fn list_transfers(&self, filter: TransferListFilter) -> FsResult<Vec<TransferJobRecord>> {
        self.call(move |store| store.list_transfers(filter))
    }

    fn list_tenant_summaries(
        &self,
        limit: usize,
        offset: usize,
    ) -> FsResult<Vec<TransferTenantSummary>> {
        self.call(move |store| store.list_tenant_summaries(limit, offset))
    }

    fn purge_terminal_transfers(&self, older_than_ms: i64, limit: usize) -> FsResult<usize> {
        self.call(move |store| store.purge_terminal_transfers(older_than_ms, limit))
    }

    fn list_transfer_tasks(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.list_transfer_tasks(&job_id, run_id))
    }

    fn request_cancel(&self, job_id: &str, run_id: u64, now_ms: i64) -> FsResult<bool> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.request_cancel(&job_id, run_id, now_ms))
    }

    fn acquire_runnable_transfer(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
    ) -> FsResult<Option<TransferLease>> {
        let owner = owner.to_owned();
        self.call(move |store| {
            store.acquire_runnable_transfer(&owner, lease_ms, now_ms, max_executing_transfers)
        })
    }

    fn renew_lease(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        lease_ms: i64,
        now_ms: i64,
    ) -> FsResult<bool> {
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        self.call(move |store| {
            store.renew_lease(&job_id, run_id, &owner, lease_epoch, lease_ms, now_ms)
        })
    }

    fn update_transfer_state(&self, update: TransferStateUpdate) -> FsResult<bool> {
        self.call(move |store| store.update_transfer_state(update))
    }

    fn update_planning_progress(&self, update: TransferPlanningProgress) -> FsResult<bool> {
        self.call(move |store| store.update_planning_progress(update))
    }

    fn requeue_transfer(&self, update: TransferRequeueUpdate) -> FsResult<bool> {
        self.call(move |store| store.requeue_transfer(update))
    }

    fn set_transfer_cv_metadata_epoch(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        cv_metadata_epoch: u64,
        now_ms: i64,
    ) -> FsResult<bool> {
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        self.call(move |store| {
            store.set_transfer_cv_metadata_epoch(
                &job_id,
                run_id,
                &owner,
                lease_epoch,
                cv_metadata_epoch,
                now_ms,
            )
        })
    }

    fn insert_tasks(&self, tasks: Vec<TransferTaskRecord>) -> FsResult<()> {
        self.call(move |store| store.insert_tasks(tasks))
    }

    fn finish_planned_tasks(&self, update: TransferPlannedTasks) -> FsResult<bool> {
        self.call(move |store| store.finish_planned_tasks(update))
    }

    fn clear_planned_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        limit: usize,
    ) -> FsResult<Option<usize>> {
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        self.call(move |store| {
            store.clear_planned_tasks(&job_id, run_id, &owner, lease_epoch, now_ms, limit)
        })
    }

    fn append_planned_tasks(&self, batch: TransferPlanBatch) -> FsResult<bool> {
        self.call(move |store| store.append_planned_tasks(batch))
    }

    fn update_task_state(&self, update: TransferTaskStateUpdate) -> FsResult<bool> {
        self.call(move |store| store.update_task_state(update))
    }

    fn claim_pending_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.claim_pending_tasks(&job_id, run_id, limit))
    }

    fn mark_stale_attempts(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        task_ids: &[String],
    ) -> FsResult<Vec<StaleTaskAttempt>> {
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        let task_ids = task_ids.to_vec();
        self.call(move |store| {
            store.mark_stale_attempts(&job_id, run_id, &owner, lease_epoch, now_ms, &task_ids)
        })
    }

    fn list_stale_running_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        stale_before_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| {
            store.list_stale_running_tasks(&job_id, run_id, stale_before_ms, limit)
        })
    }

    fn list_tasks_by_state(
        &self,
        job_id: &str,
        run_id: u64,
        state: TransferTaskState,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.list_tasks_by_state(&job_id, run_id, state, limit))
    }

    fn list_failed_tasks_updated_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_ms: i64,
        limit: usize,
    ) -> FsResult<FailedTaskScan> {
        let job_id = job_id.to_owned();
        self.call(move |store| {
            store.list_failed_tasks_updated_after(&job_id, run_id, after_ms, limit)
        })
    }

    fn has_failed_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.has_failed_tasks(&job_id, run_id))
    }

    fn has_recoverable_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.has_recoverable_tasks(&job_id, run_id))
    }

    fn task_outcome(&self, job_id: &str, run_id: u64) -> FsResult<super::TransferTaskOutcome> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.task_outcome(&job_id, run_id))
    }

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
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        let after_task_id = after_task_id.to_owned();
        self.call(move |store| {
            store.requeue_failed_tasks_with_progress(
                &job_id,
                run_id,
                &owner,
                lease_epoch,
                max_retries,
                now_ms,
                &after_task_id,
                limit,
            )
        })
    }

    fn cancel_recoverable_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        message: &str,
        now_ms: i64,
    ) -> FsResult<Vec<(u32, String)>> {
        let job_id = job_id.to_owned();
        let owner = owner.to_owned();
        let message = message.to_owned();
        self.call(move |store| {
            store.cancel_recoverable_tasks(&job_id, run_id, &owner, lease_epoch, &message, now_ms)
        })
    }

    fn start_task_attempt(&self, start: TaskAttemptStart) -> FsResult<bool> {
        self.call(move |store| store.start_task_attempt(start))
    }

    fn update_task_report(&self, report: TransferTaskReport) -> FsResult<bool> {
        self.call(move |store| store.update_task_report(report))
    }

    fn defer_stale_task(&self, deferral: StaleTaskDeferral) -> FsResult<bool> {
        self.call(move |store| store.defer_stale_task(deferral))
    }

    fn start_task_attempts(&self, starts: Vec<TaskAttemptStart>) -> Vec<FsResult<bool>> {
        let count = starts.len();
        self.call(move |store| Ok(store.start_task_attempts(starts)))
            .unwrap_or_else(|err| repeat_store_error(&err, count))
    }

    fn report_batch_size(&self) -> usize {
        PostgresTransferStore::REPORT_BATCH_SIZE
    }

    fn update_task_reports(&self, reports: Vec<TransferTaskReport>) -> Vec<FsResult<bool>> {
        let count = reports.len();
        self.call(move |store| Ok(store.update_task_reports(reports)))
            .unwrap_or_else(|err| repeat_store_error(&err, count))
    }

    fn acquire_runnable_transfer_with_priority(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
        priority: SchedulingPriority,
    ) -> FsResult<Option<TransferLease>> {
        let owner = owner.to_owned();
        self.call(move |store| {
            store.acquire_runnable_transfer_with_priority(
                &owner,
                lease_ms,
                now_ms,
                max_executing_transfers,
                priority,
            )
        })
    }

    fn list_task_progress(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.list_task_progress(&job_id, run_id))
    }

    fn list_task_page(
        &self,
        job_id: &str,
        run_id: u64,
        offset: usize,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        self.call(move |store| store.list_task_page(&job_id, run_id, offset, limit))
    }

    fn list_task_progress_page_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_task_id: Option<&str>,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let job_id = job_id.to_owned();
        let after_task_id = after_task_id.map(str::to_owned);
        self.call(move |store| {
            store.list_task_progress_page_after(&job_id, run_id, after_task_id.as_deref(), limit)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn full_queue_is_rejected_without_blocking() {
        let (tx, rx) = mpsc::sync_channel::<Job>(1);
        tx.try_send(Job {
            deadline: Instant::now() + CALL_TIMEOUT,
            run: Box::new(|_| {}),
        })
        .unwrap();
        let worker = AsyncPostgresWorker {
            tx: Some(tx),
            joins: Vec::new(),
            cancels: Arc::new(Mutex::new(vec![None])),
        };

        let err = worker.call(|_| Ok(())).unwrap_err();

        assert!(
            err.to_string().contains("queue is full"),
            "unexpected error: {err}"
        );
        drop(rx);
    }

    #[test]
    fn expired_job_does_not_run() {
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);

        run_before_deadline(Instant::now() - Duration::from_millis(1), || {
            flag.store(true, Ordering::SeqCst);
        });

        assert!(!ran.load(Ordering::SeqCst));
    }
}
