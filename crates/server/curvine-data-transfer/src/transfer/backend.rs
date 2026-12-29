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

use super::SchedulingPriority;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_model::{
    StaleTaskAttempt, TaskAttemptStart, TransferJobRecord, TransferLease, TransferListFilter,
    TransferPlanningProgress, TransferStateUpdate, TransferTaskRecord, TransferTaskReport,
    TransferTaskState, TransferTenantSummary,
};
use std::time::Instant;

#[cfg(feature = "transfer-store-postgres")]
use crate::transfer::AsyncPostgresWorker;
#[cfg(feature = "transfer-store-mysql")]
use crate::transfer::MysqlTransferStore;
#[cfg(feature = "transfer-store-sqlite")]
use crate::transfer::SqliteTransferStore;
use crate::transfer::{
    FailedRequeuePage, FailedTaskScan, MemoryTransferStore, StaleTaskDeferral, TransferMetrics,
    TransferPlanBatch, TransferPlannedTasks, TransferRequeueUpdate, TransferStore,
    TransferTaskStateUpdate,
};

pub enum TransferStoreBackend {
    Memory(MemoryTransferStore),
    #[cfg(feature = "transfer-store-sqlite")]
    Sqlite(SqliteTransferStore),
    #[cfg(feature = "transfer-store-mysql")]
    Mysql(MysqlTransferStore),
    #[cfg(feature = "transfer-store-postgres")]
    Postgres(AsyncPostgresWorker),
}

impl TransferStore for TransferStoreBackend {
    fn load_batches(&self) -> Option<&dyn super::LoadBatchStore> {
        match self {
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => Some(store),
            _ => None,
        }
    }

    fn check_available(&self) -> FsResult<()> {
        self.record_store_operation("check_available", || match self {
            Self::Memory(store) => store.check_available(),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.check_available(),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.check_available(),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.check_available(),
        })
    }

    fn create_or_get_by_request_id(&self, job: TransferJobRecord) -> FsResult<TransferJobRecord> {
        self.record_store_operation("create_or_get_by_request_id", || match self {
            Self::Memory(store) => store.create_or_get_by_request_id(job),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.create_or_get_by_request_id(job),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.create_or_get_by_request_id(job),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.create_or_get_by_request_id(job),
        })
    }

    fn create_or_get_by_request_id_checked(
        &self,
        job: TransferJobRecord,
    ) -> FsResult<TransferJobRecord> {
        self.record_store_operation("create_or_get_by_request_id_checked", || match self {
            Self::Memory(store) => store.create_or_get_by_request_id_checked(job),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.create_or_get_by_request_id_checked(job),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.create_or_get_by_request_id_checked(job),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.create_or_get_by_request_id_checked(job),
        })
    }

    fn get_transfer(&self, job_id: &str) -> FsResult<Option<TransferJobRecord>> {
        self.record_store_operation("get_transfer", || match self {
            Self::Memory(store) => store.get_transfer(job_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.get_transfer(job_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.get_transfer(job_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.get_transfer(job_id),
        })
    }

    fn get_transfer_by_request(
        &self,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        self.record_store_operation("get_transfer_by_request", || match self {
            Self::Memory(store) => store.get_transfer_by_request(submitter, client_request_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.get_transfer_by_request(submitter, client_request_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.get_transfer_by_request(submitter, client_request_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.get_transfer_by_request(submitter, client_request_id),
        })
    }

    fn list_active_transfers(&self) -> FsResult<Vec<TransferJobRecord>> {
        self.record_store_operation("list_active_transfers", || match self {
            Self::Memory(store) => store.list_active_transfers(),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_active_transfers(),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_active_transfers(),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_active_transfers(),
        })
    }

    fn has_active_transfer_by_key(&self, job_key: &str) -> FsResult<bool> {
        self.record_store_operation("has_active_transfer_by_key", || match self {
            Self::Memory(store) => store.has_active_transfer_by_key(job_key),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.has_active_transfer_by_key(job_key),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.has_active_transfer_by_key(job_key),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.has_active_transfer_by_key(job_key),
        })
    }

    fn find_conflicting_active_transfer(
        &self,
        target_path: &str,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        self.record_store_operation("find_conflicting_active_transfer", || match self {
            Self::Memory(store) => {
                store.find_conflicting_active_transfer(target_path, submitter, client_request_id)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.find_conflicting_active_transfer(target_path, submitter, client_request_id)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.find_conflicting_active_transfer(target_path, submitter, client_request_id)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.find_conflicting_active_transfer(target_path, submitter, client_request_id)
            }
        })
    }

    fn count_active_transfers(&self) -> FsResult<u64> {
        self.record_store_operation("count_active_transfers", || match self {
            Self::Memory(store) => store.count_active_transfers(),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.count_active_transfers(),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.count_active_transfers(),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.count_active_transfers(),
        })
    }

    fn count_executing_transfers(&self) -> FsResult<u64> {
        self.record_store_operation("count_executing_transfers", || match self {
            Self::Memory(store) => store.count_executing_transfers(),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.count_executing_transfers(),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.count_executing_transfers(),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.count_executing_transfers(),
        })
    }

    fn list_transfers(&self, filter: TransferListFilter) -> FsResult<Vec<TransferJobRecord>> {
        self.record_store_operation("list_transfers", || match self {
            Self::Memory(store) => store.list_transfers(filter),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_transfers(filter),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_transfers(filter),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_transfers(filter),
        })
    }

    fn list_tenant_summaries(
        &self,
        limit: usize,
        offset: usize,
    ) -> FsResult<Vec<TransferTenantSummary>> {
        self.record_store_operation("list_tenant_summaries", || match self {
            Self::Memory(store) => store.list_tenant_summaries(limit, offset),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_tenant_summaries(limit, offset),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_tenant_summaries(limit, offset),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_tenant_summaries(limit, offset),
        })
    }

    fn purge_terminal_transfers(&self, older_than_ms: i64, limit: usize) -> FsResult<usize> {
        self.record_store_operation("purge_terminal_transfers", || match self {
            Self::Memory(store) => store.purge_terminal_transfers(older_than_ms, limit),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.purge_terminal_transfers(older_than_ms, limit),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.purge_terminal_transfers(older_than_ms, limit),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.purge_terminal_transfers(older_than_ms, limit),
        })
    }

    fn list_task_progress(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_task_progress", || match self {
            Self::Memory(store) => store.list_task_progress(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_task_progress(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_task_progress(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_task_progress(job_id, run_id),
        })
    }

    fn list_transfer_tasks(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_transfer_tasks", || match self {
            Self::Memory(store) => store.list_transfer_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_transfer_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_transfer_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_transfer_tasks(job_id, run_id),
        })
    }

    fn list_task_page(
        &self,
        job_id: &str,
        run_id: u64,
        offset: usize,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_task_page", || match self {
            Self::Memory(store) => store.list_task_page(job_id, run_id, offset, limit),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_task_page(job_id, run_id, offset, limit),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_task_page(job_id, run_id, offset, limit),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_task_page(job_id, run_id, offset, limit),
        })
    }

    fn list_task_progress_page_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_task_id: Option<&str>,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_task_progress_page_after", || match self {
            Self::Memory(store) => {
                store.list_task_progress_page_after(job_id, run_id, after_task_id, limit)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.list_task_progress_page_after(job_id, run_id, after_task_id, limit)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.list_task_progress_page_after(job_id, run_id, after_task_id, limit)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.list_task_progress_page_after(job_id, run_id, after_task_id, limit)
            }
        })
    }

    fn request_cancel(&self, job_id: &str, run_id: u64, now_ms: i64) -> FsResult<bool> {
        self.record_store_operation("request_cancel", || match self {
            Self::Memory(store) => store.request_cancel(job_id, run_id, now_ms),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.request_cancel(job_id, run_id, now_ms),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.request_cancel(job_id, run_id, now_ms),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.request_cancel(job_id, run_id, now_ms),
        })
    }

    fn acquire_runnable_transfer(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
    ) -> FsResult<Option<TransferLease>> {
        self.acquire_runnable_transfer_with_priority(
            owner,
            lease_ms,
            now_ms,
            max_executing_transfers,
            SchedulingPriority::Legacy,
        )
    }

    fn acquire_runnable_transfer_with_priority(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
        priority: SchedulingPriority,
    ) -> FsResult<Option<TransferLease>> {
        self.record_store_operation("acquire_runnable_transfer", || match self {
            Self::Memory(store) => store.acquire_runnable_transfer_with_priority(
                owner,
                lease_ms,
                now_ms,
                max_executing_transfers,
                priority,
            ),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.acquire_runnable_transfer_with_priority(
                owner,
                lease_ms,
                now_ms,
                max_executing_transfers,
                priority,
            ),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.acquire_runnable_transfer_with_priority(
                owner,
                lease_ms,
                now_ms,
                max_executing_transfers,
                priority,
            ),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.acquire_runnable_transfer_with_priority(
                owner,
                lease_ms,
                now_ms,
                max_executing_transfers,
                priority,
            ),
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
        self.record_store_operation("renew_lease", || match self {
            Self::Memory(store) => {
                store.renew_lease(job_id, run_id, owner, lease_epoch, lease_ms, now_ms)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.renew_lease(job_id, run_id, owner, lease_epoch, lease_ms, now_ms)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.renew_lease(job_id, run_id, owner, lease_epoch, lease_ms, now_ms)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.renew_lease(job_id, run_id, owner, lease_epoch, lease_ms, now_ms)
            }
        })
    }

    fn update_transfer_state(&self, update: TransferStateUpdate) -> FsResult<bool> {
        self.record_store_operation("update_transfer_state", || match self {
            Self::Memory(store) => store.update_transfer_state(update),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.update_transfer_state(update),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.update_transfer_state(update),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.update_transfer_state(update),
        })
    }

    fn update_planning_progress(&self, update: TransferPlanningProgress) -> FsResult<bool> {
        self.record_store_operation("update_planning_progress", || match self {
            Self::Memory(store) => store.update_planning_progress(update),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.update_planning_progress(update),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.update_planning_progress(update),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.update_planning_progress(update),
        })
    }

    fn requeue_transfer(&self, update: TransferRequeueUpdate) -> FsResult<bool> {
        self.record_store_operation("requeue_transfer", || match self {
            Self::Memory(store) => store.requeue_transfer(update),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.requeue_transfer(update),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.requeue_transfer(update),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.requeue_transfer(update),
        })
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
        self.record_store_operation("set_transfer_cv_metadata_epoch", || match self {
            Self::Memory(store) => store.set_transfer_cv_metadata_epoch(
                job_id,
                run_id,
                owner,
                lease_epoch,
                cv_metadata_epoch,
                now_ms,
            ),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.set_transfer_cv_metadata_epoch(
                job_id,
                run_id,
                owner,
                lease_epoch,
                cv_metadata_epoch,
                now_ms,
            ),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.set_transfer_cv_metadata_epoch(
                job_id,
                run_id,
                owner,
                lease_epoch,
                cv_metadata_epoch,
                now_ms,
            ),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.set_transfer_cv_metadata_epoch(
                job_id,
                run_id,
                owner,
                lease_epoch,
                cv_metadata_epoch,
                now_ms,
            ),
        })
    }

    fn insert_tasks(&self, tasks: Vec<TransferTaskRecord>) -> FsResult<()> {
        self.record_store_operation("insert_tasks", || match self {
            Self::Memory(store) => store.insert_tasks(tasks),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.insert_tasks(tasks),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.insert_tasks(tasks),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.insert_tasks(tasks),
        })
    }

    fn finish_planned_tasks(&self, update: TransferPlannedTasks) -> FsResult<bool> {
        self.record_store_operation("finish_planned_tasks", || match self {
            Self::Memory(store) => store.finish_planned_tasks(update),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.finish_planned_tasks(update),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.finish_planned_tasks(update),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.finish_planned_tasks(update),
        })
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
        self.record_store_operation("clear_planned_tasks", || match self {
            Self::Memory(store) => {
                store.clear_planned_tasks(job_id, run_id, owner, lease_epoch, now_ms, limit)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.clear_planned_tasks(job_id, run_id, owner, lease_epoch, now_ms, limit)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.clear_planned_tasks(job_id, run_id, owner, lease_epoch, now_ms, limit)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.clear_planned_tasks(job_id, run_id, owner, lease_epoch, now_ms, limit)
            }
        })
    }

    fn append_planned_tasks(&self, batch: TransferPlanBatch) -> FsResult<bool> {
        self.record_store_operation("append_planned_tasks", || match self {
            Self::Memory(store) => store.append_planned_tasks(batch),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.append_planned_tasks(batch),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.append_planned_tasks(batch),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.append_planned_tasks(batch),
        })
    }

    fn update_task_state(&self, update: TransferTaskStateUpdate) -> FsResult<bool> {
        self.record_store_operation("update_task_state", || match self {
            Self::Memory(store) => store.update_task_state(update),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.update_task_state(update),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.update_task_state(update),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.update_task_state(update),
        })
    }

    fn claim_pending_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("claim_pending_tasks", || match self {
            Self::Memory(store) => store.claim_pending_tasks(job_id, run_id, limit),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.claim_pending_tasks(job_id, run_id, limit),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.claim_pending_tasks(job_id, run_id, limit),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.claim_pending_tasks(job_id, run_id, limit),
        })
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
        self.record_store_operation("mark_stale_attempts", || match self {
            Self::Memory(store) => {
                store.mark_stale_attempts(job_id, run_id, owner, lease_epoch, now_ms, task_ids)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.mark_stale_attempts(job_id, run_id, owner, lease_epoch, now_ms, task_ids)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.mark_stale_attempts(job_id, run_id, owner, lease_epoch, now_ms, task_ids)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.mark_stale_attempts(job_id, run_id, owner, lease_epoch, now_ms, task_ids)
            }
        })
    }

    fn list_stale_running_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        stale_before_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_stale_running_tasks", || match self {
            Self::Memory(store) => {
                store.list_stale_running_tasks(job_id, run_id, stale_before_ms, limit)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.list_stale_running_tasks(job_id, run_id, stale_before_ms, limit)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.list_stale_running_tasks(job_id, run_id, stale_before_ms, limit)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.list_stale_running_tasks(job_id, run_id, stale_before_ms, limit)
            }
        })
    }

    fn list_tasks_by_state(
        &self,
        job_id: &str,
        run_id: u64,
        state: TransferTaskState,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        self.record_store_operation("list_tasks_by_state", || match self {
            Self::Memory(store) => store.list_tasks_by_state(job_id, run_id, state, limit),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.list_tasks_by_state(job_id, run_id, state, limit),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.list_tasks_by_state(job_id, run_id, state, limit),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.list_tasks_by_state(job_id, run_id, state, limit),
        })
    }

    fn list_failed_tasks_updated_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_ms: i64,
        limit: usize,
    ) -> FsResult<FailedTaskScan> {
        self.record_store_operation("list_failed_tasks_updated_after", || match self {
            Self::Memory(store) => {
                store.list_failed_tasks_updated_after(job_id, run_id, after_ms, limit)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.list_failed_tasks_updated_after(job_id, run_id, after_ms, limit)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.list_failed_tasks_updated_after(job_id, run_id, after_ms, limit)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.list_failed_tasks_updated_after(job_id, run_id, after_ms, limit)
            }
        })
    }

    fn has_failed_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        self.record_store_operation("has_failed_tasks", || match self {
            Self::Memory(store) => store.has_failed_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.has_failed_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.has_failed_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.has_failed_tasks(job_id, run_id),
        })
    }

    fn has_recoverable_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        self.record_store_operation("has_recoverable_tasks", || match self {
            Self::Memory(store) => store.has_recoverable_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.has_recoverable_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.has_recoverable_tasks(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.has_recoverable_tasks(job_id, run_id),
        })
    }

    fn task_summary(
        &self,
        job_id: &str,
        run_id: u64,
    ) -> FsResult<curvine_model::TransferTaskSummary> {
        self.record_store_operation("task_summary", || match self {
            Self::Memory(store) => store.task_summary(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.task_summary(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.task_summary(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.task_summary(job_id, run_id),
        })
    }

    fn task_outcome(
        &self,
        job_id: &str,
        run_id: u64,
    ) -> FsResult<crate::transfer::TransferTaskOutcome> {
        self.record_store_operation("task_outcome", || match self {
            Self::Memory(store) => store.task_outcome(job_id, run_id),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.task_outcome(job_id, run_id),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.task_outcome(job_id, run_id),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.task_outcome(job_id, run_id),
        })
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
        self.record_store_operation("requeue_failed_tasks_with_progress", || match self {
            Self::Memory(store) => store.requeue_failed_tasks_with_progress(
                job_id,
                run_id,
                owner,
                lease_epoch,
                max_retries,
                now_ms,
                after_task_id,
                limit,
            ),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.requeue_failed_tasks_with_progress(
                job_id,
                run_id,
                owner,
                lease_epoch,
                max_retries,
                now_ms,
                after_task_id,
                limit,
            ),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.requeue_failed_tasks_with_progress(
                job_id,
                run_id,
                owner,
                lease_epoch,
                max_retries,
                now_ms,
                after_task_id,
                limit,
            ),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.requeue_failed_tasks_with_progress(
                job_id,
                run_id,
                owner,
                lease_epoch,
                max_retries,
                now_ms,
                after_task_id,
                limit,
            ),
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
        self.record_store_operation("cancel_recoverable_tasks", || match self {
            Self::Memory(store) => {
                store.cancel_recoverable_tasks(job_id, run_id, owner, lease_epoch, message, now_ms)
            }
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => {
                store.cancel_recoverable_tasks(job_id, run_id, owner, lease_epoch, message, now_ms)
            }
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => {
                store.cancel_recoverable_tasks(job_id, run_id, owner, lease_epoch, message, now_ms)
            }
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => {
                store.cancel_recoverable_tasks(job_id, run_id, owner, lease_epoch, message, now_ms)
            }
        })
    }

    fn start_task_attempt(&self, start: TaskAttemptStart) -> FsResult<bool> {
        self.record_store_operation("start_task_attempt", || match self {
            Self::Memory(store) => store.start_task_attempt(start),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.start_task_attempt(start),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.start_task_attempt(start),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.start_task_attempt(start),
        })
    }

    fn update_task_report(&self, report: TransferTaskReport) -> FsResult<bool> {
        self.record_store_operation("update_task_report", || match self {
            Self::Memory(store) => store.update_task_report(report),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.update_task_report(report),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.update_task_report(report),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.update_task_report(report),
        })
    }

    fn defer_stale_task(&self, deferral: StaleTaskDeferral) -> FsResult<bool> {
        self.record_store_operation("defer_stale_task", || match self {
            Self::Memory(store) => store.defer_stale_task(deferral),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.defer_stale_task(deferral),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.defer_stale_task(deferral),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.defer_stale_task(deferral),
        })
    }

    fn start_task_attempts(&self, starts: Vec<TaskAttemptStart>) -> Vec<FsResult<bool>> {
        self.record_store_batch("start_task_attempts", || match self {
            Self::Memory(store) => store.start_task_attempts(starts),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.start_task_attempts(starts),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.start_task_attempts(starts),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.start_task_attempts(starts),
        })
    }

    fn report_batch_size(&self) -> usize {
        match self {
            Self::Memory(store) => store.report_batch_size(),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.report_batch_size(),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.report_batch_size(),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.report_batch_size(),
        }
    }

    fn update_task_reports(&self, reports: Vec<TransferTaskReport>) -> Vec<FsResult<bool>> {
        self.record_store_batch("update_task_reports", || match self {
            Self::Memory(store) => store.update_task_reports(reports),
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(store) => store.update_task_reports(reports),
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(store) => store.update_task_reports(reports),
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(store) => store.update_task_reports(reports),
        })
    }
}

impl TransferStoreBackend {
    pub fn backend_label(&self) -> &'static str {
        match self {
            Self::Memory(_) => "memory",
            #[cfg(feature = "transfer-store-sqlite")]
            Self::Sqlite(_) => "sqlite",
            #[cfg(feature = "transfer-store-mysql")]
            Self::Mysql(_) => "mysql",
            #[cfg(feature = "transfer-store-postgres")]
            Self::Postgres(_) => "postgres",
        }
    }

    /// Read the actual schema and the first version with spec/result columns.
    #[cfg(feature = "transfer-server")]
    pub(super) fn spec_schema_versions(&self) -> FsResult<Option<(u64, u64)>> {
        match self {
            Self::Memory(_) => Ok(None),
            Self::Sqlite(store) => store.spec_schema_versions().map(Some),
            Self::Mysql(store) => store.spec_schema_versions().map(Some),
            Self::Postgres(store) => store.spec_schema_versions().map(Some),
        }
    }

    fn record_store_operation<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce() -> FsResult<T>,
    ) -> FsResult<T> {
        let start = Instant::now();
        let result = f();
        if let Ok(metrics) = TransferMetrics::get() {
            let backend = self.backend_label();
            metrics.observe_store_operation(
                backend,
                operation,
                if result.is_ok() { "success" } else { "error" },
                start.elapsed().as_micros(),
            );
            if is_store_unavailable_result(&result) {
                metrics.record_store_unavailable(backend, operation);
            } else {
                metrics.record_store_available(backend);
            }
        }
        result
    }

    /// `record_store_operation` for an operation that answers each item of a
    /// batch: one observation per call, failed when any item failed.
    fn record_store_batch<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce() -> Vec<FsResult<T>>,
    ) -> Vec<FsResult<T>> {
        let start = Instant::now();
        let results = f();
        if let Ok(metrics) = TransferMetrics::get() {
            let backend = self.backend_label();
            metrics.observe_store_operation(
                backend,
                operation,
                if results.iter().all(Result::is_ok) {
                    "success"
                } else {
                    "error"
                },
                start.elapsed().as_micros(),
            );
            if results.iter().any(is_store_unavailable_result) {
                metrics.record_store_unavailable(backend, operation);
            } else {
                metrics.record_store_available(backend);
            }
        }
        results
    }
}

fn is_store_unavailable_result<T>(result: &FsResult<T>) -> bool {
    let Err(err) = result else {
        return false;
    };
    is_store_unavailable_error(err)
}

pub(crate) fn is_store_unavailable_error(err: &FsError) -> bool {
    if matches!(
        err.kind(),
        curvine_error::ErrorKind::IO | curvine_error::ErrorKind::TransferStoreUnavailable
    ) {
        return true;
    }

    let message = err.to_string();
    message.contains("sqlite transfer store error:")
        || message.contains("mysql transfer store error:")
        || message.contains("postgresql transfer store error:")
        || message.contains("Unknown database")
        || message.contains("No database selected")
        || message.contains("doesn't exist")
        || message.contains("Can't connect")
        || message.contains("Connection refused")
        || message.contains("Lost connection")
        || message.contains("server has gone away")
}
