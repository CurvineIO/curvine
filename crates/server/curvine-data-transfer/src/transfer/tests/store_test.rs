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

use super::{
    MemoryTransferStore, TransferPlanBatch, TransferStore, TransferTaskOutcome,
    TransferTaskStateUpdate,
};
use curvine_model::{
    TransferCommand, TransferJobRecord, TransferKind, TransferListFilter, TransferProgress,
    TransferState, TransferTaskRecord, TransferTaskState,
};

pub(super) fn job(kind: TransferKind) -> TransferJobRecord {
    let command = TransferCommand {
        kind,
        source_path: "file:///source".into(),
        target_path: "/target".into(),
        ..Default::default()
    };
    TransferJobRecord {
        job_key: command.job_key(),
        job_id: "job-1".into(),
        run_id: 1,
        kind,
        source_path: command.source_path.clone(),
        target_path: command.target_path.clone(),
        command_json: serde_json::to_string(&command).unwrap(),
        mount_snapshot_json: "{}".into(),
        secret_ref_json: "{}".into(),
        cluster_snapshot_version: 1,
        cv_metadata_epoch: None,
        state: TransferState::Pending,
        owner: String::new(),
        lease_epoch: 0,
        lease_expire_at: 0,
        cancel_requested: false,
        summary: TransferProgress::default(),
        client_request_id: "request-1".into(),
        submitter: "test".into(),
        tenant: "test".into(),
        created_at: 10,
        updated_at: 20,
        spec_version: 0,
        spec_blob: Vec::new(),
    }
}

pub(super) fn task(job: &TransferJobRecord) -> TransferTaskRecord {
    TransferTaskRecord {
        job_id: job.job_id.clone(),
        run_id: job.run_id,
        task_id: "task-1".into(),
        attempt_id: 0,
        source_path: job.source_path.clone(),
        target_path: job.target_path.clone(),
        worker_id: 0,
        worker_session_id: String::new(),
        source_read_plan_json: "{}".into(),
        report_target_json: String::new(),
        state: TransferTaskState::Pending,
        progress: TransferProgress::default(),
        retry_count: 0,
        attempt_started_at: 0,
        last_report_at: 0,
        stale_deadline_at: 0,
        updated_at: 20,
        spec_blob: Vec::new(),
        result_json: String::new(),
    }
}

pub(super) fn records_with_spec() -> (TransferJobRecord, TransferTaskRecord) {
    let mut job = job(TransferKind::Export);
    job.spec_version = 7;
    job.spec_blob = vec![0, 255, 3];
    let mut task = task(&job);
    task.spec_blob = vec![255, 0, 2];
    task.result_json = r#"{"count":3}"#.into();
    (job, task)
}

pub(super) fn assert_records(
    store: &dyn TransferStore,
    job: &TransferJobRecord,
    task: &TransferTaskRecord,
) {
    assert_eq!(store.get_transfer(&job.job_id).unwrap().as_ref(), Some(job));
    let tasks = store.list_transfer_tasks(&job.job_id, job.run_id).unwrap();
    assert_eq!(tasks, std::slice::from_ref(task));
    let pending = store
        .claim_pending_tasks(&job.job_id, job.run_id, 1)
        .unwrap();
    assert_eq!(pending, std::slice::from_ref(task));
}

pub(super) fn job_with_paths(
    kind: TransferKind,
    job_id: &str,
    request_id: &str,
    source: &str,
    target: &str,
) -> TransferJobRecord {
    let command = TransferCommand {
        kind,
        source_path: source.into(),
        target_path: target.into(),
        ..Default::default()
    };
    let mut record = job(kind);
    record.job_key = command.job_key();
    record.job_id = job_id.into();
    record.client_request_id = request_id.into();
    record.source_path = source.into();
    record.target_path = target.into();
    record.command_json = serde_json::to_string(&command).unwrap();
    record
}

fn assert_path_filter(store: &dyn TransferStore) {
    let load = job_with_paths(
        TransferKind::Load,
        "job-load",
        "request-load",
        "s3://bucket/data/part-0001",
        "/cv/data/part-0001",
    );
    let export = job_with_paths(
        TransferKind::Export,
        "job-export",
        "request-export",
        "/cv/data/part-0002",
        "s3://bucket/export/part-0002",
    );
    let unicode = job_with_paths(
        TransferKind::Load,
        "job-unicode",
        "request-unicode",
        "/cv/Äpfel/quelle",
        "/cv/Äpfel/ziel",
    );
    store.create_or_get_by_request_id(load).unwrap();
    store.create_or_get_by_request_id(export).unwrap();
    store.create_or_get_by_request_id(unicode).unwrap();

    let list = |path: Option<&str>| {
        store
            .list_transfers(TransferListFilter {
                path: path.map(str::to_string),
                limit: 10,
                ..Default::default()
            })
            .unwrap()
    };
    assert_eq!(list(None).len(), 3);
    // Case-insensitive substring match on the target path only.
    let ids: Vec<_> = list(Some("PART-0001"))
        .iter()
        .map(|job| job.job_id.clone())
        .collect();
    assert_eq!(ids, vec!["job-load".to_string()]);
    let ids: Vec<_> = list(Some("s3://BUCKET/export"))
        .iter()
        .map(|job| job.job_id.clone())
        .collect();
    assert_eq!(ids, vec!["job-export".to_string()]);
    // Source paths are not searched.
    assert!(list(Some("s3://bucket/data")).is_empty());
    assert!(list(Some("/cv/data/part-0002")).is_empty());
    // Non-ASCII case folding (Ä -> ä) must match the target path.
    let ids: Vec<_> = list(Some("äpfel"))
        .iter()
        .map(|job| job.job_id.clone())
        .collect();
    assert_eq!(ids, vec!["job-unicode".to_string()]);
    let ids: Vec<_> = list(Some("ÄPFEL"))
        .iter()
        .map(|job| job.job_id.clone())
        .collect();
    assert_eq!(ids, vec!["job-unicode".to_string()]);
    assert!(list(Some("quelle")).is_empty());
    // LIKE wildcards in the input are matched literally.
    assert!(list(Some("%")).is_empty());
    assert!(list(Some("part_0001")).is_empty());
}

/// The exclusion hides the jobs Curvine starts on its own and keeps everything
/// else, also when combined with the explicit submitter filter and a page limit.
pub(crate) fn assert_excluded_submitters(store: &dyn TransferStore) {
    let user = job_with_paths(
        TransferKind::Load,
        "job-user",
        "request-user",
        "s3://bucket/data/user",
        "/cv/data/user",
    );
    let mut internal = job_with_paths(
        TransferKind::Export,
        "job-internal",
        "request-internal",
        "/cv/data/internal",
        "s3://bucket/data/internal",
    );
    internal.submitter = curvine_model::INTERNAL_SUBMITTERS[0].to_string();
    store.create_or_get_by_request_id(user).unwrap();
    store.create_or_get_by_request_id(internal).unwrap();

    let ids = |filter: TransferListFilter| -> Vec<String> {
        store
            .list_transfers(filter)
            .unwrap()
            .into_iter()
            .map(|job| job.job_id)
            .collect()
    };
    let excluded = || {
        curvine_model::INTERNAL_SUBMITTERS
            .iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
    };

    let mut all = ids(TransferListFilter {
        limit: 10,
        ..Default::default()
    });
    all.sort();
    assert_eq!(
        all,
        vec!["job-internal".to_string(), "job-user".to_string()]
    );

    assert_eq!(
        ids(TransferListFilter {
            excluded_submitters: excluded(),
            limit: 10,
            ..Default::default()
        }),
        vec!["job-user".to_string()]
    );

    // The exclusion is ANDed with an explicit submitter, so asking for the
    // internal submitter and excluding it is empty rather than contradictory.
    assert!(ids(TransferListFilter {
        submitter: Some(curvine_model::INTERNAL_SUBMITTERS[0].to_string()),
        excluded_submitters: excluded(),
        limit: 10,
        ..Default::default()
    })
    .is_empty());

    // A page still fills with the filtered rows.
    assert_eq!(
        ids(TransferListFilter {
            excluded_submitters: excluded(),
            limit: 1,
            ..Default::default()
        }),
        vec!["job-user".to_string()]
    );
}

#[test]
fn memory_list_excludes_internal_submitters() {
    assert_excluded_submitters(&MemoryTransferStore::new());
}

#[test]
fn memory_list_filters_by_path_substring() {
    assert_path_filter(&MemoryTransferStore::new());
}

#[test]
fn memory_spec_and_result_roundtrip() {
    let store = MemoryTransferStore::new();
    let (job, task) = records_with_spec();
    store.create_or_get_by_request_id(job.clone()).unwrap();
    store.insert_tasks(vec![task.clone()]).unwrap();
    assert_records(&store, &job, &task);
}

#[test]
fn memory_request_reuse_checks_specification() {
    assert_spec_reuse(&MemoryTransferStore::new());
}

#[cfg(feature = "transfer-store-sqlite")]
#[test]
fn sqlite_request_reuse_checks_specification() {
    assert_spec_reuse(&super::SqliteTransferStore::open(":memory:").unwrap());
}

fn assert_spec_reuse(store: &dyn TransferStore) {
    let (original, _) = records_with_spec();
    let existing = store
        .create_or_get_by_request_id_checked(original.clone())
        .unwrap();
    for same_request in [true, false] {
        let mut request = original.clone();
        if !same_request {
            request.client_request_id = "request-2".into();
            request.job_id = "job-2".into();
        }
        assert_eq!(
            store
                .create_or_get_by_request_id_checked(request.clone())
                .unwrap(),
            existing
        );
        let mut different_version = request.clone();
        different_version.spec_version += 1;
        assert!(store
            .create_or_get_by_request_id_checked(different_version)
            .is_err());
        request.spec_blob.push(42);
        assert!(store.create_or_get_by_request_id_checked(request).is_err());
    }
}

#[test]
fn legacy_record_json_defaults_new_fields_and_rejects_unknown_kinds() {
    for kind in [TransferKind::Load, TransferKind::Export] {
        let job = job(kind);
        let task = task(&job);
        let mut job_json = serde_json::to_value(&job).unwrap();
        let mut task_json = serde_json::to_value(&task).unwrap();
        for field in ["spec_version", "spec_blob"] {
            job_json.as_object_mut().unwrap().remove(field).unwrap();
        }
        for field in ["spec_blob", "result_json"] {
            task_json.as_object_mut().unwrap().remove(field).unwrap();
        }
        assert_eq!(
            serde_json::from_value::<TransferJobRecord>(job_json.clone()).unwrap(),
            job
        );
        assert_eq!(
            serde_json::from_value::<TransferTaskRecord>(task_json).unwrap(),
            task
        );
        for unknown in [serde_json::json!(99), serde_json::json!("Unknown")] {
            job_json["kind"] = unknown;
            assert!(serde_json::from_value::<TransferJobRecord>(job_json.clone()).is_err());
        }
    }
}

#[test]
fn failed_scan_query_filters_by_watermark() {
    let job = job(TransferKind::Load);
    let store = MemoryTransferStore::new();
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let mut old = task(&job);
    old.task_id = "old".into();
    old.state = TransferTaskState::Failed;
    old.updated_at = 10;
    let mut new = task(&job);
    new.task_id = "new".into();
    new.state = TransferTaskState::Failed;
    new.updated_at = 20;
    let mut completed = task(&job);
    completed.task_id = "completed".into();
    completed.state = TransferTaskState::Completed;
    completed.updated_at = 30;
    store.insert_tasks(vec![old, new, completed]).unwrap();

    let scan = store
        .list_failed_tasks_updated_after(&job.job_id, job.run_id, 10, 10)
        .unwrap();
    assert_eq!(scan.tasks.len(), 1);
    assert_eq!(scan.tasks[0].task_id, "new");
    assert_eq!(scan.through_ms, 20);
}

#[test]
fn bulk_requeue_scan_resumes_from_cursor() {
    let mut job = job(TransferKind::Load);
    job.state = TransferState::Running;
    job.owner = "owner".into();
    job.lease_epoch = 1;
    job.lease_expire_at = 10_000;
    let store = MemoryTransferStore::new();
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let mut skipped = task(&job);
    skipped.task_id = "task-a".into();
    skipped.state = TransferTaskState::Failed;
    let mut retryable = task(&job);
    retryable.task_id = "task-b".into();
    retryable.state = TransferTaskState::Failed;
    retryable.progress.loaded_size = 5;
    let mut tail = task(&job);
    tail.task_id = "task-c".into();
    tail.state = TransferTaskState::Failed;
    store.insert_tasks(vec![skipped, retryable, tail]).unwrap();

    let page = store
        .requeue_failed_tasks_with_progress(&job.job_id, job.run_id, "owner", 1, 1, 100, "", 2)
        .unwrap();
    assert_eq!(page.requeued, 1);
    assert_eq!(page.resume_after.as_deref(), Some("task-b"));

    let page = store
        .requeue_failed_tasks_with_progress(
            &job.job_id,
            job.run_id,
            "owner",
            1,
            1,
            100,
            page.resume_after.as_deref().unwrap(),
            2,
        )
        .unwrap();
    assert_eq!(page.requeued, 0);
    assert_eq!(page.resume_after, None, "the second chunk is exhausted");

    let pending = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].task_id, "task-b");
}

#[test]
fn requeueing_failed_task_increments_retry_count() {
    let mut job = job(TransferKind::Load);
    job.state = TransferState::Running;
    job.owner = "owner".into();
    job.lease_epoch = 1;
    job.lease_expire_at = 10_000;
    let store = MemoryTransferStore::new();
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let mut task = task(&job);
    task.state = TransferTaskState::Failed;
    task.progress.loaded_size = 1;
    store.insert_tasks(vec![task]).unwrap();

    assert!(store
        .update_task_state(TransferTaskStateUpdate {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: job.owner.clone(),
            lease_epoch: job.lease_epoch,
            task_id: "task-1".into(),
            from_states: vec![TransferTaskState::Failed],
            state: TransferTaskState::Pending,
            message: "retry".into(),
            now_ms: 100,
        })
        .unwrap());
    let pending = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 1)
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].retry_count, 1);
}

/// Walk a job with `list_task_progress_page_after` and check the contract every
/// store must keep: each task of the run exactly once, nothing from another
/// run, no result payload, and an empty page after the last cursor. The IDs mix
/// case so byte order and a database collation can disagree; the walk must not
/// depend on which order the store uses.
pub(super) fn verify_progress_page_walk(store: &impl TransferStore) {
    let job = job(TransferKind::Load);
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let ids = ["task-a", "Task-B", "task-c", "TASK-d", "task-E"];
    let mut tasks = ids
        .into_iter()
        .map(|id| {
            let mut record = task(&job);
            record.task_id = id.to_string();
            record.result_json = r#"{"count":1}"#.into();
            record
        })
        .collect::<Vec<_>>();
    let mut other_run = task(&job);
    other_run.run_id = job.run_id + 1;
    other_run.task_id = "task-other-run".into();
    tasks.push(other_run);
    store.insert_tasks(tasks).unwrap();

    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        let page = store
            .list_task_progress_page_after(&job.job_id, job.run_id, cursor.as_deref(), 2)
            .unwrap();
        let Some(last) = page.last() else { break };
        assert!(page.len() <= 2, "page exceeds limit: {}", page.len());
        assert!(
            page.iter().all(|t| t.result_json.is_empty()),
            "progress pages must not carry result payloads"
        );
        cursor = Some(last.task_id.clone());
        seen.extend(page.iter().map(|t| t.task_id.clone()));
        pages += 1;
        assert!(pages <= ids.len(), "walk did not terminate: {seen:?}");
    }
    assert_eq!(pages, 3, "5 tasks in pages of 2: {seen:?}");
    let mut sorted = seen.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        seen.len(),
        "a task was returned twice: {seen:?}"
    );
    let mut expected = ids.map(String::from).to_vec();
    expected.sort();
    assert_eq!(sorted, expected, "walk must cover the run exactly");

    // A middle cursor resumes after it, and a cursor at the last task is empty.
    let rest = store
        .list_task_progress_page_after(&job.job_id, job.run_id, Some(&seen[1]), 10)
        .unwrap();
    assert_eq!(
        rest.iter().map(|t| t.task_id.clone()).collect::<Vec<_>>(),
        seen[2..]
    );
    let after_last = store
        .list_task_progress_page_after(&job.job_id, job.run_id, seen.last().map(|s| s.as_str()), 10)
        .unwrap();
    assert!(after_last.is_empty());
}

#[test]
fn memory_progress_page_walk() {
    verify_progress_page_walk(&MemoryTransferStore::new());
}

/// Every store reports the same outcome for the same rows: the completed and
/// failed counts, and the summary message built from the first failed task
/// that has an error. Without a failed task the message is empty, whatever the
/// other tasks reported.
pub(super) fn verify_task_outcome(store: &impl TransferStore) {
    let job = job(TransferKind::Load);
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let row = |id: &str, state: TransferTaskState, message: &str| {
        let mut record = task(&job);
        record.task_id = id.to_string();
        record.state = state;
        record.progress.message = message.to_string();
        record
    };
    let outcome = || store.task_outcome(&job.job_id, job.run_id).unwrap();
    let projected_summary =
        || TransferTaskOutcome::from(store.task_summary(&job.job_id, job.run_id).unwrap());

    store
        .insert_tasks(vec![row(
            "task-1",
            TransferTaskState::Completed,
            "task completed successfully",
        )])
        .unwrap();
    assert_eq!(
        outcome(),
        TransferTaskOutcome {
            completed: 1,
            failed: 0,
            failure_message: String::new(),
        }
    );
    assert_eq!(outcome(), projected_summary());

    store
        .insert_tasks(vec![
            row("task-2", TransferTaskState::Failed, ""),
            row("task-3", TransferTaskState::Failed, "disk  full\nagain"),
            row("task-4", TransferTaskState::Canceled, "transfer canceled"),
        ])
        .unwrap();
    assert_eq!(
        outcome(),
        TransferTaskOutcome {
            completed: 1,
            failed: 2,
            failure_message: "2 transfer task(s) failed: disk full again".to_string(),
        }
    );
    assert_eq!(outcome(), projected_summary());
}

#[test]
fn memory_task_outcome() {
    verify_task_outcome(&MemoryTransferStore::new());
}

#[cfg(feature = "transfer-store-sqlite")]
mod sqlite {
    use super::*;
    use crate::transfer::SqliteTransferStore;
    use rusqlite::Connection;
    use std::path::PathBuf;

    struct TestDb(PathBuf);

    impl TestDb {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("curvine-spec-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn open(&self) -> SqliteTransferStore {
            SqliteTransferStore::open(self.path()).unwrap()
        }

        fn path(&self) -> PathBuf {
            self.0.join("transfer.db")
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn sqlite_progress_page_walk() {
        let db = TestDb::new();
        verify_progress_page_walk(&db.open());
    }

    #[test]
    fn sqlite_task_outcome() {
        let db = TestDb::new();
        verify_task_outcome(&db.open());
    }

    #[test]
    fn sqlite_plan_batches_clear_and_append_in_short_transactions() {
        let db = TestDb::new();
        let store = db.open();
        let mut job = job(TransferKind::Load);
        job.state = TransferState::Planning;
        job.owner = "owner".into();
        job.lease_epoch = 1;
        job.lease_expire_at = 10_000;
        store.create_or_get_by_request_id(job.clone()).unwrap();

        let mut old = task(&job);
        old.task_id = "old".into();
        store.insert_tasks(vec![old]).unwrap();
        assert_eq!(
            store
                .clear_planned_tasks(&job.job_id, job.run_id, "owner", 1, 100, 10)
                .unwrap(),
            Some(1)
        );
        assert!(store
            .list_transfer_tasks(&job.job_id, job.run_id)
            .unwrap()
            .is_empty());

        let mut new = task(&job);
        new.task_id = "new".into();
        assert!(store
            .append_planned_tasks(TransferPlanBatch {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: "owner".into(),
                lease_epoch: 1,
                tasks: vec![new],
                now_ms: 100,
            })
            .unwrap());
        assert_eq!(
            store
                .list_transfer_tasks(&job.job_id, job.run_id)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Planning
        );
        assert_eq!(
            store
                .clear_planned_tasks(&job.job_id, job.run_id, "owner", 2, 100, 10)
                .unwrap(),
            None
        );
        assert!(!store
            .append_planned_tasks(TransferPlanBatch {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: "owner".into(),
                lease_epoch: 2,
                tasks: Vec::new(),
                now_ms: 100,
            })
            .unwrap());
        assert_eq!(
            store
                .clear_planned_tasks(&job.job_id, job.run_id, "owner", 1, 20_000, 10)
                .unwrap(),
            None
        );
        assert!(store
            .finish_planned_tasks(crate::transfer::TransferPlannedTasks {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: "owner".into(),
                lease_epoch: 1,
                tasks: Vec::new(),
                total_files: 1,
                total_size: 100,
                skipped_files: 0,
                skipped_size: 0,
                message: "planned".into(),
                now_ms: 100,
            })
            .unwrap());
        assert_eq!(
            store.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Dispatching
        );
    }

    #[test]
    fn sqlite_list_excludes_internal_submitters() {
        assert_excluded_submitters(&SqliteTransferStore::open(":memory:").unwrap());
    }

    #[test]
    fn sqlite_list_filters_by_path_substring() {
        assert_path_filter(&SqliteTransferStore::open(":memory:").unwrap());
    }

    #[test]
    fn sqlite_rejects_out_of_range_offsets_and_page_tokens() {
        use crate::transfer::TransferService;
        use curvine_proto::{ListTransferTenantsRequest, ListTransfersRequest};
        use std::sync::Arc;

        let store = Arc::new(SqliteTransferStore::open(":memory:").unwrap());
        let mut job1 = job(TransferKind::Load);
        job1.job_id = "job-a".into();
        job1.client_request_id = "req-a".into();
        job1.tenant = "tenant-a".into();
        let mut job2 = job(TransferKind::Load);
        job2.job_id = "job-b".into();
        job2.client_request_id = "req-b".into();
        job2.tenant = "tenant-b".into();
        store.create_or_get_by_request_id(job1.clone()).unwrap();
        store.create_or_get_by_request_id(job2).unwrap();
        let t1 = task(&job1);
        store.insert_tasks(vec![t1]).unwrap();

        let bad_offset = (i64::MAX as usize) + 1;
        assert!(store
            .list_transfers(TransferListFilter {
                limit: 10,
                offset: bad_offset,
                ..Default::default()
            })
            .is_err());
        assert!(store.list_tenant_summaries(10, bad_offset).is_err());
        assert!(store
            .list_task_page(&job1.job_id, job1.run_id, bad_offset, 10)
            .is_err());

        let service = TransferService::new(store);
        for token in [bad_offset.to_string(), usize::MAX.to_string()] {
            let err = service
                .list_transfers(ListTransfersRequest {
                    page_size: Some(1),
                    page_token: Some(token.clone()),
                    ..Default::default()
                })
                .unwrap_err();
            assert!(
                matches!(err, curvine_error::FsError::InvalidArgument(_)),
                "{token}: {err}"
            );

            let err = service
                .list_tenant_summaries(ListTransferTenantsRequest {
                    page_size: Some(1),
                    page_token: Some(token.clone()),
                })
                .unwrap_err();
            assert!(
                matches!(err, curvine_error::FsError::InvalidArgument(_)),
                "{token}: {err}"
            );
        }
    }

    #[test]
    fn sqlite_spec_and_result_roundtrip_after_reopen() {
        let db = TestDb::new();
        let (job, task) = records_with_spec();
        let store = db.open();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        store.insert_tasks(vec![task.clone()]).unwrap();
        drop(store);
        assert_records(&db.open(), &job, &task);
    }

    #[test]
    fn sqlite_migrates_legacy_rows_and_is_idempotent() {
        for (version, missing_version) in [(1, false), (2, false), (1, true), (2, true)] {
            let db = TestDb::new();
            let job = job(TransferKind::Load);
            let task = task(&job);
            let store = db.open();
            store.create_or_get_by_request_id(job.clone()).unwrap();
            store.insert_tasks(vec![task.clone()]).unwrap();
            drop(store);
            let conn = Connection::open(db.path()).unwrap();
            conn.execute_batch(
                "alter table transfer_jobs drop column spec_version;
                 alter table transfer_jobs drop column spec_blob;
                 alter table transfer_tasks drop column spec_blob;
                 alter table transfer_tasks drop column result_json;",
            )
            .unwrap();
            if version == 1 {
                conn.execute_batch(
                    "drop index transfer_jobs_target_state_idx;
                     alter table transfer_jobs drop column target_path;",
                )
                .unwrap();
            }
            if missing_version {
                conn.execute("drop table transfer_schema_version", [])
                    .unwrap();
            } else {
                conn.execute("update transfer_schema_version set version = ?1", [version])
                    .unwrap();
            }
            drop(conn);
            assert_records(&db.open(), &job, &task);
            assert_records(&db.open(), &job, &task);
            let conn = Connection::open(db.path()).unwrap();
            let upgraded: i64 = conn
                .query_row("select version from transfer_schema_version", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(upgraded, 3);
        }
    }

    #[cfg(feature = "transfer-server")]
    #[test]
    fn sqlite_spec_capability_reads_the_persisted_schema_version() {
        use crate::transfer::TransferStoreBackend;

        let db = TestDb::new();
        let store = TransferStoreBackend::Sqlite(db.open());
        assert_eq!(store.spec_schema_versions().unwrap(), Some((3, 3)));
        Connection::open(db.path())
            .unwrap()
            .execute("update transfer_schema_version set version = 2", [])
            .unwrap();
        assert_eq!(store.spec_schema_versions().unwrap(), Some((2, 3)));
    }

    #[test]
    fn sqlite_waits_for_a_concurrent_schema_writer() {
        use std::time::Duration;
        let db = TestDb::new();
        let conn = Connection::open(db.path()).unwrap();
        conn.execute_batch("begin immediate").unwrap();
        let path = db.path();
        let (started, waiting) = std::sync::mpsc::channel();
        let opener = std::thread::spawn(move || {
            started.send(()).unwrap();
            SqliteTransferStore::open(path)
        });
        waiting.recv().unwrap();
        std::thread::sleep(Duration::from_millis(75));
        assert!(!opener.is_finished());
        conn.execute_batch("commit").unwrap();
        opener.join().unwrap().unwrap();
    }

    #[test]
    fn sqlite_refuses_inconsistent_unversioned_schema_with_path() {
        let db = TestDb::new();
        drop(db.open());
        Connection::open(db.path()).unwrap().execute_batch(
            "drop table transfer_schema_version; alter table transfer_jobs drop column spec_version;",
        ).unwrap();
        let err = SqliteTransferStore::open(db.path())
            .err()
            .expect("inconsistent geometry must fail");
        assert!(err
            .to_string()
            .contains("Cannot determine sqlite transfer schema version"));
        assert!(err.to_string().contains(db.path().to_str().unwrap()));
    }

    #[test]
    fn sqlite_unknown_kind_is_error_not_load() {
        let db = TestDb::new();
        let job = job(TransferKind::Load);
        let store = db.open();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        Connection::open(db.path())
            .unwrap()
            .execute(
                "update transfer_jobs set kind = 99 where job_id = ?1",
                [&job.job_id],
            )
            .unwrap();
        assert!(store.get_transfer(&job.job_id).is_err());
        assert!(store.list_active_transfers().is_err());
    }

    #[test]
    fn sqlite_requeueing_failed_task_increments_retry_count() {
        let mut job = job(TransferKind::Load);
        job.state = TransferState::Running;
        job.owner = "owner".into();
        job.lease_epoch = 1;
        job.lease_expire_at = 10_000;
        let db = TestDb::new();
        let store = db.open();
        store.create_or_get_by_request_id(job.clone()).unwrap();
        let mut task = task(&job);
        task.state = TransferTaskState::Failed;
        task.progress.loaded_size = 1;
        store.insert_tasks(vec![task]).unwrap();
        assert!(store
            .update_task_state(TransferTaskStateUpdate {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: job.owner.clone(),
                lease_epoch: job.lease_epoch,
                task_id: "task-1".into(),
                from_states: vec![TransferTaskState::Failed],
                state: TransferTaskState::Pending,
                message: "retry".into(),
                now_ms: 100,
            })
            .unwrap());
        let pending = store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 1)
            .unwrap();
        assert_eq!(pending[0].retry_count, 1);
    }

    #[test]
    fn plan_batches_clear_old_rows_and_append_without_publishing() {
        let mut job = job(TransferKind::Load);
        job.state = TransferState::Planning;
        job.owner = "owner".into();
        job.lease_epoch = 1;
        job.lease_expire_at = 10_000;
        let store = MemoryTransferStore::new();
        store.create_or_get_by_request_id(job.clone()).unwrap();

        let mut old = task(&job);
        old.task_id = "old".into();
        store.insert_tasks(vec![old]).unwrap();
        assert_eq!(
            store
                .clear_planned_tasks("job-1", job.run_id, "owner", 1, 100, 10)
                .unwrap(),
            Some(1)
        );
        assert!(store
            .list_transfer_tasks("job-1", job.run_id)
            .unwrap()
            .is_empty());

        let mut new = task(&job);
        new.task_id = "new".into();
        assert!(store
            .append_planned_tasks(TransferPlanBatch {
                job_id: job.job_id.clone(),
                run_id: job.run_id,
                owner: "owner".into(),
                lease_epoch: 1,
                tasks: vec![new],
                now_ms: 100,
            })
            .unwrap());
        assert_eq!(
            store
                .list_transfer_tasks("job-1", job.run_id)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store.get_transfer("job-1").unwrap().unwrap().state,
            TransferState::Planning
        );
        assert_eq!(
            store
                .clear_planned_tasks("job-1", job.run_id, "other", 1, 100, 10)
                .unwrap(),
            None
        );
    }
}
