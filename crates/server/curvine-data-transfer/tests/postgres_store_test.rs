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

use curvine_data_transfer::transfer::{
    AsyncPostgresWorker, LoadBatchStore, PostgresTransferStore, SchedulingPriority,
    TransferPlanBatch, TransferPlannedTasks, TransferRequeueUpdate, TransferService, TransferStore,
    TransferStoreBackend, TransferTaskOutcome,
};
use curvine_model::{
    TaskAttemptStart, TransferJobRecord, TransferKind, TransferProgress, TransferState,
    TransferTaskRecord, TransferTaskReport, TransferTaskState,
};
use postgres::{Client, Config};
use std::str::FromStr;
use std::sync::Arc;

#[path = "common/pg_schema.rs"]
mod pg_schema;
use pg_schema::{admin_client, test_store_url};

#[test]
fn postgres_store_rejects_an_unreadable_root_certificate() {
    let err = match PostgresTransferStore::open(
        "postgresql://transfer@localhost:5432/curvine_transfer?sslmode=require&sslrootcert=/curvine-missing-root-ca.pem",
    ) {
        Ok(_) => panic!("missing root certificate must reject the store URL"),
        Err(err) => err,
    };

    assert!(err
        .to_string()
        .contains("Unable to read PostgreSQL root certificate"));
}

#[test]
fn postgres_store_ignores_root_certificate_when_tls_is_disabled() {
    let Some(url) = std::env::var("CURVINE_TRANSFER_POSTGRES_URL").ok() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL sslmode=disable test"
        );
        return;
    };
    let config = Config::from_str(&url).unwrap();
    if config.get_ssl_mode() != postgres::config::SslMode::Disable {
        eprintln!("PostgreSQL URL does not use sslmode=disable; skipping test");
        return;
    }
    if url.contains("sslrootcert=") {
        eprintln!("PostgreSQL URL already contains sslrootcert; skipping test");
        return;
    }
    let url = format!("{url}&sslrootcert=/curvine-missing-root-ca.pem");

    PostgresTransferStore::open(&url)
        .unwrap()
        .check_available()
        .unwrap();
}

#[test]
fn postgres_store_connects_with_a_private_ca() {
    let Some(url) = std::env::var("CURVINE_TRANSFER_POSTGRES_TLS_URL").ok() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_TLS_URL is not set; skipping PostgreSQL TLS test");
        return;
    };

    PostgresTransferStore::open(&url)
        .unwrap()
        .check_available()
        .unwrap();
}

fn transfer_job(id: &str, target_path: &str) -> TransferJobRecord {
    TransferJobRecord {
        job_key: format!("key-{id}"),
        job_id: format!("job-{id}"),
        run_id: 1,
        kind: TransferKind::Load,
        source_path: format!("file:///source-{id}"),
        target_path: target_path.to_string(),
        command_json: "{}".to_string(),
        mount_snapshot_json: "{}".to_string(),
        secret_ref_json: "{}".to_string(),
        cluster_snapshot_version: 1,
        cv_metadata_epoch: None,
        state: TransferState::Pending,
        owner: String::new(),
        lease_epoch: 0,
        lease_expire_at: 0,
        cancel_requested: false,
        summary: TransferProgress::default(),
        client_request_id: format!("request-{id}"),
        submitter: "postgres-store-test".to_string(),
        tenant: "postgres-store-test".to_string(),
        spec_version: 0,
        spec_blob: Vec::new(),
        created_at: 1,
        updated_at: 1,
    }
}

fn transfer_task(job: &TransferJobRecord) -> TransferTaskRecord {
    TransferTaskRecord {
        job_id: job.job_id.clone(),
        run_id: job.run_id,
        task_id: "task-1".to_string(),
        attempt_id: 0,
        source_path: job.source_path.clone(),
        target_path: job.target_path.clone(),
        worker_id: 0,
        worker_session_id: String::new(),
        source_read_plan_json: "{}".to_string(),
        report_target_json: "{}".to_string(),
        state: TransferTaskState::Pending,
        progress: TransferProgress::default(),
        spec_blob: Vec::new(),
        result_json: String::new(),
        retry_count: 0,
        attempt_started_at: 0,
        last_report_at: 0,
        stale_deadline_at: 0,
        updated_at: 1,
    }
}

#[test]
fn postgres_migrates_v1_and_reopens_without_rewriting_legacy_rows() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL migration test");
        return;
    };
    let job = transfer_job("legacy", "/legacy");
    let task = transfer_task(&job);
    let store = PostgresTransferStore::open(&url).unwrap();
    store.create_or_get_by_request_id(job.clone()).unwrap();
    store.insert_tasks(vec![task.clone()]).unwrap();
    drop(store);

    let mut conn = admin_client(&url).unwrap();
    conn.batch_execute(
        "alter table transfer_jobs drop column spec_version, drop column spec_blob;
         alter table transfer_tasks drop column spec_blob, drop column result_json;
         update transfer_jobs set record_json = (record_json::jsonb - 'spec_version' - 'spec_blob')::text;
         update transfer_tasks set record_json = (record_json::jsonb - 'spec_blob' - 'result_json')::text;
         update transfer_schema_version set version = 1, updated_at = 0;",
    )
    .unwrap();

    let version = || {
        admin_client(&url)
            .unwrap()
            .query_one(
                "select version, updated_at from transfer_schema_version",
                &[],
            )
            .map(|row| (row.get::<_, i64>(0), row.get::<_, i64>(1)))
            .unwrap()
    };
    let first = PostgresTransferStore::open(&url).unwrap();
    let upgraded = version();
    assert_eq!(upgraded.0, 3);
    assert!(upgraded.1 > 0);
    let reopened = PostgresTransferStore::open(&url).unwrap();
    assert_eq!(version(), upgraded);
    for store in [first, reopened] {
        assert_eq!(store.get_transfer(&job.job_id).unwrap(), Some(job.clone()));
        assert_eq!(
            store.list_transfer_tasks(&job.job_id, job.run_id).unwrap(),
            vec![task.clone()]
        );
    }
}

#[test]
fn postgres_ancestor_conflicts_preserve_path_and_request_semantics() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let deep = "/data/a_b%/2026/12/02/shard/part/clip/file";
    let mut root = transfer_job("root", "/");
    root.state = TransferState::Completed;
    store.create_or_get_by_request_id_checked(root).unwrap();
    let parent = transfer_job("parent", "/data/a_b%");
    store
        .create_or_get_by_request_id_checked(parent.clone())
        .unwrap();
    let find = |path: &str, request: &str| {
        store
            .find_conflicting_active_transfer(path, &parent.submitter, request)
            .unwrap()
            .map(|job| job.job_id)
    };
    assert_eq!(find(deep, "other"), Some(parent.job_id.clone()));
    assert_eq!(find(deep, &parent.client_request_id), None);
    assert_eq!(find("/data/a_b%2/child", "other"), None);
    assert_eq!(find("/", "other"), Some(parent.job_id));

    // Seed overlapping active ancestors to check which conflict is reported.
    // Normal submissions reject this combination.
    let mut db = admin_client(&url).unwrap();
    let active_root = transfer_job("root", "/");
    db.execute(
        "update transfer_jobs set state = $1, record_json = $2 where job_id = $3",
        &[
            &(active_root.state as i32),
            &serde_json::to_string(&active_root).unwrap(),
            &active_root.job_id,
        ],
    )
    .unwrap();
    assert_eq!(find(deep, "other"), Some(active_root.job_id));
}

#[test]
fn postgres_gate_metric_counts_submit_and_acquire() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let count = |operation: &str| -> u64 {
        let prefix = format!(
            "transfer_postgres_gate_acquire_duration_us_count{{operation=\"{operation}\"}} "
        );
        curvine_metrics::Metrics::text_output()
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .map_or(0, |value| value.parse().unwrap())
    };
    let submits = count("submit");
    let acquires = count("acquire");
    store
        .create_or_get_by_request_id_checked(transfer_job("parent", "/a"))
        .unwrap();
    assert!(matches!(
        store.create_or_get_by_request_id_checked(transfer_job("child", "/a/b")),
        Err(curvine_error::FsError::TransferTargetConflict(_))
    ));
    store
        .acquire_runnable_transfer("worker", 60_000, 2, 1)
        .unwrap()
        .unwrap();
    // Other test threads may also increment these process-wide histograms.
    assert!(count("submit") >= submits + 2);
    assert!(count("acquire") > acquires);
}

#[test]
fn postgres_pending_selection_preserves_order_and_tenant_priority() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let submit = |id: &str, tenant: &str, updated_at, due| {
        let mut job = transfer_job(id, &format!("/{id}"));
        job.tenant = tenant.to_owned();
        job.updated_at = updated_at;
        job.lease_expire_at = due;
        store.create_or_get_by_request_id_checked(job).unwrap();
    };
    let pick = |now| {
        store
            .acquire_runnable_transfer_with_priority(
                "scheduler",
                60_000,
                now,
                16,
                SchedulingPriority::Admission,
            )
            .unwrap()
            .map(|lease| lease.job_id)
    };
    assert_eq!(pick(10), None);
    submit("delayed", "", 1, 50);
    assert_eq!(pick(10), None);
    submit("b", "", 2, 0);
    submit("a", "", 2, 0);
    assert_eq!(pick(10).as_deref(), Some("job-a"));

    // A later, idle tenant precedes b even though b is older.
    submit("new-tenant", "other", 9, 0);
    assert_eq!(pick(10).as_deref(), Some("job-new-tenant"));
    assert_eq!(pick(10).as_deref(), Some("job-b"));
    assert_eq!(pick(49), None);
    assert_eq!(pick(50).as_deref(), Some("job-delayed"));
}

#[test]
fn postgres_pending_acquire_respects_capacity_during_requeue_and_cancel() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let peer = PostgresTransferStore::open(&url).unwrap();
    let pick = |s: &PostgresTransferStore, owner: &str| {
        s.acquire_runnable_transfer_with_priority(
            owner,
            60_000,
            10,
            16,
            SchedulingPriority::Admission,
        )
        .unwrap()
    };
    let submit = |id: &str| {
        store
            .create_or_get_by_request_id_checked(transfer_job(id, &format!("/{id}")))
            .unwrap();
    };
    for i in 0..15 {
        submit(&format!("seed-{i}"));
        pick(&store, "seed").unwrap();
    }
    submit("a");
    submit("b");
    let barrier = std::sync::Barrier::new(2);
    let race = |s: &PostgresTransferStore, owner: &str| {
        barrier.wait();
        pick(s, owner)
    };
    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(|| race(&store, "first"));
        let second = race(&peer, "second");
        (first.join().unwrap(), second)
    });
    assert_ne!(first.is_some(), second.is_some());
    let winner = first.or(second).unwrap();
    assert_eq!(winner.job_id, "job-a");

    // Admission may observe the full queue or the newly released slot.
    let (requeued, next) = std::thread::scope(|scope| {
        let request = scope.spawn(|| {
            barrier.wait();
            store
                .requeue_transfer(TransferRequeueUpdate {
                    job_id: winner.job_id.clone(),
                    run_id: winner.run_id,
                    owner: winner.owner.clone(),
                    lease_epoch: winner.lease_epoch,
                    message: "retry later".into(),
                    next_attempt_at_ms: 50,
                    now_ms: 10,
                })
                .unwrap()
        });
        let next = race(&peer, "next");
        (request.join().unwrap(), next)
    });
    assert!(requeued);
    assert!(!store
        .renew_lease(
            &winner.job_id,
            winner.run_id,
            &winner.owner,
            winner.lease_epoch,
            60_000,
            10,
        )
        .unwrap());
    let next = next.or_else(|| pick(&peer, "next")).unwrap();
    assert_eq!(next.job_id, "job-b");
    std::thread::scope(|scope| {
        let cancel = scope.spawn(|| {
            barrier.wait();
            store.request_cancel(&next.job_id, next.run_id, 10).unwrap()
        });
        assert!(race(&peer, "another-owner").is_none());
        assert!(cancel.join().unwrap());
    });
    assert_eq!(store.count_executing_transfers().unwrap(), 16);
    assert_eq!(
        store.get_transfer(&next.job_id).unwrap().unwrap().state,
        TransferState::Canceling
    );
}

#[test]
fn postgres_concurrent_parent_and_child_only_admit_one_job() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let peer = PostgresTransferStore::open(&url).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let parent = transfer_job("parent", "/a/b/c/d/e/f/g/h");
    let child = transfer_job("child", "/a/b/c/d/e/f/g/h/i/j");
    let submit = |store: &PostgresTransferStore, job| {
        barrier.wait();
        store.create_or_get_by_request_id_checked(job)
    };
    let (a, b) = std::thread::scope(|scope| {
        let first = scope.spawn(|| submit(&store, parent));
        let second = submit(&peer, child);
        (first.join().unwrap(), second)
    });
    let winner = match (a, b) {
        (Ok(job), Err(curvine_error::FsError::TransferTargetConflict(_)))
        | (Err(curvine_error::FsError::TransferTargetConflict(_)), Ok(job)) => job,
        other => panic!("expected one committed job and one path conflict: {other:?}"),
    };
    assert_eq!(store.count_active_transfers().unwrap(), 1);
    // Replay after the losing transaction has rolled back.
    assert_eq!(
        peer.create_or_get_by_request_id_checked(winner.clone())
            .unwrap()
            .job_id,
        winner.job_id
    );
}

#[test]
fn postgres_store_persists_transfer_lifecycle() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL store test");
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let mut job = transfer_job(&suffix, &format!("/postgres-store-test/{suffix}"));
    job.spec_version = u32::MAX;
    job.spec_blob = vec![0, 255, 3];
    let child = transfer_job(
        &format!("{suffix}-child"),
        &format!("{}/child", job.target_path),
    );
    let store = PostgresTransferStore::open(&url).unwrap();

    assert_eq!(
        store
            .create_or_get_by_request_id_checked(job.clone())
            .unwrap()
            .job_id,
        job.job_id
    );
    assert_eq!(
        store
            .create_or_get_by_request_id_checked(job.clone())
            .unwrap()
            .job_id,
        job.job_id
    );
    assert!(store.create_or_get_by_request_id_checked(child).is_err());
    let wildcard = transfer_job(&format!("{suffix}-wildcard"), "/cache/a_b%");
    let unrelated = transfer_job(&format!("{suffix}-unrelated"), "/cache/aXbZ/child");
    let wildcard_child = transfer_job(&format!("{suffix}-wildcard-child"), "/cache/a_b%/child");
    store.create_or_get_by_request_id_checked(wildcard).unwrap();
    store
        .create_or_get_by_request_id_checked(unrelated)
        .unwrap();
    assert!(store
        .create_or_get_by_request_id_checked(wildcard_child)
        .is_err());

    let lease = store
        .acquire_runnable_transfer("postgres-store-test", 60_000, 2, 1)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, job.job_id);
    let mut task = transfer_task(&job);
    task.spec_blob = vec![255, 0, 2];
    task.result_json = r#"{"count":42}"#.into();
    assert!(store
        .append_planned_tasks(TransferPlanBatch {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: vec![task.clone()],
            now_ms: 3,
        })
        .unwrap());
    assert!(store
        .finish_planned_tasks(TransferPlannedTasks {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: Vec::new(),
            total_files: 1,
            total_size: 100,
            skipped_files: 0,
            skipped_size: 0,
            message: "planned".to_string(),
            now_ms: 3,
        })
        .unwrap());
    assert!(store
        .start_task_attempt(TaskAttemptStart {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            task_id: "task-1".to_string(),
            attempt_id: 1,
            worker_id: 7,
            worker_session_id: "session-1".to_string(),
            report_target_json: "{}".to_string(),
            now_ms: 4,
            stale_deadline_at: 100,
        })
        .unwrap());
    assert!(
        store.list_transfer_tasks(&job.job_id, job.run_id).unwrap()[0]
            .result_json
            .is_empty(),
        "a new attempt clears the old result"
    );
    let report = TransferTaskReport {
        job_id: job.job_id.clone(),
        run_id: job.run_id,
        task_id: "task-1".to_string(),
        attempt_id: 1,
        worker_id: 7,
        worker_session_id: "session-1".to_string(),
        state: TransferTaskState::Completed,
        progress: TransferProgress {
            loaded_size: 42,
            total_size: 42,
            update_time: 5,
            message: "completed".to_string(),
            ..Default::default()
        },
        result_inline: Some(vec![0, 255, 42]),
        result_ref: None,
        result_size: Some(3),
        now_ms: 5,
        stale_deadline_at: 100,
    };
    assert!(store.update_task_report(report.clone()).unwrap());
    assert!(store
        .update_task_report(TransferTaskReport {
            now_ms: 6,
            ..report
        })
        .unwrap());

    drop(store);
    // Simulate an older process rewriting just the JSON columns.
    admin_client(&url)
        .unwrap()
        .batch_execute(
            "update transfer_jobs set record_json = (record_json::jsonb - 'spec_version' - 'spec_blob')::text;
             update transfer_tasks set record_json = (record_json::jsonb - 'spec_blob' - 'result_json')::text;",
        )
        .unwrap();
    let reopened = PostgresTransferStore::open(&url).unwrap();
    let stored_job = reopened.get_transfer(&job.job_id).unwrap().unwrap();
    let stored_task = reopened
        .list_transfer_tasks(&job.job_id, job.run_id)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(stored_job.summary.loaded_size, 42);
    assert_eq!(stored_job.spec_version, job.spec_version);
    assert_eq!(stored_job.spec_blob, job.spec_blob);
    assert_eq!(stored_task.spec_blob, task.spec_blob);
    assert_eq!(stored_task.updated_at, 5);
    let (_, _, tasks, _) = TransferService::new(Arc::new(reopened))
        .get_transfer_status(&job.job_id, Some(1), None)
        .unwrap();
    assert_eq!(tasks[0].result_inline, Some(vec![0, 255, 42]));
    assert_eq!(tasks[0].result_size, Some(3));
    assert_eq!(stored_task.state, TransferTaskState::Completed);
    assert_eq!(stored_task.progress.loaded_size, 42);

    let concurrent_target = format!("/postgres-store-concurrent/{suffix}");
    let concurrent_store = Arc::new(PostgresTransferStore::open(&url).unwrap());
    let handles = (0..4)
        .map(|index| {
            let store = concurrent_store.clone();
            let job = transfer_job(&format!("{suffix}-concurrent-{index}"), &concurrent_target);
            std::thread::spawn(move || store.create_or_get_by_request_id_checked(job).is_ok())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap() as usize)
            .sum::<usize>(),
        1
    );
}

/// Walk a run with `list_task_progress_page_after`: every task exactly once,
/// nothing from another run, no result payload, empty after the last cursor.
/// The IDs mix case so a non-"C" collation and byte order disagree; the walk
/// must only rely on the predicate and the ordering using the same collation.
fn verify_progress_page_walk(store: &impl TransferStore, suffix: &str) {
    let job = transfer_job(suffix, &format!("/postgres-store-page/{suffix}"));
    let job = store.create_or_get_by_request_id_checked(job).unwrap();
    let ids = ["task-a", "Task-B", "task-c", "TASK-d", "task-E"];
    let mut tasks = ids
        .into_iter()
        .map(|id| {
            let mut task = transfer_task(&job);
            task.task_id = id.to_string();
            task.result_json = r#"{"count":1}"#.to_string();
            task
        })
        .collect::<Vec<_>>();
    let mut other_run = transfer_task(&job);
    other_run.run_id = job.run_id + 1;
    other_run.task_id = "task-other-run".to_string();
    tasks.push(other_run);
    store.insert_tasks(tasks).unwrap();

    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = store
            .list_task_progress_page_after(&job.job_id, job.run_id, cursor.as_deref(), 2)
            .unwrap();
        let Some(last) = page.last() else { break };
        assert!(page.len() <= 2);
        assert!(page.iter().all(|t| t.result_json.is_empty()));
        cursor = Some(last.task_id.clone());
        seen.extend(page.iter().map(|t| t.task_id.clone()));
        assert!(seen.len() <= ids.len(), "walk repeated rows: {seen:?}");
    }
    let mut sorted = seen.clone();
    sorted.sort();
    let mut expected = ids.map(String::from).to_vec();
    expected.sort();
    assert_eq!(sorted, expected, "walk must cover the run exactly once");

    let rest = store
        .list_task_progress_page_after(&job.job_id, job.run_id, Some(&seen[1]), 10)
        .unwrap();
    assert_eq!(
        rest.iter().map(|t| t.task_id.clone()).collect::<Vec<_>>(),
        seen[2..]
    );
    assert!(store
        .list_task_progress_page_after(&job.job_id, job.run_id, seen.last().map(|s| s.as_str()), 10)
        .unwrap()
        .is_empty());
}

#[test]
fn postgres_progress_page_walk() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL page test");
        return;
    };
    verify_progress_page_walk(&PostgresTransferStore::open(&url).unwrap(), "page-sync");
    verify_progress_page_walk(&AsyncPostgresWorker::open(&url).unwrap(), "page-async");
}

#[tokio::test]
async fn async_postgres_worker_works_inside_tokio() {
    let Some((url, schema)) = tokio::task::spawn_blocking(test_store_url).await.unwrap() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping threaded store test");
        return;
    };
    let store = AsyncPostgresWorker::open(&url).unwrap();
    store.check_available().unwrap();
    assert!(store.list_active_transfers().unwrap().is_empty());
    let job = transfer_job(
        &format!("threaded-{}", uuid::Uuid::new_v4()),
        "/postgres-store-threaded",
    );
    let created = store.create_or_get_by_request_id_checked(job).unwrap();
    assert_eq!(
        store.get_transfer(&created.job_id).unwrap().unwrap().job_id,
        created.job_id
    );
    assert!(store
        .list_task_page(&created.job_id, created.run_id, 0, 16)
        .unwrap()
        .is_empty());
    assert!(store
        .list_task_progress(&created.job_id, created.run_id)
        .unwrap()
        .is_empty());
    assert!(store
        .acquire_runnable_transfer_with_priority(
            "async-postgres-worker-test",
            60_000,
            2,
            1,
            SchedulingPriority::Admission,
        )
        .unwrap()
        .is_some());
    drop(store);
    tokio::task::spawn_blocking(move || drop(schema))
        .await
        .unwrap();
}

#[test]
fn async_worker_serializes_duplicate_submission() {
    let Some((url, schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping async worker concurrency test"
        );
        return;
    };
    let store = std::sync::Arc::new(AsyncPostgresWorker::open(&url).unwrap());
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let target = format!("/postgres-store-async-concurrent/{suffix}");
    let handles = (0..8)
        .map(|index| {
            let store = store.clone();
            let job = transfer_job(&format!("{suffix}-{index}"), &target);
            std::thread::spawn(move || store.create_or_get_by_request_id_checked(job).is_ok())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap() as usize)
            .sum::<usize>(),
        1
    );
    drop(store);
    drop(schema);
}

#[test]
fn async_worker_reconnects_after_backend_termination() {
    let Some((url, schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping reconnect test");
        return;
    };
    let application_name = format!("curvine-reconnect-{}", uuid::Uuid::new_v4());
    let store_url = format!("{url}&application_name={application_name}");
    let store = AsyncPostgresWorker::open(&store_url).unwrap();
    store.check_available().unwrap();
    let mut admin = admin_client(&url).unwrap();
    admin
        .batch_execute(&format!(
            "select pg_terminate_backend(pid)
             from pg_stat_activity
             where datname = current_database()
               and application_name = '{application_name}'
               and pid <> pg_backend_pid()"
        ))
        .unwrap();
    let mut last_error = None;
    for _ in 0..50 {
        match store.check_available() {
            Ok(()) => {
                drop(store);
                drop(schema);
                return;
            }
            Err(err) => {
                last_error = Some(err.to_string());
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }
    }
    panic!("PostgreSQL worker did not reconnect: {last_error:?}");
}

#[test]
fn postgres_batch_load_claim_replay_and_shared_cancel() {
    use curvine_model::TransferCommand;
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let a = PostgresTransferStore::open(&url).unwrap();
    let b = PostgresTransferStore::open(&url).unwrap();
    assert!(!a.configure(false).unwrap());
    assert!(a.configure(true).unwrap());
    assert!(!b.configure(false).unwrap());
    let paths: Vec<_> = (0..3)
        .map(|i| (format!("file:///root/{i}"), format!("/cache/{i}")))
        .collect();
    let admit = |id: &str, files: Vec<(String, String)>| {
        let mut job = transfer_job(id, "/cache");
        job.source_path = "file:///root".into();
        job.command_json = serde_json::to_string(&TransferCommand {
            source_path: job.source_path.clone(),
            target_path: job.target_path.clone(),
            files: files.iter().map(|p| p.0.clone()).collect(),
            ..Default::default()
        })
        .unwrap();
        a.admit(job, files, 2, false).unwrap()
    };
    let parent = admit("manifest", paths.clone());
    assert!(b.configure(false).unwrap());
    let again = admit("manifest", paths.clone());
    assert_eq!(parent.job_id, again.job_id);
    // Materialize the prewarm pages first; a cold-first request naturally
    // creates a different but equally valid set of batch boundaries.
    a.advance(8).unwrap();
    a.advance(8).unwrap();
    let consumer = admit("cold", vec![paths[0].clone()]);
    assert!(a
        .acquire_runnable_transfer("legacy", 1000, 1000, 8)
        .unwrap()
        .is_none());
    for _ in 0..4 {
        a.advance(8).unwrap();
    }
    let barrier = std::sync::Barrier::new(2);
    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            barrier.wait();
            a.claim(60000, 3, 8).unwrap()
        });
        barrier.wait();
        (b.claim(60000, 3, 8).unwrap(), first.join().unwrap())
    });
    let mut sizes = [first.len(), second.len()];
    sizes.sort();
    assert_eq!(sizes, [1, 2]);
    assert!(b.claim(60000, 3, 8).unwrap().is_empty());
    assert_ne!(first[0].id, second[0].id);
    assert!(a.request_cancel(&parent.job_id, 1, 1000).unwrap());
    a.advance(8).unwrap();
    let shared = first
        .iter()
        .chain(&second)
        .find(|f| f.job.target_path == paths[0].1)
        .unwrap();
    assert!(a
        .start_file(
            shared.id,
            shared.attempt,
            123,
            7,
            "worker-session".into(),
            60000
        )
        .unwrap());
    let mut c = admin_client(&url).unwrap();
    c.batch_execute(
        "update transfer_load_batches set ready_at=now(); update transfer_load_files set due=now()",
    )
    .unwrap();
    let takeover = b.claim(60000, 3, 8).unwrap();
    assert_eq!(takeover.len(), 1);
    assert_eq!(takeover[0].id, shared.id);
    let expired = takeover.into_iter().next().unwrap();
    assert_eq!(expired.attempt, shared.attempt);
    b.finish_probe(expired.id, expired.attempt, expired.probe.unwrap(), None)
        .unwrap();
    c.batch_execute("update transfer_load_batches set ready_at=now()")
        .unwrap();
    let next = b.claim(60000, 3, 8).unwrap().pop().unwrap();
    assert_eq!((next.id, next.attempt), (shared.id, shared.attempt + 1));
    assert!(next.probe.is_none());
    let report = TransferTaskReport {
        job_id: shared.job.job_id.clone(),
        run_id: 1,
        task_id: format!("{}_task_0", shared.job.job_id),
        attempt_id: shared.attempt,
        worker_id: 1,
        worker_session_id: "a".into(),
        state: TransferTaskState::Completed,
        progress: TransferProgress {
            loaded_size: 123,
            ..Default::default()
        },
        now_ms: 10,
        stale_deadline_at: 1000,
        result_inline: None,
        result_ref: None,
        result_size: None,
    };
    // The queued RPC accepts a late success after takeover, and replay is idempotent.
    let reporter =
        TransferService::with_report_queue(Arc::new(b), std::time::Duration::from_secs(60), 8, 1)
            .unwrap();
    assert!(reporter
        .report_task(curvine_proto::TransferTaskReportRequest {
            job_id: report.job_id.clone(),
            task_id: report.task_id.clone(),
            run_id: report.run_id,
            attempt_id: report.attempt_id,
            worker_id: report.worker_id,
            worker_session_id: report.worker_session_id.clone(),
            state: curvine_proto::TransferTaskStateProto::TransferTaskCompleted as i32,
            progress: curvine_proto::TransferProgressProto {
                loaded_size: report.progress.loaded_size,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap());
    assert!(a.report(report).unwrap());
    c.batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    a.advance(8).unwrap();
    let result = a.get_transfer(&consumer.job_id).unwrap().unwrap();
    assert_eq!(result.state, TransferState::Completed);
    assert_eq!(
        (result.summary.loaded_files, result.summary.loaded_size),
        (1, 123)
    );
    assert_eq!(
        a.get_transfer(&parent.job_id).unwrap().unwrap().state,
        TransferState::Canceled
    );
    assert_eq!(
        a.list_task_page(&consumer.job_id, 1, 0, 1).unwrap()[0]
            .progress
            .loaded_size,
        123
    );
}

#[test]
fn postgres_batch_load_retries_backpressure_and_freezes_a_canceled_run() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let pg = PostgresTransferStore::open(&url).unwrap();
    pg.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    let expire = |db: &mut postgres::Client| {
        db.batch_execute(
        "update transfer_load_batches set ready_at=now();update transfer_load_files set due=now();update transfer_load_runs set next_check=now()"
    ).unwrap()
    };
    let submit = |id: &str| {
        let (job, paths) = batch_manifest(id, &["a"]);
        pg.admit(job, paths, 1, true).unwrap()
    };
    let cold = submit("cold-first");
    pg.advance(2).unwrap();
    let one = pg.claim(60000, 1, 8).unwrap().pop().unwrap();
    pg.defer(one.id, one.attempt, "queue full".into(), true)
        .unwrap();
    expire(&mut db);
    let retry = pg.claim(60000, 1, 8).unwrap().pop().unwrap();
    assert!(retry.attempt > one.attempt);
    assert!(!pg
        .start_file(one.id, one.attempt, 50, 3, "stale".into(), 60000)
        .unwrap());
    assert!(pg
        .start_file(retry.id, retry.attempt, 50, 3, "live".into(), 60000)
        .unwrap());

    let manifest = submit("prewarm-second");
    pg.advance(2).unwrap();
    db.execute(
        "update transfer_load_files set bytes=12 where id=$1",
        &[&retry.id],
    )
    .unwrap();
    pg.request_cancel(&cold.job_id, 1, 1000).unwrap();
    pg.advance(2).unwrap();
    assert_eq!(
        pg.get_transfer(&cold.job_id).unwrap().unwrap().state,
        TransferState::Canceled
    );
    let accepted = pg
        .complete_files(vec![
            (one.job.job_id.clone(), 50),
            (one.job.job_id.clone(), 99),
            ("missing".into(), 1),
        ])
        .unwrap();
    assert_eq!(
        accepted,
        std::collections::HashSet::from([one.job.job_id.clone()])
    );
    expire(&mut db);
    pg.advance(2).unwrap();
    let done = pg.get_transfer(&manifest.job_id).unwrap().unwrap();
    assert_eq!(
        (done.summary.loaded_size, done.summary.loaded_files),
        (50, 1)
    );
    let canceled = pg.list_transfer_tasks(&cold.job_id, 1).unwrap();
    assert_eq!(canceled[0].state, TransferTaskState::Canceled);
    assert_eq!(canceled[0].progress.loaded_size, 12);
    let (canceled_job, counts) = pg.batch_status(&cold.job_id).unwrap();
    assert_eq!((counts.canceled, counts.completed_size), (1, 0));
    assert_eq!(
        (
            canceled_job.summary.loaded_size,
            canceled_job.summary.total_size
        ),
        (0, 0)
    );

    // A later cache miss represents fresh demand, even for an identical path.
    let later = submit("after-eviction");
    pg.advance(2).unwrap();
    let new = pg.claim(60000, 1, 8).unwrap().pop().unwrap();
    assert_ne!(new.id, one.id);
    pg.start_file(new.id, new.attempt, 50, 3, "live".into(), 60000)
        .unwrap();
    pg.request_cancel(&later.job_id, 1, 1001).unwrap();
    pg.advance(2).unwrap();
    assert_eq!(
        pg.get_transfer(&later.job_id).unwrap().unwrap().state,
        TransferState::Canceling
    );
    expire(&mut db);
    pg.advance(2).unwrap();
    assert_eq!(
        pg.get_transfer(&later.job_id).unwrap().unwrap().state,
        TransferState::Canceled
    );
}

fn batch_manifest(id: &str, names: &[&str]) -> (TransferJobRecord, Vec<(String, String)>) {
    let mut job = transfer_job(id, "/cache");
    job.source_path = "file:///root".into();
    let cmd = curvine_model::TransferCommand {
        source_path: job.source_path.clone(),
        target_path: job.target_path.clone(),
        submitter: job.submitter.clone(),
        client_request_id: job.client_request_id.clone(),
        files: names.iter().map(|n| n.to_string()).collect(),
        ..Default::default()
    };
    job.command_json = serde_json::to_string(&cmd).unwrap();
    let paths = names
        .iter()
        .map(|n| (format!("file:///root/{n}"), format!("/cache/{n}")))
        .collect();
    (job, paths)
}

#[test]
fn postgres_batch_status_pages_all_members_without_reading_the_manifest() {
    use std::collections::HashSet;
    use std::sync::Arc;

    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = Arc::new(PostgresTransferStore::open(&url).unwrap());
    let service = TransferService::new(store.clone());
    let missing = "batch-run-does-not-exist";
    assert_eq!(
        service
            .get_transfer_status(missing, None, None)
            .unwrap_err()
            .to_string(),
        service.get_transfer(missing).unwrap_err().to_string()
    );
    store.configure(true).unwrap();
    let names: Vec<_> = (0..300).map(|i| format!("f{i:03}")).collect();
    let (input, paths) = batch_manifest(
        "paged",
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    let targets: HashSet<_> = paths.iter().map(|(_, dst)| dst.clone()).collect();
    let job = store.admit(input.clone(), paths, 128, false).unwrap();
    assert_eq!(
        store.batch_status(&job.job_id).unwrap().1,
        Default::default()
    );
    for _ in 0..3 {
        assert!(store.advance(1).unwrap());
    }
    let mut claimed = HashSet::new();
    let mut keys = HashSet::new();
    for _ in 0..3 {
        let files = store.claim(60000, 2, 128).unwrap();
        assert!(!files.is_empty());
        let reports = files
            .into_iter()
            .map(|file| {
                assert!(claimed.insert(file.job.target_path));
                assert!(keys.insert(file.job.job_id.clone()));
                (file.job.job_id, 4)
            })
            .collect::<Vec<_>>();
        let accepted = store.complete_files(reports.clone()).unwrap();
        assert_eq!(accepted.len(), reports.len());
        assert_eq!(store.complete_files(reports).unwrap(), accepted);
    }
    assert_eq!(claimed, targets);
    assert!(store.claim(60000, 2, 128).unwrap().is_empty());
    let mut db = admin_client(&url).unwrap();
    db.batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    store.advance(1).unwrap();

    // Drain/read also works with new admissions disabled.
    assert!(store.configure(false).unwrap());
    let (meta, counts, empty, token) = service
        .get_transfer_status(&job.job_id, None, None)
        .unwrap();
    assert!(meta.command_json.is_empty() && meta.spec_blob.is_empty());
    assert_eq!(meta.state, TransferState::Completed);
    assert_eq!(
        (
            meta.summary.loaded_files,
            counts.completed,
            counts.completed_size
        ),
        (300, 300, 1200)
    );
    assert!(empty.is_empty() && token.is_none());
    let mut seen = HashSet::new();
    let mut cursor = None;
    for page in 1..=15 {
        let (_, current, tasks, next) = service
            .get_transfer_status(&job.job_id, Some(20), cursor)
            .unwrap();
        assert_eq!(current, counts);
        assert_eq!(tasks.len(), 20);
        for task in tasks {
            assert!(seen.insert(task.target_path));
        }
        assert_eq!(next, (page < 15).then(|| (page * 20).to_string()));
        cursor = next;
    }
    assert_eq!(seen, targets);

    // The first page must not decode any later task. A bad worker ID on the
    // final row detects an accidental full list_task_progress read.
    db.execute("update transfer_load_files set worker_id=-1 where id=(select max(file_id) from transfer_load_members where job_id=$1)", &[&job.job_id]).unwrap();
    assert_eq!(
        service
            .get_transfer_status(&job.job_id, Some(20), None)
            .unwrap()
            .2
            .len(),
        20
    );
    assert!(service
        .get_transfer_status(&job.job_id, Some(20), Some("280".into()))
        .is_err());

    // Older writers embedded the manifest in record_json. Both display paths
    // must remain bounded while the replay path still reads the exact command.
    db.execute("update transfer_jobs set record_json=jsonb_set(record_json::jsonb,'{command_json}',to_jsonb($2::text))::text, spec_version=0, spec_blob='' where job_id=$1",
        &[&job.job_id, &input.command_json]).unwrap();
    assert!(store
        .batch_status(&job.job_id)
        .unwrap()
        .0
        .command_json
        .is_empty());
    let list = store
        .list_transfers(curvine_model::TransferListFilter {
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(list.len(), 1);
    assert!(list[0].command_json.is_empty() && list[0].spec_blob.is_empty());
    assert_eq!(
        service.get_transfer(&job.job_id).unwrap().command_json,
        input.command_json
    );
}

#[test]
fn postgres_batch_summary_rpc_reads_only_job_metadata() {
    use curvine_data_transfer::transfer::{progress_to_proto, TransferHandler};
    use curvine_fs_api::RpcCode;
    use curvine_proto::{GetTransferStatusRequest, GetTransferStatusResponse};
    use curvine_rpc::{handler::MessageHandler, message::Builder};

    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = Arc::new(AsyncPostgresWorker::open(&url).unwrap());
    store.configure(true).unwrap();
    let (input, paths) = batch_manifest("summary-rpc", &["a"]);
    let job = store.admit(input, paths, 1, false).unwrap();
    store.advance(1).unwrap();
    let file = store.claim(60000, 1, 1).unwrap().pop().unwrap();
    store.complete_files(vec![(file.job.job_id, 64)]).unwrap();
    let mut db = admin_client(&url).unwrap();
    db.batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    store.advance(1).unwrap();
    let expected = store.get_transfer(&job.job_id).unwrap().unwrap();
    assert_eq!(expected.summary.loaded_size, 64);

    // In this private schema, make full-command decoding and task aggregation
    // independently fail. A summary-only RPC needs neither dependency.
    db.execute(
        "update transfer_jobs set spec_blob=$2 where job_id=$1",
        &[&job.job_id, &vec![0xff_u8]],
    )
    .unwrap();
    db.batch_execute("alter table transfer_load_members rename to hidden_members")
        .unwrap();

    let handler = TransferHandler::new(TransferService::new(store));
    let msg = Builder::new()
        .code(RpcCode::GetTransferStatus)
        .proto_header(GetTransferStatusRequest {
            job_id: job.job_id.clone(),
            include_tasks: Some(false),
            ..Default::default()
        })
        .build();
    let response: GetTransferStatusResponse = handler.handle(&msg).unwrap().parse_header().unwrap();
    assert_eq!(response.job_id, job.job_id);
    assert_eq!(response.run_id, expected.run_id);
    assert_eq!(response.state, expected.state as i32);
    assert_eq!(response.progress, progress_to_proto(expected.summary));
    assert!(response.tasks.is_empty());
    assert!(response.task_summary.is_none());
    assert!(response.next_page_token.is_none());
}

#[test]
fn postgres_batch_progress_counts_completed_bytes_and_only_known_totals() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    let mib = 1024 * 1024;
    for size_known in [true, false] {
        let (input, paths) = batch_manifest(
            &format!("partial-{size_known}"),
            &["a", "b", "c", "empty", "skip"],
        );
        let job = store.admit(input, paths, 5, false).unwrap();
        store.advance(1).unwrap();
        let mut files = store.claim(60000, 1, 5).unwrap();
        files.sort_by(|a, b| a.job.target_path.cmp(&b.job.target_path));
        let [a, b, c, empty, skip] = files.as_slice() else {
            panic!("expected five files")
        };
        store
            .complete_files(vec![(a.job.job_id.clone(), 4 * mib)])
            .unwrap();
        db.execute(
            "update transfer_load_runs set next_check=now() where job_id=$1",
            &[&job.job_id],
        )
        .unwrap();
        store.advance(1).unwrap();
        let (running, counts) = store.batch_status(&job.job_id).unwrap();
        assert_eq!(
            (running.summary.loaded_size, running.summary.total_size),
            (4 * mib, 0)
        );
        assert_eq!((counts.completed, counts.running), (1, 4));
        if size_known {
            assert!(store
                .start_file(b.id, b.attempt, 10 * mib, 1, "live".into(), 60000)
                .unwrap());
            let progress = TransferTaskReport {
                job_id: b.job.job_id.clone(),
                run_id: 1,
                task_id: format!("{}_task_0", b.job.job_id),
                attempt_id: b.attempt,
                worker_id: 1,
                worker_session_id: "live".into(),
                state: TransferTaskState::Running,
                progress: TransferProgress {
                    loaded_size: 8 * mib,
                    ..Default::default()
                },
                now_ms: 1,
                stale_deadline_at: 60001,
                result_inline: None,
                result_ref: None,
                result_size: None,
            };
            let invalid = TransferTaskReport {
                run_id: 2,
                ..progress.clone()
            };
            assert_eq!(
                outcomes(store.update_task_reports(vec![invalid, progress])),
                [Ok(false), Ok(true)]
            );
        }
        store
            .defer(b.id, b.attempt, "source error".into(), false)
            .unwrap();
        store
            .complete_files(vec![
                (c.job.job_id.clone(), 6 * mib),
                (empty.job.job_id.clone(), 0),
            ])
            .unwrap();
        store.skipped(skip.id, skip.attempt, 2 * mib).unwrap();
        db.execute(
            "update transfer_load_files set due=now() where id=$1",
            &[&b.id],
        )
        .unwrap();
        db.execute("update transfer_load_batches set ready_at=now() where id=(select batch_id from transfer_load_files where id=$1)", &[&b.id])
            .unwrap();
        assert!(store.claim(60000, 1, 5).unwrap().is_empty());
        db.execute(
            "update transfer_load_runs set next_check=now() where job_id=$1",
            &[&job.job_id],
        )
        .unwrap();
        store.advance(1).unwrap();
        let (done, counts) = store.batch_status(&job.job_id).unwrap();
        assert_eq!(done.state, TransferState::PartialSuccess);
        assert_eq!(
            (done.summary.loaded_files, done.summary.loaded_size),
            (3, 10 * mib)
        );
        assert_eq!(
            (done.summary.skipped_files, done.summary.skipped_size),
            (1, 2 * mib)
        );
        assert_eq!(
            done.summary.total_size,
            if size_known { 20 * mib } else { 0 }
        );
        let tasks = store.list_task_page(&job.job_id, 1, 0, 5).unwrap();
        assert_eq!(
            counts,
            curvine_model::summarize_transfer_tasks(&tasks, 0).counts
        );
        let failed = tasks
            .iter()
            .find(|t| t.state == TransferTaskState::Failed)
            .unwrap();
        assert_eq!(
            failed.progress.loaded_size,
            if size_known { 8 * mib } else { 0 }
        );
    }
}

#[test]
fn postgres_batch_preparation_lease_fences_expiry_and_takeover() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let a = PostgresTransferStore::open(&url).unwrap();
    let b = PostgresTransferStore::open(&url).unwrap();
    a.configure(true).unwrap();
    let (job, paths) = batch_manifest("lease", &["a", "b"]);
    a.admit(job, paths, 2, false).unwrap();
    assert!(a.advance(1).unwrap());
    let first = a.claim(60000, 2, 1).unwrap().pop().unwrap();
    let mut db = admin_client(&url).unwrap();
    let due = |db: &mut postgres::Client| -> i64 {
        db.query_one(
            "select (extract(epoch from due)*1000000)::bigint from transfer_load_files where id=$1",
            &[&first.id],
        )
        .unwrap()
        .get(0)
    };
    let original_due = due(&mut db);
    assert!(a
        .renew_preparation(first.id, first.attempt, 120000)
        .unwrap());
    assert!(due(&mut db) > original_due);
    let sibling = b.claim(240000, 2, 2).unwrap().pop().unwrap();
    assert_ne!(sibling.id, first.id);
    assert_eq!(sibling.attempt, 1);
    // The sibling's longer lease must not postpone recovery of the first file.
    assert!(db.query_one("select b.ready_at=f.due from transfer_load_files f join transfer_load_batches b on b.id=f.batch_id where f.id=$1",
        &[&first.id]).unwrap().get::<_, bool>(0));
    assert!(b.claim(60000, 2, 1).unwrap().is_empty());
    db.execute(
        "update transfer_load_files set due=now() where id=$1",
        &[&first.id],
    )
    .unwrap();
    db.batch_execute("update transfer_load_batches set ready_at=now()")
        .unwrap();
    assert!(!a.renew_preparation(first.id, first.attempt, 60000).unwrap());
    assert!(!a
        .start_file(first.id, first.attempt, 4, 1, "old".into(), 60000)
        .unwrap());
    a.skipped(first.id, first.attempt, 4).unwrap();
    let replacement = b.claim(60000, 2, 1).unwrap().pop().unwrap();
    assert_eq!(replacement.id, first.id);
    assert_eq!(replacement.attempt, first.attempt + 1);
    assert!(!a.renew_preparation(first.id, first.attempt, 60000).unwrap());
    a.skipped(first.id, first.attempt, 4).unwrap();
    assert!(b
        .start_file(first.id, replacement.attempt, 4, 2, "new".into(), 60000)
        .unwrap());
}

#[test]
fn postgres_batch_queued_attempt_survives_expiry_at_retry_limit() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let a = PostgresTransferStore::open(&url).unwrap();
    let b = PostgresTransferStore::open(&url).unwrap();
    a.configure(true).unwrap();
    let (job, paths) = batch_manifest("queued", &["a"]);
    let job = a.admit(job, paths, 1, false).unwrap();
    a.advance(1).unwrap();
    let file = a.claim(60000, 1, 1).unwrap().pop().unwrap();
    assert!(a
        .start_file(file.id, file.attempt, 10, 7, "session".into(), 60000)
        .unwrap());
    let mut db = admin_client(&url).unwrap();
    let expired = |db: &mut postgres::Client| {
        db.batch_execute("update transfer_load_files set due=now()-interval '1 minute'; update transfer_load_batches set ready_at=now()").unwrap();
        let claimed = b
            .claim(60000, 1, 1)
            .unwrap()
            .pop()
            .expect("an expired dispatched attempt must be probed even at its retry limit");
        assert_eq!(claimed.attempt, file.attempt);
        let probe = claimed.probe.unwrap();
        assert_eq!((probe.worker_id, probe.session.as_str()), (7, "session"));
        probe
    };
    // Queued with zero bytes across two lease periods. A delayed negative
    // answer from the same probe cannot supersede a newer renewal.
    for _ in 0..2 {
        let probe = expired(&mut db);
        let running = curvine_proto::QueryTransferTaskResponse {
            found: true,
            state: curvine_proto::TransferTaskStateProto::TransferTaskRunning as i32,
            ..Default::default()
        };
        probe
            .clone()
            .reconcile(&file, &b, Ok(Some(running)), 60000, 120000)
            .unwrap();
        probe.reconcile(&file, &a, Ok(None), 60000, 120000).unwrap();
        let row = db
            .query_one(
                "select state, tries, dispatch_seq, bytes, due>now() from transfer_load_files",
                &[],
            )
            .unwrap();
        assert_eq!(
            (
                row.get::<_, i32>(0),
                row.get::<_, i64>(1),
                row.get::<_, i64>(2),
                row.get::<_, i64>(3),
                row.get::<_, bool>(4)
            ),
            (2, 1, 1, 0, true)
        );
    }
    let late = expired(&mut db);
    a.complete_files(vec![(file.job.job_id.clone(), 10)])
        .unwrap();
    b.finish_probe(file.id, file.attempt, late, None).unwrap();
    db.batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    b.advance(1).unwrap();
    let done = b.get_transfer(&job.job_id).unwrap().unwrap();
    assert_eq!(
        (
            done.state,
            done.summary.loaded_files,
            done.summary.loaded_size
        ),
        (TransferState::Completed, 1, 10)
    );
}

#[test]
fn postgres_batch_cancel_wins_over_in_flight_probe() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let (job, paths) = batch_manifest("cancel-probe", &["f"]);
    let job = store.admit(job, paths, 1, false).unwrap();
    store.advance(1).unwrap();
    let file = store.claim(60000, 1, 1).unwrap().pop().unwrap();
    store
        .start_file(file.id, file.attempt, 1, 7, "session".into(), 60000)
        .unwrap();
    let mut db = admin_client(&url).unwrap();
    db.batch_execute(
        "update transfer_load_files set due=now(); update transfer_load_batches set ready_at=now()",
    )
    .unwrap();
    let probe = store
        .claim(60000, 1, 1)
        .unwrap()
        .pop()
        .unwrap()
        .probe
        .unwrap();
    store.request_cancel(&job.job_id, 1, 1000).unwrap();
    store
        .finish_probe(file.id, file.attempt, probe, Some(60000))
        .unwrap();
    store.advance(1).unwrap();
    assert_eq!(
        store.get_transfer(&job.job_id).unwrap().unwrap().state,
        TransferState::Canceled
    );
}

#[test]
fn postgres_batch_lost_submit_reply_preserves_worker_progress() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let a = PostgresTransferStore::open(&url).unwrap();
    let b = PostgresTransferStore::open(&url).unwrap();
    a.configure(true).unwrap();
    let (job, paths) = batch_manifest("lost-reply", &["a"]);
    let job = a.admit(job, paths, 1, true).unwrap();
    a.advance(1).unwrap();
    let file = a.claim(60000, 1, 1).unwrap().pop().unwrap();
    assert!(a
        .start_file(file.id, file.attempt, 4, 7, "worker".into(), 60000)
        .unwrap());
    // The worker accepted the request. Only the RPC response was lost.
    file.finish_submission(&a, Err(curvine_error::FsError::common("connection reset")))
        .unwrap();
    let (observer, paths) = batch_manifest("joined", &["a"]);
    b.admit(observer, paths, 1, false).unwrap();
    assert!(b.advance(2).unwrap());
    assert!(
        b.claim(60000, 1, 1).unwrap().is_empty(),
        "joining an active file is progress without new dispatch"
    );
    let mut report = TransferTaskReport {
        job_id: file.job.job_id.clone(),
        task_id: format!("{}_task_0", file.job.job_id),
        run_id: 1,
        attempt_id: file.attempt,
        worker_id: 7,
        worker_session_id: "worker".into(),
        state: TransferTaskState::Running,
        progress: TransferProgress {
            loaded_size: 2,
            ..Default::default()
        },
        now_ms: 10,
        stale_deadline_at: 120010,
        result_inline: None,
        result_ref: None,
        result_size: None,
    };
    assert!(b.report(report.clone()).unwrap());
    let mut db = admin_client(&url).unwrap();
    let row = db
        .query_one(
            "select state,tries,dispatch_seq,bytes from transfer_load_files where id=$1",
            &[&file.id],
        )
        .unwrap();
    assert_eq!(
        (
            row.get::<_, i32>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2),
            row.get::<_, i64>(3)
        ),
        (2, 1, 1, 2)
    );
    assert!(b.claim(60000, 1, 1).unwrap().is_empty());
    report.state = TransferTaskState::Completed;
    report.progress.loaded_size = 4;
    assert!(a.report(report).unwrap());
    db.batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    assert!(b.advance(2).unwrap());
    assert!(b.advance(2).unwrap());
    assert_eq!(
        b.get_transfer(&job.job_id).unwrap().unwrap().state,
        TransferState::Completed
    );
    assert!(!b.advance(1).unwrap());
}

#[test]
fn postgres_batch_manifest_survives_page_consumption_restart_and_retry() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let a = PostgresTransferStore::open(&url).unwrap();
    a.configure(true).unwrap();
    let (input, paths) = batch_manifest("replay", &["b", "a"]);
    let job = a.admit(input.clone(), paths.clone(), 1, false).unwrap();
    assert!(a.advance(1).unwrap());
    assert!(a.advance(1).unwrap());
    let mut db = admin_client(&url).unwrap();
    assert_eq!(
        db.query_one("select count(*) from transfer_load_pages", &[])
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    drop(a);
    let b = PostgresTransferStore::open(&url).unwrap();
    assert!(b.configure(false).unwrap());
    assert_eq!(
        b.admit(input.clone(), paths, 1, false).unwrap().job_id,
        job.job_id
    );
    let (changed, paths) = batch_manifest("replay", &["a", "b"]);
    assert!(b.admit(changed, paths, 1, false).is_err());
    for _ in 0..2 {
        let file = b.claim(60000, 2, 1).unwrap().pop().unwrap();
        b.complete_files(vec![(file.job.job_id, 4)]).unwrap();
        db.batch_execute("update transfer_load_runs set next_check=now()")
            .unwrap();
        assert!(b.advance(1).unwrap());
    }
    let row = db.query_one("select record_json::json->>'command_json',spec_blob from transfer_jobs where job_id=$1", &[&job.job_id]).unwrap();
    assert_eq!(row.get::<_, String>(0), "");
    assert_eq!(row.get::<_, Vec<u8>>(1), input.command_json.as_bytes());
    // A replay through the currently disabled admission path must still see the exact command.
    assert_eq!(
        b.create_or_get_by_request_id_checked(input.clone())
            .unwrap()
            .job_id,
        job.job_id
    );
    let svc = TransferService::new(Arc::new(b));
    assert_eq!(
        svc.get_transfer(&job.job_id).unwrap().command_json,
        input.command_json
    );
    let retry = svc.retry_transfer(&job.job_id).unwrap();
    let cmd: curvine_model::TransferCommand = serde_json::from_str(&retry.command_json).unwrap();
    assert_eq!(cmd.files, ["b", "a"]);
    assert_ne!(retry.client_request_id, job.client_request_id);
    // Rows admitted by the previous version embedded the command in record_json.
    db.execute("update transfer_jobs set record_json=jsonb_set(record_json::jsonb,'{command_json}',to_jsonb($2::text))::text, spec_version=0, spec_blob='' where job_id=$1",
        &[&job.job_id, &input.command_json]).unwrap();
    assert_eq!(
        svc.get_transfer(&job.job_id).unwrap().command_json,
        input.command_json
    );
}

#[test]
fn postgres_batch_cancel_retries_until_terminal_or_expiry() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    for explicit_ack in [true, false] {
        let key = format!("lease-{explicit_ack}");
        let (input, paths) = batch_manifest(&key, &["a"]);
        let job = store.admit(input, paths, 1, false).unwrap();
        store.advance(2).unwrap();
        let file = store.claim(60000, 2, 1).unwrap().pop().unwrap();
        let id = file.job.job_id;
        assert!(store
            .start_file(file.id, file.attempt, 64, 7, "session".into(), 60000)
            .unwrap());
        store.request_cancel(&job.job_id, 1, 1000).unwrap();
        store.advance(2).unwrap();
        // A compatible replacement arriving after cancellation has been fenced
        // must wait for a fresh identity, even if the original Submit is late.
        if explicit_ack {
            let (replacement, paths) = batch_manifest("while-canceling", &["a"]);
            store.admit(replacement, paths, 1, false).unwrap();
            store.advance(2).unwrap();
            assert_eq!(
                db.query_one("select count(*) from transfer_load_pages", &[])
                    .unwrap()
                    .get::<_, i64>(0),
                1
            );
        }
        let cmd = vec![(id.clone(), 7, "session".to_owned())];
        assert_eq!(store.claim_cancellations(8).unwrap(), cmd);
        assert!(store.claim_cancellations(8).unwrap().is_empty());

        // The first cancel could arrive before Submit, or its reply could be lost.
        let restarted = PostgresTransferStore::open(&url).unwrap();
        assert!(restarted.configure(false).unwrap());
        db.execute(
            "update transfer_load_files set cancel_retry=now() where id=$1",
            &[&file.id],
        )
        .unwrap();
        assert_eq!(restarted.claim_cancellations(8).unwrap(), cmd);
        let report = TransferTaskReport {
            job_id: id.clone(),
            task_id: format!("{id}_task_0"),
            run_id: 1,
            attempt_id: file.attempt,
            worker_id: 7,
            worker_session_id: "session".into(),
            state: TransferTaskState::Running,
            progress: TransferProgress::default(),
            now_ms: 1,
            stale_deadline_at: 990001,
            result_inline: None,
            result_ref: None,
            result_size: None,
        };
        let deadline = |db: &mut postgres::Client| {
            db.query_one(
                "select due::text from transfer_load_files where id=$1",
                &[&file.id],
            )
            .unwrap()
            .get::<_, String>(0)
        };
        let original = deadline(&mut db);
        assert!(restarted.report(report.clone()).unwrap());
        assert_eq!(deadline(&mut db), original);
        if explicit_ack {
            assert!(restarted
                .report(TransferTaskReport {
                    state: TransferTaskState::Canceled,
                    ..report
                })
                .unwrap());
        } else {
            db.execute(
                "update transfer_load_files set due=now() where id=$1",
                &[&file.id],
            )
            .unwrap();
        }
        db.execute(
            "update transfer_load_runs set next_check=now() where job_id=$1",
            &[&job.job_id],
        )
        .unwrap();
        restarted.advance(2).unwrap();
        assert_eq!(
            restarted.get_transfer(&job.job_id).unwrap().unwrap().state,
            TransferState::Canceled
        );
        assert!(restarted.complete_files(vec![(id, 64)]).unwrap().is_empty());
        assert!(restarted.claim_cancellations(8).unwrap().is_empty());
        if explicit_ack {
            db.batch_execute("update transfer_load_pages set priority_at=now()")
                .unwrap();
            restarted.advance(2).unwrap();
            let replacement = restarted.claim(60000, 2, 1).unwrap().pop().unwrap();
            assert_ne!(replacement.id, file.id);
            restarted
                .complete_files(vec![(replacement.job.job_id, 64)])
                .unwrap();
        }
    }
}

#[test]
fn postgres_batch_cancel_drains_queued_targets_before_replacement() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let names: Vec<_> = (0..300).map(|n| n.to_string()).collect();
    let refs: Vec<_> = names.iter().map(String::as_str).collect();
    let (input, paths) = batch_manifest("large", &refs);
    let job = store.admit(input, paths, 128, false).unwrap();
    for _ in 0..3 {
        store.advance(2).unwrap();
    }
    store.request_cancel(&job.job_id, 1, 1000).unwrap();
    store.advance(2).unwrap();
    assert_eq!(
        store.get_transfer(&job.job_id).unwrap().unwrap().state,
        TransferState::Canceling
    );
    store.advance(2).unwrap();
    assert_eq!(
        store.get_transfer(&job.job_id).unwrap().unwrap().state,
        TransferState::Canceled
    );
    let (mut input, paths) = batch_manifest("replacement", &["299"]);
    let mut command: curvine_model::TransferCommand =
        serde_json::from_str(&input.command_json).unwrap();
    command.options.insert("overwrite".into(), "false".into());
    input.command_json = serde_json::to_string(&command).unwrap();
    store.admit(input, paths, 1, false).unwrap();
    store.advance(2).unwrap();
    let f = store.claim(60000, 2, 1).unwrap().pop().unwrap();
    assert_eq!(f.job.target_path, "/cache/299");
}

#[test]
fn postgres_batch_idle_summaries_only_wake_on_visible_progress() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    for key in ["one", "two"] {
        let (input, paths) = batch_manifest(key, &["a"]);
        store.admit(input, paths, 1, false).unwrap();
        store.advance(2).unwrap();
    }
    let parked = |db: &mut postgres::Client| {
        db.query_one(
            "select count(*) from transfer_load_runs where next_check='infinity'",
            &[],
        )
        .unwrap()
        .get::<_, i64>(0)
    };
    assert_eq!(parked(&mut db), 2);
    let file = store.claim(60000, 2, 1).unwrap().pop().unwrap();
    assert!(store
        .renew_preparation(file.id, file.attempt, 60000)
        .unwrap());
    assert_eq!(parked(&mut db), 2);
    store.complete_files(vec![(file.job.job_id, 64)]).unwrap();
    assert_eq!(parked(&mut db), 0);
    assert!(db
        .query_one(
            "select bool_and(ready_at='infinity') from transfer_load_batches",
            &[]
        )
        .unwrap()
        .get::<_, bool>(0));
    assert!(store.claim(60000, 2, 1).unwrap().is_empty());

    for skipped in [true, false] {
        let (job, paths) = batch_manifest(&format!("retire-{skipped}"), &["b"]);
        store.admit(job, paths, 1, false).unwrap();
        store.advance(8).unwrap();
        let f = store.claim(60000, 1, 1).unwrap().pop().unwrap();
        if skipped {
            store.skipped(f.id, f.attempt, 64).unwrap();
        } else {
            store.defer(f.id, f.attempt, "retry".into(), false).unwrap();
            assert!(db
                .query_one(
                    "select ready_at<'infinity' from transfer_load_batches b
                join transfer_load_files f on f.batch_id=b.id where f.id=$1",
                    &[&f.id]
                )
                .unwrap()
                .get::<_, bool>(0));
            db.execute(
                "update transfer_load_files set due=now() where id=$1",
                &[&f.id],
            )
            .unwrap();
            db.execute("update transfer_load_batches set ready_at=now() where id=(select batch_id from transfer_load_files where id=$1)", &[&f.id]).unwrap();
            assert!(store.claim(60000, 1, 1).unwrap().is_empty());
        }
        assert!(db
            .query_one(
                "select bool_and(ready_at='infinity') from transfer_load_batches",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0));
    }
}

#[test]
fn postgres_batch_cancel_and_concurrent_completion_share_one_task_view() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let (store, store_app) = named_store(&url);
    store.configure(true).unwrap();
    let (input, paths) = batch_manifest("cancel", &["a"]);
    let job = store.admit(input, paths, 1, false).unwrap();
    store.advance(2).unwrap();
    let (input, paths) = batch_manifest("keep", &["a"]);
    let keep = store.admit(input, paths, 1, false).unwrap();
    store.advance(2).unwrap();
    let file = store.claim(60000, 2, 1).unwrap().pop().unwrap();
    store.request_cancel(&job.job_id, 1, 1000).unwrap();

    let mut db = admin_client(&url).unwrap();
    let reporter = PostgresTransferStore::open(&url).unwrap();
    let mut fence = db.transaction().unwrap();
    fence
        .batch_execute("set local idle_in_transaction_session_timeout='20s'")
        .unwrap();
    fence
        .query_one(
            "select file_id from transfer_load_members where job_id=$1 for update",
            &[&job.job_id],
        )
        .unwrap();
    let holder: i32 = fence
        .query_one("select pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    std::thread::scope(|s| {
        let cancel = s.spawn(|| store.advance(2));
        let mut observer = admin_client(&url).unwrap();
        wait_for_blocked_client(&mut observer, holder, &store_app);
        reporter
            .complete_files(vec![(file.job.job_id, 64)])
            .unwrap();
        fence.commit().unwrap();
        cancel.join().unwrap().unwrap();
    });
    let summary = store.get_transfer(&job.job_id).unwrap().unwrap();
    let task = store
        .list_task_page(&job.job_id, 1, 0, 1)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(summary.state, TransferState::Canceled);
    assert_eq!(summary.summary.loaded_size, task.progress.loaded_size);
    assert_eq!(
        summary.summary.loaded_files,
        u64::from(task.state == TransferTaskState::Completed)
    );
    assert_eq!(
        store.list_task_page(&keep.job_id, 1, 0, 1).unwrap()[0].state,
        TransferTaskState::Completed
    );
    assert!(store.claim_cancellations(8).unwrap().is_empty());
}

#[test]
fn postgres_batch_upgrades_existing_store_while_draining() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let mut db = admin_client(&url).unwrap();
    db.batch_execute(include_str!("../src/transfer/postgres_batch_load.sql"))
        .unwrap();
    db.execute(
        "insert into transfer_load_batches(template) values('{}')",
        &[],
    )
    .unwrap();
    assert!(store.configure(false).unwrap());
    assert!(store.configure(false).unwrap());
    assert!(db
        .query_one("select ready_at='infinity' from transfer_load_batches", &[])
        .unwrap()
        .get::<_, bool>(0));
    assert!(store.claim_cancellations(1).unwrap().is_empty());
}

fn wait_for_blocked_client(observer: &mut postgres::Client, holder: i32, blocked_app: &str) -> i32 {
    let start = std::time::Instant::now();
    loop {
        if let Some(row) = observer
            .query_opt(
                "select pid from pg_stat_activity \
                 where application_name = $2 and $1 = any(pg_blocking_pids(pid)) \
                 limit 1",
                &[&holder, &blocked_app],
            )
            .unwrap()
        {
            return row.get(0);
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "expected blocked PostgreSQL connection '{blocked_app}' waiting on pid {holder}"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn wait_for_blocked_client_ignores_unrelated_blocked_backends() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let mut observer = admin_client(&url).unwrap();
    observer
        .batch_execute(
            "create table blocked_client_barrier(id int primary key);
             insert into blocked_client_barrier values(1), (2);",
        )
        .unwrap();
    let mut fence_db = admin_client(&url).unwrap();
    let mut fence = fence_db.transaction().unwrap();
    fence
        .batch_execute("set local idle_in_transaction_session_timeout='20s'")
        .unwrap();
    let rows = fence
        .query(
            "select pg_backend_pid() from blocked_client_barrier order by id for update",
            &[],
        )
        .unwrap();
    let holder: i32 = rows[0].get(0);

    let decoy_app = format!("curvine-decoy-{}", uuid::Uuid::new_v4().simple());
    let target_app = format!("curvine-target-{}", uuid::Uuid::new_v4().simple());
    let mut decoy_db = admin_client(&format!("{url}&application_name={decoy_app}")).unwrap();
    let mut target_db = admin_client(&format!("{url}&application_name={target_app}")).unwrap();

    std::thread::scope(|s| {
        let decoy = s.spawn(move || {
            decoy_db
                .query_one(
                    "select id from blocked_client_barrier where id = 1 for update",
                    &[],
                )
                .unwrap();
        });
        let decoy_pid = wait_for_blocked_client(&mut observer, holder, &decoy_app);

        let target = s.spawn(move || {
            target_db
                .query_one(
                    "select id from blocked_client_barrier where id = 2 for update",
                    &[],
                )
                .unwrap();
        });
        let target_pid = wait_for_blocked_client(&mut observer, holder, &target_app);
        assert_ne!(
            target_pid, decoy_pid,
            "wait_for_blocked_client must not match an unrelated blocked backend"
        );
        let matched_app: String = observer
            .query_one(
                "select application_name from pg_stat_activity where pid = $1",
                &[&target_pid],
            )
            .unwrap()
            .get(0);
        assert_eq!(matched_app, target_app);

        fence.commit().unwrap();
        decoy.join().unwrap();
        target.join().unwrap();
    });
}

#[test]
fn postgres_batch_report_during_summary_parking_wakes_the_run() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let (store, store_app) = named_store(&url);
    let (reporter, reporter_app) = named_store(&url);
    store.configure(true).unwrap();
    let (input, paths) = batch_manifest("wake", &["a"]);
    let job = store.admit(input, paths, 1, false).unwrap();
    store.advance(1).unwrap();
    let file = store.claim(60000, 2, 1).unwrap().pop().unwrap();
    let mut observer = admin_client(&url).unwrap();
    observer
        .batch_execute(
            "
        create table park_barrier(id int primary key);
        insert into park_barrier values(1);
        create function pause_park() returns trigger language plpgsql as $$
        begin perform id from park_barrier for update; return new; end $$;
        create trigger pause_park after update on transfer_load_runs for each row
        when (new.next_check='infinity') execute function pause_park();
        update transfer_load_runs set next_check=now()",
        )
        .unwrap();
    let mut fence_db = admin_client(&url).unwrap();
    let mut fence = fence_db.transaction().unwrap();
    fence
        .batch_execute("set local idle_in_transaction_session_timeout='20s'")
        .unwrap();
    let holder: i32 = fence
        .query_one("select pg_backend_pid() from park_barrier for update", &[])
        .unwrap()
        .get(0);
    std::thread::scope(|s| {
        let refresh = s.spawn(|| store.advance(1));
        let refreshing_pid = wait_for_blocked_client(&mut observer, holder, &store_app);
        let report = s.spawn(|| reporter.complete_files(vec![(file.job.job_id, 64)]));
        wait_for_blocked_client(&mut observer, refreshing_pid, &reporter_app);
        fence.commit().unwrap();
        refresh.join().unwrap().unwrap();
        assert_eq!(report.join().unwrap().unwrap().len(), 1);
    });
    assert!(observer
        .query_one("select next_check<'infinity' from transfer_load_runs", &[])
        .unwrap()
        .get::<_, bool>(0));
    observer
        .batch_execute("update transfer_load_runs set next_check=now()")
        .unwrap();
    store.advance(1).unwrap();
    assert_eq!(
        store.get_transfer(&job.job_id).unwrap().unwrap().state,
        TransferState::Completed
    );
}

#[test]
fn postgres_batch_attachment_and_completion_lock_overlapping_targets_in_order() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let (store, store_app) = named_store(&url);
    let (reporter, reporter_app) = named_store(&url);
    store.configure(true).unwrap();
    let (job, paths) = batch_manifest("first", &["z", "a"]);
    store.admit(job, paths, 1, false).unwrap();
    store.advance(2).unwrap();
    store.advance(2).unwrap();
    let mut db = admin_client(&url).unwrap();
    let rows = db
        .query(
            "select target,report_key from transfer_load_files order by id",
            &[],
        )
        .unwrap();
    assert_eq!(rows[0].get::<_, &str>(0), "/cache/z");
    let results = rows.iter().map(|r| (r.get::<_, String>(1), 4)).collect();
    let (job, paths) = batch_manifest("overlap", &["z", "a"]);
    let shared = store.admit(job, paths, 2, false).unwrap();
    // Pause the attaching transaction after locking A, before its upsert locks Z.
    db.batch_execute(
        "create table attach_barrier (id int primary key);
        insert into attach_barrier values(1);
        create function pause_z() returns trigger language plpgsql as $$
        begin perform id from attach_barrier for update; return new; end $$;
        create trigger pause_z before insert on transfer_load_files for each row
        when (new.target='/cache/z') execute function pause_z()",
    )
    .unwrap();
    let mut observer = admin_client(&url).unwrap();
    let mut barrier = db.transaction().unwrap();
    barrier
        .batch_execute("set local idle_in_transaction_session_timeout='20s'")
        .unwrap();
    let pid: i32 = barrier
        .query_one(
            "select pg_backend_pid() from attach_barrier for update",
            &[],
        )
        .unwrap()
        .get(0);
    std::thread::scope(|s| {
        let attach = s.spawn(|| store.advance(2));
        let attaching = wait_for_blocked_client(&mut observer, pid, &store_app);
        let complete = s.spawn(|| reporter.complete_files(results));
        wait_for_blocked_client(&mut observer, attaching, &reporter_app);
        barrier.commit().unwrap();
        attach.join().unwrap().unwrap();
        assert_eq!(complete.join().unwrap().unwrap().len(), 2);
    });
    let tasks = store.list_task_page(&shared.job_id, 1, 0, 2).unwrap();
    assert_eq!(tasks.len(), 2);
    assert!(tasks
        .iter()
        .all(|t| t.state == TransferTaskState::Completed && t.progress.loaded_size == 4));
}

#[test]
fn postgres_batch_ingestion_coalesces_summary_scans_until_last_page() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    // PARK_SUMMARY is executed once immediately before each RUN_TOTALS query.
    db.batch_execute(
        "create table scans(id int);
        create function count_scan() returns trigger language plpgsql as $$
        begin insert into scans values(1); return new; end $$;
        create trigger count_scan after update on transfer_load_runs for each row
        when (new.next_check='infinity') execute function count_scan()",
    )
    .unwrap();
    let (job, paths) = batch_manifest("pages", &["a", "b", "c", "d", "e", "f", "g", "h"]);
    let job = store.admit(job, paths, 1, false).unwrap();
    for _ in 0..8 {
        assert!(store.advance(1).unwrap());
    }
    assert_eq!(
        db.query_one("select count(*) from scans", &[])
            .unwrap()
            .get::<_, i64>(0),
        2
    );
    assert_eq!(
        store
            .get_transfer(&job.job_id)
            .unwrap()
            .unwrap()
            .summary
            .total_files,
        8
    );
}

fn insert_task_row(client: &mut Client, task: &TransferTaskRecord) {
    let record_json = serde_json::to_string(task).unwrap();
    client
        .execute(
            "insert into transfer_tasks
                (job_id, run_id, task_id, state, attempt_id, worker_id,
                 worker_session_id, stale_deadline_at, record_json, updated_at,
                 spec_blob, result_json)
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            &[
                &task.job_id,
                &(task.run_id as i64),
                &task.task_id,
                &(task.state as i32),
                &(task.attempt_id as i64),
                &(task.worker_id as i64),
                &task.worker_session_id,
                &task.stale_deadline_at,
                &record_json,
                &task.updated_at,
                &task.spec_blob,
                &task.result_json,
            ],
        )
        .unwrap();
}

#[test]
fn postgres_task_summary_requeues_and_cancels_in_bulk() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL bulk task test");
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-bulk-test/{suffix}"));
    let store = PostgresTransferStore::open(&url).unwrap();
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let now = curvine_runtime::common::LocalTime::mills() as i64;
    let lease = store
        .acquire_runnable_transfer("postgres-store-test", 60_000, now, 2)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, job.job_id);
    let mut client = admin_client(&url).unwrap();
    let task_row = |id: &str,
                    state: TransferTaskState,
                    loaded: i64,
                    retry: u32,
                    worker: u32,
                    session: &str,
                    stale_deadline_at: i64,
                    message: &str| {
        let mut task = transfer_task(&job);
        task.task_id = id.to_string();
        task.state = state;
        task.retry_count = retry;
        task.worker_id = worker;
        task.worker_session_id = session.to_string();
        task.stale_deadline_at = stale_deadline_at;
        task.progress.loaded_size = loaded;
        task.progress.total_size = 100;
        task.progress.message = message.to_string();
        task.updated_at = now;
        task
    };
    let mut failed_with_result = task_row(
        "t-2-failed",
        TransferTaskState::Failed,
        10,
        0,
        0,
        "",
        0,
        "disk full",
    );
    failed_with_result.result_json = r#"{"partial":true}"#.to_string();
    for task in [
        task_row(
            "t-1-completed",
            TransferTaskState::Completed,
            100,
            0,
            0,
            "",
            0,
            "done",
        ),
        failed_with_result,
        task_row(
            "t-3-failed-max",
            TransferTaskState::Failed,
            10,
            3,
            0,
            "",
            0,
            "",
        ),
        task_row(
            "t-3b-failed-empty",
            TransferTaskState::Failed,
            0,
            0,
            0,
            "",
            0,
            "",
        ),
        task_row(
            "t-4-pending",
            TransferTaskState::Pending,
            0,
            0,
            0,
            "",
            0,
            "",
        ),
        task_row(
            "t-5-running-live",
            TransferTaskState::Running,
            0,
            0,
            13,
            "s13",
            now + 60_000,
            "",
        ),
        task_row(
            "t-6-running-dead",
            TransferTaskState::Running,
            0,
            0,
            14,
            "s14",
            now - 1,
            "",
        ),
    ] {
        insert_task_row(&mut client, &task);
    }

    let summary = store.task_summary(&job.job_id, job.run_id).unwrap();
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome::from(summary.clone())
    );
    assert!(summary.has_task);
    assert!(summary.has_failed);
    assert!(!summary.all_completed);
    assert_eq!(summary.counts.completed, 1);
    assert_eq!(summary.counts.failed, 3);
    assert_eq!(summary.counts.pending, 1);
    assert_eq!(summary.counts.running, 2);
    assert_eq!(summary.counts.completed_size, 100);
    assert_eq!(summary.progress.loaded_size, 120);
    assert_eq!(summary.progress.total_size, 700);
    assert!(
        summary
            .progress
            .message
            .contains("3 transfer task(s) failed"),
        "{}",
        summary.progress.message
    );
    assert!(summary.progress.message.contains("disk full"));

    assert_eq!(
        store
            .requeue_failed_tasks_with_progress(
                &job.job_id,
                job.run_id,
                "nobody",
                lease.lease_epoch,
                2,
                now,
                "",
                100,
            )
            .unwrap()
            .requeued,
        0,
        "a stale owner must not requeue tasks"
    );
    assert_eq!(
        store
            .requeue_failed_tasks_with_progress(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                2,
                now,
                "",
                100,
            )
            .unwrap()
            .requeued,
        1
    );
    let pending = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
        .unwrap();
    let requeued = pending
        .iter()
        .find(|task| task.task_id == "t-2-failed")
        .expect("the failed task with partial data is requeued");
    assert_eq!(requeued.retry_count, 1);
    assert_eq!(requeued.state, TransferTaskState::Pending);
    assert_eq!(requeued.progress.update_time, now);
    assert!(
        requeued.result_json.is_empty(),
        "a retried task drops its result"
    );
    let updated_at: i64 = admin_client(&url)
        .unwrap()
        .query_one(
            "select updated_at from transfer_tasks where job_id = $1 and task_id = $2",
            &[&job.job_id, &"t-2-failed".to_string()],
        )
        .unwrap()
        .get(0);
    assert_eq!(updated_at, now, "the updated_at column follows record_json");
    let pending = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Pending, 10)
        .unwrap();
    assert!(
        pending
            .iter()
            .all(|task| task.task_id != "t-3b-failed-empty"),
        "a failed task without partial data is not requeued"
    );

    let stale_workers = store
        .cancel_recoverable_tasks(
            &job.job_id,
            job.run_id,
            "nobody",
            lease.lease_epoch,
            "transfer canceled",
            now,
        )
        .unwrap();
    assert!(
        store
            .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Canceled, 10)
            .unwrap()
            .is_empty(),
        "a stale owner must not cancel tasks"
    );
    assert_eq!(
        stale_workers,
        vec![(13, "s13".to_string())],
        "a stale owner still has to stop the attempts its workers run"
    );

    let workers = store
        .cancel_recoverable_tasks(
            &job.job_id,
            job.run_id,
            &lease.owner,
            lease.lease_epoch,
            "transfer canceled",
            now,
        )
        .unwrap();
    assert_eq!(workers, vec![(13, "s13".to_string())]);
    assert!(store
        .has_recoverable_tasks(&job.job_id, job.run_id)
        .unwrap());
    let canceled = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Canceled, 10)
        .unwrap();
    assert!(canceled
        .iter()
        .all(|task| task.state == TransferTaskState::Canceled));
    let mut canceled_ids: Vec<_> = canceled.iter().map(|task| task.task_id.as_str()).collect();
    canceled_ids.sort_unstable();
    assert_eq!(
        canceled_ids,
        vec!["t-2-failed", "t-4-pending", "t-6-running-dead"]
    );
    let live = store
        .list_tasks_by_state(&job.job_id, job.run_id, TransferTaskState::Running, 10)
        .unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].task_id, "t-5-running-live");
    assert_eq!(live[0].state, TransferTaskState::Running);

    let summary = store.task_summary(&job.job_id, job.run_id).unwrap();
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome::from(summary.clone())
    );
    assert_eq!(summary.counts.canceled, 3);
    assert_eq!(summary.counts.running, 1);
    assert_eq!(summary.counts.completed, 1);
    assert_eq!(summary.counts.failed, 2);
}

/// The terminal transition reads `task_outcome` through the async worker. It
/// must not parse `record_json` of every task row: on a multi-million-task job
/// that outlasts one worker call. A completed row whose record is not JSON
/// fails any statement that does.
#[test]
fn postgres_task_outcome_parses_only_failed_records() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL outcome test");
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-outcome-test/{suffix}"));
    let store = TransferStoreBackend::Postgres(AsyncPostgresWorker::open(&url).unwrap());
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let row = |id: &str, state: TransferTaskState, message: &str| {
        let mut task = transfer_task(&job);
        task.task_id = id.to_string();
        task.state = state;
        task.progress.message = message.to_string();
        task
    };
    store
        .insert_tasks(vec![row(
            "task-1",
            TransferTaskState::Completed,
            "task completed successfully",
        )])
        .unwrap();
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome {
            completed: 1,
            failed: 0,
            failure_message: String::new(),
        }
    );

    store
        .insert_tasks(vec![
            row("task-2", TransferTaskState::Failed, ""),
            row("task-3", TransferTaskState::Failed, "disk  full\nagain"),
            row("task-4", TransferTaskState::Canceled, "transfer canceled"),
        ])
        .unwrap();
    let expected = TransferTaskOutcome {
        completed: 1,
        failed: 2,
        failure_message: "2 transfer task(s) failed: disk full again".to_string(),
    };
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        expected
    );
    assert_eq!(
        TransferTaskOutcome::from(store.task_summary(&job.job_id, job.run_id).unwrap()),
        expected
    );

    admin_client(&url)
        .unwrap()
        .execute(
            "update transfer_tasks set record_json = 'not json'
              where job_id = $1 and task_id = 'task-1'",
            &[&job.job_id],
        )
        .unwrap();
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        expected
    );
    // The full summary does parse every row, so it cannot serve this path.
    assert!(store.task_summary(&job.job_id, job.run_id).is_err());
}

const BATCH_WORKER_ID: u32 = 7;
const BATCH_SESSION: &str = "session-1";

/// A leased job with `tasks` planned Pending tasks named `task-0..`. Every job
/// gets its own owner so that acquiring the lease cannot return an older job.
fn planned_job(
    store: &impl TransferStore,
    id: &str,
    tasks: usize,
) -> (TransferJobRecord, curvine_model::TransferLease) {
    let job = transfer_job(id, &format!("/postgres-store-batch/{id}"));
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let lease = store
        .acquire_runnable_transfer(&format!("owner-{id}"), 60_000, 2, 16)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, job.job_id);
    let planned = (0..tasks)
        .map(|index| {
            let mut task = transfer_task(&job);
            task.task_id = format!("task-{index}");
            // A leftover result must not survive the next attempt start.
            task.result_json = r#"{"kind":"reference","reference":"stale"}"#.into();
            task
        })
        .collect();
    assert!(store
        .append_planned_tasks(TransferPlanBatch {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: planned,
            now_ms: 3,
        })
        .unwrap());
    assert!(store
        .finish_planned_tasks(TransferPlannedTasks {
            job_id: job.job_id.clone(),
            run_id: job.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: Vec::new(),
            total_files: tasks as u64,
            total_size: 100 * tasks as i64,
            skipped_files: 0,
            skipped_size: 0,
            message: "planned".to_string(),
            now_ms: 3,
        })
        .unwrap());
    (job, lease)
}

fn attempt_start(lease: &curvine_model::TransferLease, task_id: &str) -> TaskAttemptStart {
    TaskAttemptStart {
        job_id: lease.job_id.clone(),
        run_id: lease.run_id,
        owner: lease.owner.clone(),
        lease_epoch: lease.lease_epoch,
        task_id: task_id.to_string(),
        attempt_id: 1,
        worker_id: BATCH_WORKER_ID,
        worker_session_id: BATCH_SESSION.to_string(),
        report_target_json: r#"["report-endpoint"]"#.to_string(),
        now_ms: 4,
        stale_deadline_at: 104,
    }
}

fn task_report(
    job: &TransferJobRecord,
    task_id: &str,
    state: TransferTaskState,
    loaded_size: i64,
    now_ms: i64,
) -> TransferTaskReport {
    TransferTaskReport {
        job_id: job.job_id.clone(),
        run_id: job.run_id,
        task_id: task_id.to_string(),
        attempt_id: 1,
        worker_id: BATCH_WORKER_ID,
        worker_session_id: BATCH_SESSION.to_string(),
        state,
        progress: TransferProgress {
            loaded_size,
            total_size: 100,
            update_time: now_ms,
            message: format!("{state:?} at {now_ms}"),
            ..Default::default()
        },
        result_inline: None,
        result_ref: None,
        result_size: None,
        now_ms,
        stale_deadline_at: now_ms + 100,
    }
}

/// Everything a report or an attempt start may change, with the job identity
/// removed so that two jobs that went through the same history compare equal.
fn job_outcome(
    store: &impl TransferStore,
    job: &TransferJobRecord,
) -> (TransferProgress, i64, Vec<TransferTaskRecord>) {
    let stored = store.get_transfer(&job.job_id).unwrap().unwrap();
    let mut tasks = store.list_transfer_tasks(&job.job_id, job.run_id).unwrap();
    tasks.sort_by(|left, right| left.task_id.cmp(&right.task_id));
    for task in &mut tasks {
        task.job_id.clear();
        task.source_path.clear();
        task.target_path.clear();
    }
    (stored.summary, stored.updated_at, tasks)
}

/// The dedicated task columns that queries filter on, which the record JSON
/// returned by the store API does not show.
fn task_columns(url: &str, job: &TransferJobRecord) -> Vec<String> {
    admin_client(url)
        .unwrap()
        .query(
            "select concat_ws('|', task_id, state, attempt_id, worker_id, worker_session_id,
                              stale_deadline_at, updated_at, result_json)
             from transfer_tasks where job_id = $1 order by task_id",
            &[&job.job_id],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

fn outcomes(results: Vec<curvine_error::FsResult<bool>>) -> Vec<Result<bool, String>> {
    results
        .into_iter()
        .map(|result| result.map_err(|err| err.to_string()))
        .collect()
}

fn started(results: Vec<curvine_error::FsResult<bool>>) -> Vec<bool> {
    results.into_iter().map(Result::unwrap).collect()
}

/// Reports that cover every way the single-report path answers: progress,
/// completion with a result, replays, fenced attempts, a late result, another
/// run, unknown and never-started tasks, a stale report after completion and
/// a report whose result fields are invalid.
fn report_script(job: &TransferJobRecord) -> Vec<TransferTaskReport> {
    use TransferTaskState::{Completed, Failed, Running};
    let completed_with_result = TransferTaskReport {
        result_inline: Some(vec![1, 2, 3]),
        result_size: Some(3),
        ..task_report(job, "task-0", Completed, 42, 11)
    };
    let late_result = TransferTaskReport {
        result_ref: Some("ref://late".to_string()),
        now_ms: 18,
        ..task_report(job, "task-3", Completed, 100, 17)
    };
    vec![
        task_report(job, "task-0", Running, 10, 10),
        completed_with_result.clone(),
        TransferTaskReport {
            now_ms: 12,
            ..completed_with_result
        },
        TransferTaskReport {
            attempt_id: 9,
            ..task_report(job, "task-1", Completed, 100, 13)
        },
        TransferTaskReport {
            worker_session_id: "session-other".to_string(),
            ..task_report(job, "task-1", Completed, 100, 14)
        },
        task_report(job, "task-1", Running, 7, 15),
        task_report(job, "task-2", Failed, 5, 16),
        task_report(job, "task-3", Completed, 100, 17),
        late_result.clone(),
        TransferTaskReport {
            now_ms: 19,
            ..late_result
        },
        TransferTaskReport {
            run_id: 99,
            ..task_report(job, "task-4", Completed, 100, 20)
        },
        task_report(job, "task-missing", Completed, 100, 21),
        task_report(job, "task-5", Completed, 100, 22),
        task_report(job, "task-0", Running, 1, 23),
        TransferTaskReport {
            result_inline: Some(vec![1]),
            result_size: Some(2),
            ..task_report(job, "task-4", Running, 30, 24)
        },
        task_report(job, "task-4", Completed, 64, 25),
    ]
}

#[test]
fn postgres_batch_reports_match_single_reports() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch report test");
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let (single_job, single_lease) = planned_job(&store, "report-single", 6);
    let (batch_job, batch_lease) = planned_job(&store, "report-batch", 6);
    for lease in [&single_lease, &batch_lease] {
        // task-5 never starts.
        for index in 0..5 {
            assert!(store
                .start_task_attempt(attempt_start(lease, &format!("task-{index}")))
                .unwrap());
        }
    }

    let single = report_script(&single_job)
        .into_iter()
        .map(|report| store.update_task_report(report))
        .collect();
    let batch = store.update_task_reports(report_script(&batch_job));

    let batch = outcomes(batch);
    assert_eq!(batch, outcomes(single));
    let accepted: Vec<Option<bool>> = batch.iter().map(|item| item.clone().ok()).collect();
    assert_eq!(
        accepted,
        [
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            None,
            Some(true),
        ]
    );

    let (summary, updated_at, tasks) = job_outcome(&store, &batch_job);
    assert_eq!(
        (summary.clone(), updated_at, tasks.clone()),
        job_outcome(&store, &single_job)
    );
    assert_eq!(
        task_columns(&url, &batch_job),
        task_columns(&url, &single_job)
    );
    assert_eq!(
        summary.loaded_files, 3,
        "the replayed completion counts once"
    );
    assert_eq!(summary.loaded_size, 42 + 7 + 5 + 100 + 64);
    assert_eq!(updated_at, 25);
    let states: Vec<_> = tasks.iter().map(|task| task.state).collect();
    assert_eq!(
        states,
        [
            TransferTaskState::Completed,
            TransferTaskState::Running,
            TransferTaskState::Failed,
            TransferTaskState::Completed,
            TransferTaskState::Completed,
            TransferTaskState::Pending,
        ]
    );
    assert!(tasks[0].result_json.contains("inline"));
    assert!(tasks[3].result_json.contains("ref://late"));
}

/// Make every update of the task rows that match `condition` fail inside
/// PostgreSQL. The trigger sees unqualified names through the search_path.
fn reject_task_updates(url: &str, condition: &str) {
    admin_client(url)
        .unwrap()
        .batch_execute(&format!(
            "create function reject_task_update() returns trigger language plpgsql as $$
             begin
                 if {condition} then
                     raise exception 'task row is not writable';
                 end if;
                 return new;
             end $$;
             create trigger reject_task_update before update on transfer_tasks
                 for each row execute function reject_task_update();"
        ))
        .unwrap();
}

#[test]
fn postgres_batch_reports_confine_a_failing_report() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch isolation test");
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let (first_job, first_lease) = planned_job(&store, "confine-first", 3);
    let (second_job, second_lease) = planned_job(&store, "confine-second", 1);
    let starts = (0..3)
        .map(|index| attempt_start(&first_lease, &format!("task-{index}")))
        .chain([attempt_start(&second_lease, "task-0")])
        .collect();
    assert_eq!(started(store.start_task_attempts(starts)), [true; 4]);
    reject_task_updates(&url, "new.task_id = 'task-1'");

    let results = store.update_task_reports(vec![
        task_report(&first_job, "task-0", TransferTaskState::Completed, 10, 10),
        task_report(&first_job, "task-1", TransferTaskState::Completed, 20, 11),
        task_report(&second_job, "task-0", TransferTaskState::Completed, 40, 12),
        task_report(&first_job, "task-2", TransferTaskState::Completed, 30, 13),
    ]);

    let results = outcomes(results);
    assert_eq!(results[0], Ok(true));
    assert!(
        results[1]
            .as_ref()
            .is_err_and(|err| err.contains("task row is not writable")),
        "{results:?}"
    );
    assert_eq!(results[2], Ok(true), "another job's report is unaffected");
    assert_eq!(results[3], Ok(true), "a batch neighbour is still applied");
    let (summary, _, tasks) = job_outcome(&store, &first_job);
    assert_eq!(summary.loaded_files, 2);
    assert_eq!(summary.loaded_size, 40);
    assert_eq!(tasks[0].state, TransferTaskState::Completed);
    assert_eq!(tasks[1].state, TransferTaskState::Running);
    assert_eq!(tasks[2].state, TransferTaskState::Completed);
    let (summary, _, tasks) = job_outcome(&store, &second_job);
    assert_eq!(summary.loaded_files, 1);
    assert_eq!(tasks[0].state, TransferTaskState::Completed);
}

#[test]
fn postgres_batch_attempt_start_answers_each_task() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch start test");
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let (single_job, single_lease) = planned_job(&store, "start-single", 6);
    let (batch_job, batch_lease) = planned_job(&store, "start-batch", 6);
    for (job, lease) in [(&single_job, &single_lease), (&batch_job, &batch_lease)] {
        // task-1 has finished, so it must not start again.
        assert!(store
            .start_task_attempt(attempt_start(lease, "task-1"))
            .unwrap());
        assert!(store
            .update_task_report(task_report(
                job,
                "task-1",
                TransferTaskState::Completed,
                9,
                5
            ))
            .unwrap());
    }
    let finished = job_outcome(&store, &batch_job).2[1].clone();

    // task-2 and task-5 are left out; they must stay Pending.
    let script = |lease: &curvine_model::TransferLease| {
        vec![
            attempt_start(lease, "task-0"),
            attempt_start(lease, "task-1"),
            attempt_start(lease, "task-missing"),
            attempt_start(lease, "task-3"),
            TaskAttemptStart {
                attempt_id: 2,
                worker_id: 8,
                ..attempt_start(lease, "task-3")
            },
            TaskAttemptStart {
                lease_epoch: lease.lease_epoch + 1,
                ..attempt_start(lease, "task-4")
            },
            TaskAttemptStart {
                now_ms: 60_002,
                ..attempt_start(lease, "task-4")
            },
            attempt_start(lease, "task-4"),
        ]
    };
    let single: Vec<bool> = script(&single_lease)
        .into_iter()
        .map(|start| store.start_task_attempt(start).unwrap())
        .collect();
    let batch = started(store.start_task_attempts(script(&batch_lease)));

    assert_eq!(batch, single);
    assert_eq!(
        batch,
        [true, false, false, true, false, false, false, true],
        "finished, missing, repeated, fenced and expired starts fail alone"
    );
    let (_, _, tasks) = job_outcome(&store, &batch_job);
    assert_eq!(tasks, job_outcome(&store, &single_job).2);
    assert_eq!(
        task_columns(&url, &batch_job),
        task_columns(&url, &single_job)
    );
    assert_eq!(tasks[1], finished, "a task that cannot start is untouched");
    for index in [0, 3, 4] {
        let task = &tasks[index];
        assert_eq!(task.state, TransferTaskState::Running);
        assert_eq!(
            (task.attempt_id, task.worker_id),
            (1, BATCH_WORKER_ID),
            "the first start of a task wins"
        );
        assert_eq!(task.worker_session_id, BATCH_SESSION);
        assert_eq!(task.report_target_json, r#"["report-endpoint"]"#);
        assert_eq!((task.attempt_started_at, task.stale_deadline_at), (4, 104));
        assert!(
            task.result_json.is_empty(),
            "a new attempt clears the result"
        );
    }
    for index in [2, 5] {
        assert_eq!(tasks[index].state, TransferTaskState::Pending);
        assert_eq!(tasks[index].attempt_id, 0);
        assert!(!tasks[index].result_json.is_empty());
    }
    assert_eq!(
        store
            .list_stale_running_tasks(&batch_job.job_id, batch_job.run_id, 105, 16)
            .unwrap()
            .len(),
        3,
        "a started attempt without reports reaches the stale-attempt check"
    );
}

#[test]
fn postgres_batch_attempt_start_keeps_each_task_on_its_worker() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch placement test");
        return;
    };
    // Single-digit task ids sort in start order.
    const TASKS: usize = 10;
    const FINISHED: usize = 5;
    const WORKERS: [u32; 4] = [11, 12, 13, 14];
    let store = PostgresTransferStore::open(&url).unwrap();
    let (single_job, single_lease) = planned_job(&store, "placement-single", TASKS);
    let (batch_job, batch_lease) = planned_job(&store, "placement-batch", TASKS);
    // The dispatcher gives the n-th task the n-th turn of the round robin.
    let script = |lease: &curvine_model::TransferLease| -> Vec<TaskAttemptStart> {
        (0..TASKS)
            .map(|index| {
                let worker_id = WORKERS[index % WORKERS.len()];
                TaskAttemptStart {
                    worker_id,
                    worker_session_id: format!("session-{worker_id}"),
                    ..attempt_start(lease, &format!("task-{index}"))
                }
            })
            .collect()
    };
    for (job, lease) in [(&single_job, &single_lease), (&batch_job, &batch_lease)] {
        // One task in the middle has finished, so its start fails.
        let finished = script(lease).swap_remove(FINISHED);
        let report = TransferTaskReport {
            worker_id: finished.worker_id,
            worker_session_id: finished.worker_session_id.clone(),
            ..task_report(job, &finished.task_id, TransferTaskState::Completed, 9, 5)
        };
        assert!(store.start_task_attempt(finished).unwrap());
        assert!(store.update_task_report(report).unwrap());
    }

    let single: Vec<bool> = script(&single_lease)
        .into_iter()
        .map(|start| store.start_task_attempt(start).unwrap())
        .collect();
    let batch = started(store.start_task_attempts(script(&batch_lease)));

    assert_eq!(batch, single);
    assert_eq!(batch.iter().filter(|started| **started).count(), TASKS - 1);
    assert!(!batch[FINISHED]);
    let (_, _, tasks) = job_outcome(&store, &batch_job);
    assert_eq!(tasks, job_outcome(&store, &single_job).2);
    assert_eq!(
        task_columns(&url, &batch_job),
        task_columns(&url, &single_job)
    );
    let mut per_worker = [0usize; WORKERS.len()];
    for (index, task) in tasks.iter().enumerate() {
        let turn = index % WORKERS.len();
        assert_eq!(
            (task.worker_id, task.worker_session_id.as_str()),
            (WORKERS[turn], format!("session-{}", WORKERS[turn]).as_str()),
            "a failed start must not shift the tasks after it: {}",
            task.task_id
        );
        if index != FINISHED {
            assert_eq!(task.state, TransferTaskState::Running);
            per_worker[turn] += 1;
        }
    }
    assert_eq!(per_worker, [3, 2, 2, 2]);
}

#[test]
fn postgres_report_writer_answers_every_reporter_when_the_batch_fails() {
    use curvine_proto::{TransferProgressProto, TransferTaskReportRequest, TransferTaskStateProto};

    let Some((url, schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping report writer test");
        return;
    };
    const REPORTERS: usize = 24;
    let store = Arc::new(AsyncPostgresWorker::open(&url).unwrap());
    let (job, lease) = planned_job(store.as_ref(), "writer", REPORTERS);
    let starts = (0..REPORTERS)
        .map(|index| attempt_start(&lease, &format!("task-{index}")))
        .collect();
    assert_eq!(
        started(store.start_task_attempts(starts)),
        [true; REPORTERS]
    );
    let mut admin = admin_client(&url).unwrap();
    admin
        .batch_execute(
            "create function reject_job_update() returns trigger language plpgsql as $$
             begin raise exception 'job row is not writable'; end $$;
             create trigger reject_job_update before update on transfer_jobs
                 for each row execute function reject_job_update();",
        )
        .unwrap();
    // One writer, so the reports that queue behind a transaction form a batch.
    let service = Arc::new(
        TransferService::with_report_queue(
            store.clone(),
            std::time::Duration::from_secs(60),
            REPORTERS,
            1,
        )
        .unwrap(),
    );
    let report_all = || {
        let handles: Vec<_> = (0..REPORTERS)
            .map(|index| {
                let service = service.clone();
                let job_id = job.job_id.clone();
                std::thread::spawn(move || {
                    service.report_task(TransferTaskReportRequest {
                        job_id,
                        run_id: 1,
                        task_id: format!("task-{index}"),
                        attempt_id: 1,
                        worker_id: BATCH_WORKER_ID,
                        worker_session_id: BATCH_SESSION.to_string(),
                        state: TransferTaskStateProto::TransferTaskCompleted as i32,
                        progress: TransferProgressProto {
                            loaded_size: 100,
                            total_size: 100,
                            update_time: 10,
                            message: "completed".to_string(),
                            ..Default::default()
                        },
                        ..Default::default()
                    })
                })
            })
            .collect();
        outcomes(
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect(),
        )
    };

    for answer in report_all() {
        assert!(
            answer
                .as_ref()
                .is_err_and(|err| err.contains("job row is not writable")),
            "every reporter gets the store failure, not a timeout: {answer:?}"
        );
    }
    admin
        .batch_execute("drop trigger reject_job_update on transfer_jobs")
        .unwrap();
    assert_eq!(report_all(), vec![Ok(true); REPORTERS]);
    assert_eq!(
        job_outcome(store.as_ref(), &job).0.loaded_files,
        REPORTERS as u64
    );
    drop(service);
    drop(store);
    drop(schema);
}

#[test]
fn postgres_batch_attempt_start_confines_a_failing_job() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch start failure test");
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let (good_job, good_lease) = planned_job(&store, "start-good", 2);
    let (bad_job, bad_lease) = planned_job(&store, "start-bad", 2);
    reject_task_updates(&url, &format!("new.job_id = '{}'", bad_job.job_id));

    let results = outcomes(store.start_task_attempts(vec![
        attempt_start(&bad_lease, "task-0"),
        attempt_start(&good_lease, "task-0"),
        attempt_start(&bad_lease, "task-1"),
        attempt_start(&good_lease, "task-1"),
    ]));

    for failed in [&results[0], &results[2]] {
        assert!(
            failed
                .as_ref()
                .is_err_and(|err| err.contains("task row is not writable")),
            "{results:?}"
        );
    }
    assert_eq!(
        (&results[1], &results[3]),
        (&Ok(true), &Ok(true)),
        "the caller learns which attempts are Running although another start failed"
    );
    let states = |job| -> Vec<_> {
        job_outcome(&store, job)
            .2
            .iter()
            .map(|task| task.state)
            .collect()
    };
    assert_eq!(states(&good_job), [TransferTaskState::Running; 2]);
    assert_eq!(states(&bad_job), [TransferTaskState::Pending; 2]);
}

/// Index scans of the primary key of `transfer_tasks`, and task rows read
/// through its other indexes, as published by the backends that have exited.
fn task_index_reads(url: &str, schema: &str) -> (i64, i64) {
    let row = admin_client(url)
        .unwrap()
        .query_one(
            "select coalesce(sum(idx_scan) filter (where indexrelname = 'transfer_tasks_pkey'), 0)::bigint,
                    coalesce(sum(idx_tup_read) filter (where indexrelname <> 'transfer_tasks_pkey'), 0)::bigint
             from pg_stat_user_indexes where schemaname = $1 and relname = 'transfer_tasks'",
            &[&schema],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// Open a store whose backend `close_store` can wait for.
fn named_store(url: &str) -> (PostgresTransferStore, String) {
    let name = format!("curvine-stats-{}", uuid::Uuid::new_v4().simple());
    let store = PostgresTransferStore::open(&format!("{url}&application_name={name}")).unwrap();
    (store, name)
}

/// Close the store and wait until its backend has exited, which is when
/// PostgreSQL publishes the index statistics of that backend.
fn close_store(url: &str, (store, name): (PostgresTransferStore, String)) {
    drop(store);
    let mut admin = admin_client(url).unwrap();
    for _ in 0..400 {
        let open: i64 = admin
            .query_one(
                "select count(*) from pg_stat_activity where application_name = $1",
                &[&name],
            )
            .unwrap()
            .get(0);
        if open == 0 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    panic!("PostgreSQL backend {name} did not exit");
}

#[test]
fn postgres_batches_probe_the_primary_key_of_a_job_the_statistics_do_not_know() {
    let Some((url, schema)) = test_store_url() else {
        eprintln!("CURVINE_TRANSFER_POSTGRES_URL is not set; skipping batch plan test");
        return;
    };
    const KNOWN_TASKS: usize = 300;
    const UNKNOWN_TASKS: usize = 400;
    const BATCH: usize = 64;
    let setup = named_store(&url);
    let mut admin = admin_client(&url).unwrap();
    // The statistics describe three jobs. The fourth job arrives afterwards
    // and autovacuum must not analyse it behind the test's back, so the
    // planner expects no row at all for it.
    admin
        .batch_execute("alter table transfer_tasks set (autovacuum_enabled = false)")
        .unwrap();
    for index in 0..3 {
        planned_job(&setup.0, &format!("stats-known-{index}"), KNOWN_TASKS);
    }
    admin.batch_execute("analyze transfer_tasks").unwrap();
    let (job, lease) = planned_job(&setup.0, "stats-unknown", UNKNOWN_TASKS);
    close_store(&url, setup);
    let before = task_index_reads(&url, &schema.name);

    let batch = named_store(&url);
    let starts = (0..BATCH)
        .map(|index| attempt_start(&lease, &format!("task-{index}")))
        .collect();
    assert_eq!(started(batch.0.start_task_attempts(starts)), [true; BATCH]);
    let reports = (0..BATCH)
        .map(|index| {
            let task_id = format!("task-{index}");
            task_report(&job, &task_id, TransferTaskState::Completed, 10, 10)
        })
        .collect();
    assert_eq!(
        outcomes(batch.0.update_task_reports(reports)),
        vec![Ok(true); BATCH]
    );
    close_store(&url, batch);

    let after = task_index_reads(&url, &schema.name);
    let (key_probes, other_rows) = (after.0 - before.0, after.1 - before.1);
    assert!(
        key_probes >= 2 * BATCH as i64,
        "each task of both batches is one primary-key probe, saw {key_probes}"
    );
    assert!(
        other_rows < UNKNOWN_TASKS as i64,
        "the batches read {other_rows} task rows through another index: a probe scanned the job"
    );
}

/// A failed record that is not JSON used to fail `task_outcome` in SQL
/// (`record_json::jsonb` raises); it must be skipped now. The message comes
/// from a bounded sample of failed records, so neither a corrupt nor an
/// empty sample can keep the job out of a terminal state.
#[test]
fn postgres_task_outcome_tolerates_corrupt_failed_records() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL corrupt-outcome test"
        );
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-outcome-corrupt/{suffix}"));
    let store = TransferStoreBackend::Postgres(AsyncPostgresWorker::open(&url).unwrap());
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let failed_row = |id: &str, message: &str| {
        let mut task = transfer_task(&job);
        task.task_id = id.to_string();
        task.state = TransferTaskState::Failed;
        task.progress.message = message.to_string();
        task
    };
    store
        .insert_tasks(vec![
            failed_row("task-1", ""),
            failed_row("task-2", "disk full"),
        ])
        .unwrap();
    admin_client(&url)
        .unwrap()
        .execute(
            "update transfer_tasks set record_json = 'not json'
              where job_id = $1 and task_id = 'task-1'",
            &[&job.job_id],
        )
        .unwrap();

    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome {
            completed: 0,
            failed: 2,
            failure_message: "2 transfer task(s) failed: disk full".to_string(),
        }
    );

    // No parsable message left in the sample: the generic summary still
    // comes back instead of an error.
    admin_client(&url)
        .unwrap()
        .execute(
            "update transfer_tasks set record_json = '{}'
              where job_id = $1 and task_id = 'task-2'",
            &[&job.job_id],
        )
        .unwrap();
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome {
            completed: 0,
            failed: 2,
            failure_message: "2 transfer task(s) failed: transfer task failed".to_string(),
        }
    );
}

/// The failure message must be reproducible: the bounded sample is ordered by
/// the earliest failure (`updated_at`, then `task_id`) instead of whatever
/// order the planner happens to read. The task id order is deliberately
/// reversed here, so a task-id-ordered read would pick the younger failure.
#[test]
fn postgres_task_outcome_reports_the_earliest_failure() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL earliest-failure test"
        );
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-outcome-earliest/{suffix}"));
    let store = TransferStoreBackend::Postgres(AsyncPostgresWorker::open(&url).unwrap());
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let failed_row = |id: &str, message: &str| {
        let mut task = transfer_task(&job);
        task.task_id = id.to_string();
        task.state = TransferTaskState::Failed;
        task.progress.message = message.to_string();
        task
    };
    store
        .insert_tasks(vec![
            failed_row("task-a", "younger failure"),
            failed_row("task-z", "earliest failure"),
        ])
        .unwrap();
    let mut admin = admin_client(&url).unwrap();
    admin
        .execute(
            "update transfer_tasks set updated_at = 2000
              where job_id = $1 and task_id = 'task-a'",
            &[&job.job_id],
        )
        .unwrap();
    admin
        .execute(
            "update transfer_tasks set updated_at = 1000
              where job_id = $1 and task_id = 'task-z'",
            &[&job.job_id],
        )
        .unwrap();

    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome {
            completed: 0,
            failed: 2,
            failure_message: "2 transfer task(s) failed: earliest failure".to_string(),
        }
    );
}

/// `actual rows` of each plan node in text-format EXPLAIN ANALYZE output.
fn explain_actual_rows(line: &str) -> Option<u64> {
    line.split("(actual")
        .nth(1)?
        .split("rows=")
        .nth(1)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// A batch failure stamps every task with the same `updated_at`, so the
/// tie-break must come from the index key. A thousand candidates must still
/// stop at the sample limit and report the lowest task id, and opening the
/// store must replace the older four-column index in place.
#[test]
fn postgres_task_outcome_bounds_an_equal_timestamp_sample() {
    const SAMPLE_LIMIT: i64 = 100;
    let Some((url, _schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL equal-timestamp test"
        );
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-outcome-equal/{suffix}"));
    let store = TransferStoreBackend::Postgres(AsyncPostgresWorker::open(&url).unwrap());
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let tasks = (0..1000)
        .map(|index| {
            let mut task = transfer_task(&job);
            task.task_id = format!("task-{index:04}");
            task.state = TransferTaskState::Failed;
            task.progress.message = format!("failure {index:04}");
            task
        })
        .collect();
    store.insert_tasks(tasks).unwrap();
    let mut admin = admin_client(&url).unwrap();
    admin
        .execute(
            "update transfer_tasks set updated_at = 1000 where job_id = $1",
            &[&job.job_id],
        )
        .unwrap();

    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap(),
        TransferTaskOutcome {
            completed: 0,
            failed: 1000,
            failure_message: "1000 transfer task(s) failed: failure 0000".to_string(),
        }
    );

    let plan = admin
        .query(
            "explain (analyze)
             select record_json
               from transfer_tasks
              where job_id = $1 and run_id = $2 and state = 4
              order by updated_at asc, task_id asc
              limit $3",
            &[&job.job_id, &(job.run_id as i64), &SAMPLE_LIMIT],
        )
        .unwrap()
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plan.contains("Sort"),
        "the sample reads the equal-timestamp group before the limit applies:\n{plan}"
    );
    for line in plan.lines() {
        if let Some(rows) = explain_actual_rows(line) {
            assert!(
                rows <= SAMPLE_LIMIT as u64,
                "a plan node read more than the sample limit:\n{plan}"
            );
        }
    }

    admin
        .batch_execute(
            "drop index transfer_tasks_job_state_updated_task_idx;
             create index transfer_tasks_job_state_updated_idx
                 on transfer_tasks(job_id, run_id, state, updated_at);",
        )
        .unwrap();
    AsyncPostgresWorker::open(&url).unwrap();
    let indexes = admin
        .query(
            "select indexname || ': ' || indexdef
               from pg_indexes
              where schemaname = current_schema()
                and indexname like 'transfer_tasks_job_state_updated%'",
            &[],
        )
        .unwrap();
    let indexes = indexes
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>();
    assert_eq!(
        indexes.len(),
        1,
        "schema init left stale ordering indexes: {indexes:?}"
    );
    assert!(
        indexes[0].contains("updated_at, task_id"),
        "existing databases did not acquire the task-id ordering key: {:?}",
        indexes[0]
    );
}

/// The scheduler's retry paths must tolerate the same corrupt failed row as
/// the terminal check: the watermark listing skips it and the bulk requeue
/// parses candidates in Rust, so one malformed record cannot abort the tick
/// before the job reaches a terminal state.
#[test]
fn postgres_retry_paths_tolerate_corrupt_failed_records() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL corrupt-retry test"
        );
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-retry-corrupt/{suffix}"));
    let store = PostgresTransferStore::open(&url).unwrap();
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let now = curvine_runtime::common::LocalTime::mills() as i64;
    let lease = store
        .acquire_runnable_transfer("postgres-store-test", 60_000, now, 2)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, job.job_id);

    let mut client = admin_client(&url).unwrap();
    let mut retryable = transfer_task(&job);
    retryable.task_id = "t-retryable".to_string();
    retryable.state = TransferTaskState::Failed;
    retryable.progress.loaded_size = 10;
    retryable.progress.total_size = 100;
    retryable.progress.message = "disk full".to_string();
    retryable.updated_at = now + 1;
    insert_task_row(&mut client, &retryable);

    let mut corrupt = transfer_task(&job);
    corrupt.task_id = "t-corrupt".to_string();
    corrupt.state = TransferTaskState::Failed;
    corrupt.updated_at = now;
    insert_task_row(&mut client, &corrupt);
    // Truncated JSON: the page scan lists it, and the bulk requeue reaches the
    // serde failure branch and skips the row with a warning instead of
    // aborting the tick.
    client
        .execute(
            "update transfer_tasks set record_json = '{\"progress\":{\"loaded_size\":10},'
              where job_id = $1 and task_id = 't-corrupt'",
            &[&job.job_id],
        )
        .unwrap();

    // A page that holds only the corrupt row yields no task, but it must
    // still move the watermark past the row: otherwise the same page is
    // selected on every tick and newer failures are never retried.
    let scan = store
        .list_failed_tasks_updated_after(&job.job_id, job.run_id, i64::MIN, 1)
        .unwrap();
    assert!(
        scan.tasks.is_empty(),
        "the corrupt-only page parses to no task"
    );
    assert_eq!(scan.through_ms, corrupt.updated_at);
    let scan = store
        .list_failed_tasks_updated_after(&job.job_id, job.run_id, scan.through_ms, 100)
        .unwrap();
    assert_eq!(
        scan.tasks
            .iter()
            .map(|task| task.task_id.as_str())
            .collect::<Vec<_>>(),
        vec!["t-retryable"],
        "the unparsable failed row is skipped, the parsable one is listed"
    );
    assert_eq!(scan.through_ms, retryable.updated_at);

    // One bounded chunk per call: the corrupt-only chunk requeues nothing but
    // reports the cursor of the row it examined, and the next call resumes
    // from it instead of walking the failed set from the start.
    let page = store
        .requeue_failed_tasks_with_progress(
            &job.job_id,
            job.run_id,
            &lease.owner,
            lease.lease_epoch,
            3,
            now,
            "",
            1,
        )
        .unwrap();
    assert_eq!(page.requeued, 0, "the corrupt-only chunk requeues nothing");
    assert_eq!(page.resume_after.as_deref(), Some("t-corrupt"));
    let page = store
        .requeue_failed_tasks_with_progress(
            &job.job_id,
            job.run_id,
            &lease.owner,
            lease.lease_epoch,
            3,
            now,
            page.resume_after.as_deref().unwrap(),
            100,
        )
        .unwrap();
    assert_eq!(
        page.requeued, 1,
        "the bulk requeue moves the parsable candidate and skips the corrupt row"
    );
    assert_eq!(page.resume_after, None, "the scan is exhausted");
    let outcome = store.task_outcome(&job.job_id, job.run_id).unwrap();
    assert_eq!(outcome.completed, 0);
    assert_eq!(outcome.failed, 1, "only the corrupt row is still failed");
}

/// A failed set where no row can be retried must still be consumed one bounded
/// keyset page per call: the cursor advances across every examined row, so
/// each tick reads at most `limit` failed records instead of re-scanning the
/// whole set when a zero-result page cannot finalize the scan.
#[test]
fn postgres_retry_scan_pages_through_zero_progress_failures() {
    let Some((url, _schema)) = test_store_url() else {
        eprintln!(
            "CURVINE_TRANSFER_POSTGRES_URL is not set; skipping PostgreSQL zero-progress page test"
        );
        return;
    };
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        curvine_runtime::common::LocalTime::mills()
    );
    let job = transfer_job(&suffix, &format!("/postgres-retry-zero-progress/{suffix}"));
    let store = PostgresTransferStore::open(&url).unwrap();
    store
        .create_or_get_by_request_id_checked(job.clone())
        .unwrap();
    let now = curvine_runtime::common::LocalTime::mills() as i64;
    let lease = store
        .acquire_runnable_transfer("postgres-store-test", 60_000, now, 2)
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, job.job_id);

    let mut client = admin_client(&url).unwrap();
    for task_id in ["t-zero-1", "t-zero-2", "t-zero-3", "t-zero-4"] {
        let mut task = transfer_task(&job);
        task.task_id = task_id.to_string();
        task.state = TransferTaskState::Failed;
        task.updated_at = now;
        insert_task_row(&mut client, &task);
    }

    let requeue = |after_task_id: &str| {
        store
            .requeue_failed_tasks_with_progress(
                &job.job_id,
                job.run_id,
                &lease.owner,
                lease.lease_epoch,
                3,
                now,
                after_task_id,
                2,
            )
            .unwrap()
    };

    // Two rows per call; none of them is retryable (loaded_size = 0), but
    // each page still reports the last row it examined, so a full page of
    // unreachable candidates cannot stall the scan on its first chunk.
    let page = requeue("");
    assert_eq!(page.requeued, 0);
    assert_eq!(page.resume_after.as_deref(), Some("t-zero-2"));
    let page = requeue(page.resume_after.as_deref().unwrap());
    assert_eq!(page.requeued, 0);
    assert_eq!(page.resume_after.as_deref(), Some("t-zero-4"));
    let page = requeue(page.resume_after.as_deref().unwrap());
    assert_eq!(page.requeued, 0);
    assert_eq!(
        page.resume_after, None,
        "an exhausted scan is distinguishable from a full page"
    );
    assert_eq!(
        store.task_outcome(&job.job_id, job.run_id).unwrap().failed,
        4,
        "zero-progress failures stay failed when the scan cannot retry them"
    );
}
