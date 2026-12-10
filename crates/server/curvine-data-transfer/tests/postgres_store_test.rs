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
    AsyncPostgresWorker, PostgresTransferStore, SchedulingPriority, TransferPlanBatch,
    TransferPlannedTasks, TransferRequeueUpdate, TransferService, TransferStore,
    TransferStoreBackend, TransferTaskOutcome,
};
use curvine_model::{
    TaskAttemptStart, TransferJobRecord, TransferKind, TransferProgress, TransferState,
    TransferTaskRecord, TransferTaskReport, TransferTaskState,
};
use native_tls::TlsConnector;
use postgres::{Client, Config};
use postgres_native_tls::MakeTlsConnector;
use std::str::FromStr;
use std::sync::Arc;

struct TestSchema {
    url: String,
    name: String,
}

impl Drop for TestSchema {
    fn drop(&mut self) {
        let url = self.url.clone();
        let name = self.name.clone();
        let _ = std::thread::spawn(move || {
            if let Ok(mut client) = admin_client(&url) {
                let _ = client.batch_execute(&format!("drop schema if exists {name} cascade"));
            }
        })
        .join();
    }
}

fn admin_client(url: &str) -> Result<Client, Box<dyn std::error::Error>> {
    let config = Config::from_str(url)?;
    let tls = TlsConnector::new()?;
    Ok(config.connect(MakeTlsConnector::new(tls))?)
}

fn test_store_url() -> Option<(String, TestSchema)> {
    let url = std::env::var("CURVINE_TRANSFER_POSTGRES_URL").ok()?;
    let name = format!("curvine_transfer_test_{}", uuid::Uuid::new_v4().simple());
    let mut client = admin_client(&url).unwrap();
    client
        .batch_execute(&format!("create schema {name}"))
        .unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let store_url = format!("{url}{separator}options=-c%20search_path%3D{name}");
    Some((store_url, TestSchema { url, name }))
}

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
            )
            .unwrap(),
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
            )
            .unwrap(),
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

    store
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
