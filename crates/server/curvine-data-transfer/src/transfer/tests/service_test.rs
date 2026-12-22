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

use std::sync::Arc;
use std::time::Instant;

use curvine_error::FsError;
use curvine_model::{
    FileStatus, StoragePolicy, StorageState, StorageType, TransferJobRecord, TransferKind,
    TransferState, TransferTaskRecord, TransferTaskState, TtlAction, WorkerAddress,
};
use curvine_proto::{
    SetTransferConcurrencyTargetRequest, SubmitTransferRequest, SyncTransferWorkerRequest,
    TransferConcurrencyRequest,
};

use super::service::{
    auto_repair_eligible, auto_repair_in_cooldown, cv_cache_target_needs_repair,
    task_matches_worker, TransferTaskFilter, AUTO_REPAIR_COOLDOWN_MS,
};
use super::{MemoryTransferStore, TransferService, TransferStore};
use crate::concurrency::{ConcurrencyController, ControllerConf};

fn load_submit_request(client_request_id: &str) -> SubmitTransferRequest {
    SubmitTransferRequest {
        kind: TransferKind::Load as i32,
        source_path: "s3://bucket/source".to_string(),
        target_path: "/cv/target".to_string(),
        client_request_id: client_request_id.to_string(),
        submitter: "test".to_string(),
        tenant: "default".to_string(),
        command: Vec::new(),
        protocol_version: Some(1),
    }
}

#[test]
fn kind_gate_blocks_until_enabled() {
    let store = Arc::new(MemoryTransferStore::new());
    let service =
        TransferService::new(store.clone()).with_enabled_kinds(vec![TransferKind::Export]);
    let req = load_submit_request("disabled-load");
    let err = service.clone().submit_transfer(req.clone()).unwrap_err();
    assert!(err
        .to_string()
        .contains("load is disabled by transfer.enabled_kinds"));
    assert_eq!(store.job_count(), 0);

    let unknown = SubmitTransferRequest {
        kind: i32::MAX,
        ..req.clone()
    };
    assert!(service
        .submit_transfer(unknown)
        .unwrap_err()
        .to_string()
        .contains("Invalid transfer kind"));
    let enabled_without_planner = service
        .clone()
        .with_enabled_kinds(vec![TransferKind::Load])
        .with_planner_registry(Arc::new(super::PlannerRegistry::new()));
    assert!(enabled_without_planner
        .submit_transfer(req.clone())
        .unwrap_err()
        .to_string()
        .contains("no transfer planner registered"));
    assert_eq!(store.job_count(), 0);

    let export = SubmitTransferRequest {
        kind: TransferKind::Export as i32,
        source_path: "/cv/source".into(),
        target_path: "s3://bucket/target".into(),
        client_request_id: "enabled-export".into(),
        ..req
    };
    assert_eq!(
        service.submit_transfer(export).unwrap().kind,
        TransferKind::Export
    );
    assert_eq!(store.job_count(), 1);
}

#[test]
fn disabled_kind_cannot_be_retried_but_remains_queryable() {
    let store = Arc::new(MemoryTransferStore::new());
    let service = TransferService::new(store.clone());
    let job = service
        .submit_transfer(load_submit_request("existing-load"))
        .unwrap();
    store.set_job_state(&job.job_id, TransferState::Failed);
    let disabled = service.with_enabled_kinds(Vec::new());
    assert_eq!(
        disabled.get_transfer(&job.job_id).unwrap().state,
        TransferState::Failed
    );
    let err = disabled.retry_transfer(&job.job_id).unwrap_err();
    assert!(err
        .to_string()
        .contains("load is disabled by transfer.enabled_kinds"));
    assert_eq!(store.job_count(), 1);
}

fn resubmit_same_request_keeps_job(state: TransferState) {
    let store = Arc::new(MemoryTransferStore::new());
    let service = TransferService::new(store.clone());
    let req = load_submit_request("stable-request");

    let first = service.submit_transfer(req.clone()).unwrap();
    store.set_job_state(&first.job_id, state);

    let second = service.submit_transfer(req).unwrap();
    assert_eq!(second.job_id, first.job_id);
    assert_eq!(second.state, state);
    assert_eq!(store.job_count(), 1);
}

fn file_status(is_complete: bool, ufs_mtime: i64, state: StorageState) -> FileStatus {
    FileStatus {
        is_complete,
        is_dir: false,
        storage_policy: StoragePolicy {
            storage_type: StorageType::Disk,
            ttl_ms: 0,
            ttl_action: TtlAction::None,
            ufs_mtime,
            state,
        },
        ..FileStatus::default()
    }
}

#[test]
fn auto_repair_cooldown_is_one_minute() {
    assert_eq!(AUTO_REPAIR_COOLDOWN_MS, 60_000);
}

#[test]
fn auto_repair_only_for_completed_or_partial_success_load() {
    assert!(auto_repair_eligible(
        TransferKind::Load,
        TransferState::Completed
    ));
    assert!(auto_repair_eligible(
        TransferKind::Load,
        TransferState::PartialSuccess
    ));
    assert!(!auto_repair_eligible(
        TransferKind::Load,
        TransferState::Failed
    ));
    assert!(!auto_repair_eligible(
        TransferKind::Load,
        TransferState::Canceled
    ));
    assert!(!auto_repair_eligible(
        TransferKind::Load,
        TransferState::Pending
    ));
    assert!(!auto_repair_eligible(
        TransferKind::Load,
        TransferState::Running
    ));
    assert!(!auto_repair_eligible(
        TransferKind::Export,
        TransferState::Completed
    ));
}

#[test]
fn auto_repair_cooldown_blocks_within_window_then_allows() {
    let first = 1_000_000_i64;
    assert!(auto_repair_in_cooldown(
        first,
        first + AUTO_REPAIR_COOLDOWN_MS - 1
    ));
    assert!(!auto_repair_in_cooldown(
        first,
        first + AUTO_REPAIR_COOLDOWN_MS
    ));
    // Same timestamp: elapsed 0 is still inside cooldown.
    assert!(auto_repair_in_cooldown(first, first));
}

#[test]
fn incomplete_cv_shell_needs_repair() {
    let status = file_status(false, 0, StorageState::Cv);
    assert!(cv_cache_target_needs_repair(&status));
}

#[test]
fn incomplete_with_nonzero_ufs_mtime_needs_repair() {
    let status = file_status(false, 1_700_000_000_000, StorageState::Cv);
    assert!(cv_cache_target_needs_repair(&status));
}

#[test]
fn healthy_both_cache_does_not_need_repair() {
    let status = file_status(true, 1_700_000_000_000, StorageState::Both);
    assert!(!cv_cache_target_needs_repair(&status));
}

#[test]
fn complete_but_zero_ufs_mtime_needs_repair() {
    let status = file_status(true, 0, StorageState::Both);
    assert!(cv_cache_target_needs_repair(&status));
}

#[test]
fn complete_ufs_only_without_cv_copy_needs_repair() {
    let status = file_status(true, 1_700_000_000_000, StorageState::Ufs);
    assert!(cv_cache_target_needs_repair(&status));
}

#[test]
fn directory_never_needs_repair() {
    let mut status = file_status(false, 0, StorageState::Cv);
    status.is_dir = true;
    assert!(!cv_cache_target_needs_repair(&status));
}

#[test]
fn submit_failed_load_does_not_auto_repair() {
    resubmit_same_request_keeps_job(TransferState::Failed);
}

#[test]
fn submit_canceled_load_does_not_auto_repair() {
    resubmit_same_request_keeps_job(TransferState::Canceled);
}

#[test]
fn submit_completed_load_without_cache_does_not_auto_repair() {
    resubmit_same_request_keeps_job(TransferState::Completed);
}

#[test]
fn submit_partial_success_load_without_cache_does_not_auto_repair() {
    resubmit_same_request_keeps_job(TransferState::PartialSuccess);
}

#[test]
fn planned_totals_and_completed_files_land_in_the_job_summary() {
    use super::TransferPlannedTasks;
    use super::TransferStore;
    use curvine_model::{
        TaskAttemptStart, TransferProgress, TransferTaskRecord, TransferTaskReport,
        TransferTaskState,
    };

    let store = Arc::new(MemoryTransferStore::new());
    let service = TransferService::new(store.clone());
    let submitted = service
        .submit_transfer(load_submit_request("counts-request"))
        .unwrap();
    let lease = store
        .acquire_runnable_transfer("test-owner", 60_000, 10, 64)
        .unwrap()
        .expect("pending transfer should be acquired");

    let task = TransferTaskRecord {
        job_id: submitted.job_id.clone(),
        run_id: submitted.run_id,
        task_id: "task-1".to_string(),
        attempt_id: 0,
        source_path: "s3://bucket/source/a".to_string(),
        target_path: "/cv/target/a".to_string(),
        worker_id: 0,
        worker_session_id: String::new(),
        source_read_plan_json: "{}".to_string(),
        report_target_json: String::new(),
        state: TransferTaskState::Pending,
        progress: TransferProgress::default(),
        spec_blob: Vec::new(),
        result_json: String::new(),
        retry_count: 0,
        attempt_started_at: 0,
        last_report_at: 0,
        stale_deadline_at: 0,
        updated_at: 10,
    };
    store.insert_tasks(vec![task]).unwrap();
    assert!(store
        .finish_planned_tasks(TransferPlannedTasks {
            job_id: submitted.job_id.clone(),
            run_id: submitted.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            tasks: Vec::new(),
            total_files: 1,
            total_size: 100,
            skipped_files: 2,
            skipped_size: 123,
            message: "planned".to_string(),
            now_ms: 11,
        })
        .unwrap());

    let job = store
        .get_transfer(&submitted.job_id)
        .unwrap()
        .expect("job must exist");
    assert_eq!(job.summary.total_files, 1);
    assert_eq!(job.summary.total_size, 100);
    assert_eq!(job.summary.loaded_files, 0);
    assert_eq!(job.summary.skipped_files, 2);
    assert_eq!(job.summary.skipped_size, 123);

    assert!(store
        .start_task_attempt(TaskAttemptStart {
            job_id: submitted.job_id.clone(),
            run_id: submitted.run_id,
            owner: lease.owner.clone(),
            lease_epoch: lease.lease_epoch,
            task_id: "task-1".to_string(),
            attempt_id: 1,
            worker_id: 7,
            worker_session_id: "session-1".to_string(),
            report_target_json: "{}".to_string(),
            now_ms: 12,
            stale_deadline_at: 100,
        })
        .unwrap());
    assert!(store
        .update_task_report(TransferTaskReport {
            job_id: submitted.job_id.clone(),
            run_id: submitted.run_id,
            task_id: "task-1".to_string(),
            attempt_id: 1,
            worker_id: 7,
            worker_session_id: "session-1".to_string(),
            state: TransferTaskState::Completed,
            progress: TransferProgress {
                loaded_size: 100,
                total_size: 100,
                update_time: 13,
                ..Default::default()
            },
            result_inline: None,
            result_ref: None,
            result_size: None,
            now_ms: 13,
            stale_deadline_at: 100,
        })
        .unwrap());

    let job = store
        .get_transfer(&submitted.job_id)
        .unwrap()
        .expect("job must exist");
    assert_eq!(job.summary.total_files, 1);
    assert_eq!(job.summary.total_size, 100);
    assert_eq!(job.summary.loaded_files, 1);
    assert_eq!(job.summary.loaded_size, 100);
}

fn service_without_budget() -> TransferService<MemoryTransferStore> {
    TransferService::new(Arc::new(MemoryTransferStore::new()))
}

fn service_with_budget() -> (
    Arc<ConcurrencyController>,
    TransferService<MemoryTransferStore>,
) {
    let controller = Arc::new(ConcurrencyController::new(
        ControllerConf::default(),
        "controller-1",
        Instant::now(),
    ));
    let service = service_without_budget().with_concurrency(Some(controller.clone()));
    (controller, service)
}

fn sync_report() -> SyncTransferWorkerRequest {
    SyncTransferWorkerRequest {
        worker_id: Some(7),
        worker_session_id: Some("session-1".to_string()),
        seq: Some(1),
        ..Default::default()
    }
}

/// `worker_id`, `worker_session_id` and `seq` are `optional` on the wire and
/// mandatory to the service: a report without one is refused, by a service
/// that runs no budget too, and reaches no ledger.
#[test]
fn a_worker_report_without_its_identity_is_refused() {
    let (controller, with_budget) = service_with_budget();
    let without_budget = service_without_budget();

    type Strip = fn(&mut SyncTransferWorkerRequest);
    let cases: [(&str, Strip); 3] = [
        ("worker_id", |report| report.worker_id = None),
        ("worker_session_id", |report| {
            report.worker_session_id = None
        }),
        ("seq", |report| report.seq = None),
    ];
    for (field, strip) in cases {
        let mut report = sync_report();
        strip(&mut report);
        for service in [&with_budget, &without_budget] {
            let err = service.sync_worker(report.clone()).unwrap_err();
            assert!(matches!(err, FsError::InvalidArgument(_)), "{field}: {err}");
            assert!(
                err.to_string()
                    .contains(&format!("SyncTransferWorkerRequest is missing {field}")),
                "{field}: {err}"
            );
        }
    }
    assert_eq!(controller.snapshot(Instant::now()).workers, 0);

    // The same report with its identity is booked and answered.
    let answer = with_budget.sync_worker(sync_report()).unwrap();
    assert_eq!(answer.managed, Some(true));
    assert_eq!(controller.snapshot(Instant::now()).workers, 1);
    let answer = without_budget.sync_worker(sync_report()).unwrap();
    assert_eq!(answer.managed, Some(false));
}

/// Readers refuse a status without `enabled`, so the service sends it also
/// when it is false. It is a boolean in the JSON of the REST API and of
/// `cv transfer concurrency --format json`, which print this message.
#[test]
fn a_budget_status_always_says_whether_the_budget_is_on() {
    let (_controller, with_budget) = service_with_budget();
    for (service, enabled) in [(with_budget, true), (service_without_budget(), false)] {
        let status = service
            .concurrency_status(TransferConcurrencyRequest::default())
            .unwrap();
        assert_eq!(status.enabled, Some(enabled));
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json["enabled"], serde_json::json!(enabled));
    }
}

const MIB: i64 = 1024 * 1024;

fn range_request(min_mib: Option<i64>, max_mib: Option<i64>) -> TransferConcurrencyRequest {
    TransferConcurrencyRequest {
        min_inflight_bytes: min_mib.map(|mib| mib * MIB),
        max_inflight_bytes: max_mib.map(|mib| mib * MIB),
        ..Default::default()
    }
}

/// Both ends of the budget range are limits like the others. A range that
/// cannot be is refused, with everything else the request asked for.
#[test]
fn the_budget_range_is_changed_through_the_limits_request() {
    let (controller, service) = service_with_budget();
    let status = service
        .concurrency_status(range_request(Some(128), Some(1024)))
        .unwrap();
    assert_eq!(
        (
            status.min_inflight_bytes,
            status.target_bytes,
            status.max_inflight_bytes
        ),
        (Some(128 * MIB), Some(128 * MIB), Some(1024 * MIB))
    );

    let cases = [
        (
            range_request(Some(0), None),
            "min_inflight_bytes must be greater than 0",
        ),
        (
            range_request(None, Some(0)),
            "max_inflight_bytes must be greater than 0",
        ),
        (range_request(Some(2048), None), "0 < min <= max"),
        // An upper end below the low end is refused, not raised to it.
        (range_request(None, Some(64)), "0 < min <= max"),
    ];
    for (request, message) in cases {
        let request = TransferConcurrencyRequest {
            max_connections: Some(9),
            ..request
        };
        let err = service.concurrency_status(request.clone()).unwrap_err();
        assert!(
            matches!(err, FsError::InvalidArgument(_)),
            "{request:?}: {err}"
        );
        assert!(err.to_string().contains(message), "{request:?}: {err}");
        let snapshot = controller.snapshot(Instant::now());
        assert_eq!(
            (snapshot.min_bytes, snapshot.max_bytes),
            (128 * MIB, 1024 * MIB)
        );
        assert_eq!(snapshot.max_connections, 0);
    }

    // A service that runs no budget has no range to change, and says so.
    let err = service_without_budget()
        .concurrency_status(range_request(Some(128), None))
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidArgument(_)), "{err}");
    assert!(err.to_string().contains("is not enabled"), "{err}");
}

/// `target_bytes` is `optional` on the wire and mandatory to the service,
/// and a service that runs no budget answers a request to set one with an
/// error, never with a status that could pass for success.
#[test]
fn setting_the_budget_by_hand_is_checked_where_it_arrives() {
    let (controller, with_budget) = service_with_budget();
    let without_budget = service_without_budget();
    let target = |bytes: i64| SetTransferConcurrencyTargetRequest {
        target_bytes: Some(bytes),
    };
    let refused = |answer: curvine_error::FsResult<_>, message: &str| {
        let err: FsError = answer.map(|_| ()).unwrap_err();
        assert!(matches!(err, FsError::InvalidArgument(_)), "{err}");
        assert!(err.to_string().contains(message), "{err}");
    };

    for service in [&with_budget, &without_budget] {
        refused(
            service.set_concurrency_target(SetTransferConcurrencyTargetRequest::default()),
            "SetTransferConcurrencyTargetRequest is missing target_bytes",
        );
    }
    refused(
        without_budget.set_concurrency_target(target(128 * MIB)),
        "is not enabled",
    );
    // ControllerConf::default() probes in 64 MiB..64 GiB.
    refused(
        with_budget.set_concurrency_target(target(MIB)),
        "outside the budget range 67108864..68719476736 bytes",
    );
    assert_eq!(controller.snapshot(Instant::now()).target_bytes, 64 * MIB);

    // Inside the range: the answer is the status after the change.
    let status = with_budget
        .set_concurrency_target(target(128 * MIB))
        .unwrap()
        .status
        .expect("the answer carries the status");
    assert_eq!(status.enabled, Some(true));
    assert_eq!(status.target_bytes, Some(128 * MIB));
    assert_eq!(
        status,
        with_budget
            .concurrency_status(TransferConcurrencyRequest::default())
            .unwrap()
    );
}

#[cfg(feature = "transfer-store-postgres")]
#[path = "../../../tests/common/pg_schema.rs"]
pub(super) mod pg_schema;

#[cfg(feature = "transfer-server")]
#[test]
fn batch_hint_rpc_shares_a_manifest_and_rejects_stale_or_invalid_hints() {
    use super::cluster_cache::ClusterSnapshot;
    use super::{
        ClusterMetadataCache, LoadBatchStore, PostgresTransferStore, TransferHandler, TransferStore,
    };
    use curvine_client_core::file::CurvineFileSystem;
    use curvine_config::ClusterConf;
    use curvine_fs_api::RpcCode;
    use curvine_model::{MountInfo, TransferCommand};
    use curvine_proto::{SubmitLoadHintsRequest, SubmitLoadHintsResponse};
    use curvine_rpc::{handler::MessageHandler, message::Builder};
    use curvine_runtime::runtime::Runtime;
    use std::time::Duration;

    let Some((url, _schema)) = pg_schema::test_store_url() else {
        return;
    };
    let store = Arc::new(PostgresTransferStore::open(&url).unwrap());
    store.configure(true).unwrap();
    let rt = Arc::new(Runtime::single());
    let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
    let cache = ClusterMetadataCache::new(fs);
    let mount = MountInfo {
        cv_path: "/cache".into(),
        ufs_path: "s3://bucket/data".into(),
        mount_id: 42,
        auto_cache: true,
        ..Default::default()
    };
    cache.set_test_snapshot(ClusterSnapshot {
        mounts: vec![mount.clone()],
        ..Default::default()
    });
    let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(30))
        .with_batch_load(true, 2, 16);
    let mut cmd = TransferCommand {
        kind: TransferKind::Load,
        source_path: mount.ufs_path.clone(),
        target_path: mount.cv_path.clone(),
        client_request_id: "manifest".into(),
        submitter: "curvine-cli".into(),
        files: vec!["one".into()],
        ..Default::default()
    };
    cmd.set_overwrite(true);
    let job = service
        .submit_transfer(SubmitTransferRequest {
            source_path: cmd.source_path.clone(),
            target_path: cmd.target_path.clone(),
            kind: cmd.kind as i32,
            submitter: cmd.submitter.clone(),
            tenant: cmd.tenant.clone(),
            client_request_id: cmd.client_request_id.clone(),
            command: serde_json::to_vec(&cmd).unwrap(),
            protocol_version: Some(2),
        })
        .unwrap();
    let handler = TransferHandler::new(service);
    let hints = SubmitLoadHintsRequest {
        request_id: "hints".into(),
        mount_id: 42,
        source_root: mount.ufs_path.clone(),
        target_root: mount.cv_path.clone(),
        mount_fingerprint: mount.load_hint_fingerprint().unwrap(),
        sources: vec!["s3://bucket/data/one".into(), "s3://other/outside".into()],
    };
    let send = |req| -> curvine_error::FsResult<SubmitLoadHintsResponse> {
        let msg = Builder::new()
            .code(RpcCode::SubmitLoadHints)
            .proto_header(req)
            .build();
        Ok(handler.handle(&msg)?.parse_header()?)
    };
    for _ in 0..2 {
        let rep = send(hints.clone()).unwrap();
        assert!(rep.results[0].accepted);
        assert!(!rep.results[1].accepted);
    }
    let mut old = hints;
    old.mount_fingerprint = "obsolete".into();
    assert!(send(old).is_err());
    for _ in 0..3 {
        store.advance(2).unwrap();
    }
    store.request_cancel(&job.job_id, 1, 5000).unwrap();
    store.advance(2).unwrap();
    let work = store.claim(60000, 3, 2).unwrap();
    assert_eq!(work.len(), 1);
    assert_eq!(work[0].job.target_path, "/cache/one");
    assert!(store.claim(60000, 3, 2).unwrap().is_empty());
}

fn filtered_task(
    job: &TransferJobRecord,
    index: usize,
    file: &str,
    state: TransferTaskState,
    worker_id: u32,
) -> TransferTaskRecord {
    let mut task = super::store_test::task(job);
    task.task_id = format!("{}_task_{}", job.job_id, index);
    task.source_path = format!("file:///source/{file}");
    task.target_path = format!("/target/{file}");
    task.state = state;
    task.worker_id = worker_id;
    task.worker_session_id = format!("session-{worker_id}");
    task
}

#[test]
fn task_page_filters_by_path_state_and_worker() {
    let store = Arc::new(MemoryTransferStore::new());
    let service = TransferService::new(store.clone());
    let job = super::store_test::job(TransferKind::Load);
    store.create_or_get_by_request_id(job.clone()).unwrap();
    store
        .insert_tasks(vec![
            filtered_task(&job, 0, "dt=2026-01/a.bin", TransferTaskState::Completed, 7),
            filtered_task(&job, 1, "dt=2026-01/b.bin", TransferTaskState::Failed, 7),
            filtered_task(&job, 2, "dt=2026-02/c.bin", TransferTaskState::Failed, 9),
            filtered_task(&job, 3, "other/d.bin", TransferTaskState::Running, 9),
        ])
        .unwrap();

    let status = |filter: TransferTaskFilter| {
        service
            .get_transfer_status_with_workers("job-1", Some(50), None, &filter)
            .unwrap()
    };

    // Path is a case-insensitive substring of source or target.
    let (_, counts, tasks, _, workers) = status(TransferTaskFilter {
        path: Some("DT=2026-02".into()),
        ..Default::default()
    });
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_id, "job-1_task_2");
    // Summary stays job-wide even though the page is filtered.
    assert_eq!(counts.completed, 1);
    assert_eq!(counts.failed, 2);
    assert_eq!(counts.running, 1);
    // Worker facets cover the whole job, deduplicated by worker id.
    assert_eq!(
        workers
            .iter()
            .map(|worker| worker.worker_id)
            .collect::<Vec<_>>(),
        vec![7, 9]
    );

    let (_, counts, tasks, _, _) = status(TransferTaskFilter {
        state: Some(TransferTaskState::Failed),
        ..Default::default()
    });
    assert_eq!(tasks.len(), 2);
    assert_eq!(counts.failed, 2);

    let (_, _, tasks, _, _) = status(TransferTaskFilter {
        worker: Some("9".into()),
        ..Default::default()
    });
    assert_eq!(tasks.len(), 2);
    assert!(tasks.iter().all(|task| task.worker_id == 9));

    let (_, _, tasks, _, _) = status(TransferTaskFilter {
        path: Some("dt=2026-01".into()),
        state: Some(TransferTaskState::Failed),
        worker: Some("7".into()),
    });
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_id, "job-1_task_1");
}

#[test]
fn filtered_task_page_paginates_over_matches_only() {
    let store = Arc::new(MemoryTransferStore::new());
    let service = TransferService::new(store.clone());
    let job = super::store_test::job(TransferKind::Load);
    store.create_or_get_by_request_id(job.clone()).unwrap();
    store
        .insert_tasks(vec![
            filtered_task(&job, 0, "hit/a.bin", TransferTaskState::Failed, 7),
            filtered_task(&job, 1, "miss/b.bin", TransferTaskState::Completed, 7),
            filtered_task(&job, 2, "hit/c.bin", TransferTaskState::Failed, 7),
            filtered_task(&job, 3, "miss/d.bin", TransferTaskState::Completed, 7),
            filtered_task(&job, 4, "hit/e.bin", TransferTaskState::Failed, 7),
        ])
        .unwrap();

    let filter = TransferTaskFilter {
        path: Some("hit".into()),
        state: Some(TransferTaskState::Failed),
        ..Default::default()
    };
    let (_, _, first, token, _) = service
        .get_transfer_status_with_workers("job-1", Some(2), None, &filter)
        .unwrap();
    assert_eq!(
        first
            .iter()
            .map(|task| task.task_id.as_str())
            .collect::<Vec<_>>(),
        vec!["job-1_task_0", "job-1_task_2"]
    );
    let token = token.expect("filtered task page must continue");

    let (_, _, second, token, _) = service
        .get_transfer_status_with_workers("job-1", Some(2), Some(token), &filter)
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].task_id, "job-1_task_4");
    assert!(token.is_none());
}

#[test]
fn numeric_worker_filter_matches_the_id_exactly() {
    let job = super::store_test::job(TransferKind::Load);
    let mut task = filtered_task(&job, 0, "a.bin", TransferTaskState::Running, 12);
    task.worker_session_id = "7f3c2a10-0000-4000-8000-000000000000".to_string();
    let address = WorkerAddress {
        worker_id: 12,
        hostname: "host-7".to_string(),
        ip_addr: "192.0.2.7".to_string(),
        rpc_port: 8997,
        ..Default::default()
    };

    // A numeric filter is an exact worker id: its digits must not leak into a
    // neighbour's session, hostname or address.
    assert!(task_matches_worker(&task, "12", Some(&address)));
    assert!(!task_matches_worker(&task, "7", Some(&address)));
    assert!(!task_matches_worker(&task, "1", Some(&address)));

    // Any other value still searches the session, hostname and ip:port.
    assert!(task_matches_worker(&task, "7f3c", Some(&address)));
    assert!(task_matches_worker(&task, "host-7", Some(&address)));
    assert!(task_matches_worker(&task, "192.0", Some(&address)));
    assert!(task_matches_worker(&task, "192.0.2.7:8997", Some(&address)));
    assert!(!task_matches_worker(&task, "host-8", Some(&address)));
}

#[test]
fn worker_id_filter_does_not_pick_up_a_neighbours_rows() {
    use std::time::Duration;

    use curvine_client_core::file::CurvineFileSystem;
    use curvine_config::ClusterConf;
    use curvine_model::WorkerInfo;
    use curvine_runtime::runtime::AsyncRuntime;

    use super::cluster_cache::ClusterSnapshot;
    use super::ClusterMetadataCache;

    let worker = |worker_id: u32, hostname: &str, ip_addr: &str, rpc_port: u32| {
        WorkerInfo::new(
            WorkerAddress {
                worker_id,
                hostname: hostname.to_string(),
                ip_addr: ip_addr.to_string(),
                rpc_port,
                ..Default::default()
            },
            1,
        )
    };
    let store = Arc::new(MemoryTransferStore::new());
    let rt = Arc::new(AsyncRuntime::single());
    let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
    let cache = ClusterMetadataCache::new(fs);
    cache.set_snapshot_for_test(ClusterSnapshot {
        version: 1,
        mounts: Vec::new(),
        workers: vec![
            worker(7, "host-7", "192.0.2.7", 8997),
            worker(12, "host-12", "192.0.2.12", 8998),
        ],
        updated_at: 1,
    });
    let service = TransferService::with_cache(store.clone(), cache, Duration::from_secs(60));
    let job = super::store_test::job(TransferKind::Load);
    store.create_or_get_by_request_id(job.clone()).unwrap();
    let mut seven = filtered_task(&job, 0, "seven.bin", TransferTaskState::Running, 7);
    seven.worker_session_id = "7f3c-7bc0-7000-8000-000000000007".to_string();
    let mut twelve = filtered_task(&job, 1, "twelve.bin", TransferTaskState::Running, 12);
    twelve.worker_session_id = "12ab-12c0-1200-8000-000000000012".to_string();
    store.insert_tasks(vec![seven, twelve]).unwrap();

    let filtered = |worker: &str| {
        service
            .get_transfer_status_with_workers(
                "job-1",
                Some(50),
                None,
                &TransferTaskFilter {
                    worker: Some(worker.to_string()),
                    ..Default::default()
                },
            )
            .unwrap()
            .2
    };

    // Selecting worker 7 must not drag in worker 12's task just because its
    // session, hostname or address contains the digit.
    let tasks = filtered("7");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_id, "job-1_task_0");

    let tasks = filtered("12");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].task_id, "job-1_task_1");
}
