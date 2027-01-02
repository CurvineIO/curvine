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

use super::TaskManager;
use crate::worker::task::{
    JobExecutor, JobFuture, JobPlugin, JobRegistry, ProgressReporter, ResourceClass, TaskContext,
    TaskExecCtx, TaskOutcome,
};
use curvine_config::ClusterConf;
use curvine_error::{FsError, FsResult};
use curvine_model::{
    TransferJobInfo, TransferKind, TransferTaskInfo, TransferTaskReportInfo, TransferTaskResult,
    WorkerTaskProgress, WorkerTaskState,
};
use curvine_net::net::NetUtils;
use curvine_proto::{transfer_service_server::TransferServiceServer, *};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
pub(super) struct ReportRecorder(
    pub(super) Arc<Mutex<Vec<TransferTaskReportRequest>>>,
    Option<Arc<FirstReportGate>>,
);

/// Holds the first report response until `release` is notified, so a test can
/// observe the task manager while a heartbeat is in flight.
#[derive(Default)]
pub(super) struct FirstReportGate {
    pub(super) arrived: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
    blocked: AtomicBool,
}

impl ReportRecorder {
    pub(super) fn holding_first_report() -> (Self, Arc<FirstReportGate>) {
        let gate = Arc::new(FirstReportGate::default());
        (Self(Default::default(), Some(gate.clone())), gate)
    }

    pub(super) async fn start(&self) -> (u16, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let service = TransferServiceServer::new(self.clone());
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        (port, server)
    }
}

#[tonic::async_trait]
impl transfer_service_server::TransferService for ReportRecorder {
    async fn report_transfer_task(
        &self,
        request: Request<TransferTaskReportRequest>,
    ) -> Result<Response<TransferTaskReportResponse>, Status> {
        let report = request.into_inner();
        // Simulate a rejected report to exercise the worker query fallback.
        let accepted = report.result_ref.is_none();
        self.0.lock().unwrap().push(report);
        if let Some(gate) = self.1.as_ref() {
            if !gate.blocked.swap(true, Ordering::AcqRel) {
                gate.arrived.notify_one();
                gate.release.notified().await;
            }
        }
        Ok(Response::new(TransferTaskReportResponse { accepted }))
    }

    async fn submit_transfer(
        &self,
        _: Request<SubmitTransferRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn submit_load_hints(
        &self,
        _: Request<SubmitLoadHintsRequest>,
    ) -> Result<Response<SubmitLoadHintsResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn get_transfer_status(
        &self,
        _: Request<GetTransferStatusRequest>,
    ) -> Result<Response<GetTransferStatusResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn retry_transfer(
        &self,
        _: Request<RetryTransferRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn list_transfers(
        &self,
        _: Request<ListTransfersRequest>,
    ) -> Result<Response<ListTransfersResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn list_transfer_tenants(
        &self,
        _: Request<ListTransferTenantsRequest>,
    ) -> Result<Response<ListTransferTenantsResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn watch_transfer(
        &self,
        _: Request<WatchTransferRequest>,
    ) -> Result<Response<WatchTransferResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }

    async fn cancel_transfer(
        &self,
        _: Request<CancelTransferRequest>,
    ) -> Result<Response<CancelTransferResponse>, Status> {
        Err(Status::unimplemented("report recorder"))
    }
}

pub(super) fn sample_task() -> TransferTaskInfo {
    TransferTaskInfo {
        job: TransferJobInfo {
            job_id: "job".into(),
            source_path: "source".into(),
            target_path: "target".into(),
            block_size: 4096,
            replicas: 1,
            storage_type: Default::default(),
            ttl_ms: 0,
            ttl_action: Default::default(),
            mount_info: Default::default(),
            create_time: 0,
            overwrite: None,
        },
        task_id: "task".into(),
        worker: Default::default(),
        source_path: "source".into(),
        target_path: "target".into(),
        create_time: 0,
        source_read_plan_json: String::new(),
        source_meta: Default::default(),
        transfer_report: Some(TransferTaskReportInfo {
            run_id: 1,
            attempt_id: 2,
            worker_id: 7,
            worker_session_id: "session".into(),
            report_target: String::new(),
            report_endpoints: Vec::new(),
        }),
    }
}

#[test]
fn report_with_and_without_result_roundtrip() {
    let rt = Arc::new(Runtime::single());
    let recorder = ReportRecorder::default();
    let (port, server_task) = rt.block_on(recorder.start());
    rt.block_on(async {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![format!("127.0.0.1:{port}")];
        conf.job.worker_max_inline_result_bytes = 2;
        let manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let task = manager.tasks.insert(sample_task());
        let reporter = manager.progress_reporter(task.clone()).unwrap();
        let query =
            |attempt, session| manager.query_transfer_task("job", "task", 1, attempt, session);

        reporter.report(task.progress(), None).await.unwrap();
        assert_eq!(query(2, "session").unwrap().1, None);

        let inline = TransferTaskResult::Inline(vec![0, 255]);
        let completed = WorkerTaskProgress {
            state: WorkerTaskState::Completed,
            ..task.progress()
        };
        reporter
            .report(completed.clone(), Some(inline.clone()))
            .await
            .unwrap();
        let (progress, result) = query(2, "session").unwrap();
        assert_eq!(progress.state, WorkerTaskState::Completed);
        assert_eq!(result, Some(inline));

        let reference = TransferTaskResult::Reference {
            reference: "cv:///results/task".into(),
            size: u64::MAX,
        };
        let err = reporter
            .report(completed, Some(reference.clone()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("report rejected"));
        assert_eq!(query(2, "session").unwrap().1, Some(reference.clone()));
        assert!(query(1, "session").is_none());
        assert!(query(2, "old-session").is_none());
        let mut next_attempt = sample_task();
        next_attempt.transfer_report.as_mut().unwrap().attempt_id = 3;
        manager.tasks.insert(next_attempt);
        assert!(query(2, "session").is_none());
        assert_eq!(query(3, "session").unwrap().1, None);
    });
    server_task.abort();
    let _ = rt.block_on(server_task);

    let reports = recorder.0.lock().unwrap();
    assert_eq!(reports.len(), 3);
    assert_eq!(reports[0].result_inline, None);
    assert_eq!(reports[0].result_ref, None);
    assert_eq!(reports[0].result_size, None);
    assert_eq!(reports[1].job_id, "job");
    assert_eq!(reports[1].run_id, 1);
    assert_eq!(reports[1].attempt_id, 2);
    assert_eq!(
        reports[1].state,
        TransferTaskStateProto::TransferTaskCompleted as i32
    );
    assert_eq!(
        reports[1].result_inline.as_deref(),
        Some([0, 255].as_slice())
    );
    assert_eq!(reports[1].result_size, Some(2));
    assert_eq!(reports[2].result_inline, None);
    assert_eq!(reports[2].result_ref.as_deref(), Some("cv:///results/task"));
    assert_eq!(reports[2].result_size, Some(u64::MAX));
}

#[test]
fn terminal_report_without_result_moves_the_retained_attempt_forward() {
    // A failed final report is recovered from the retained context, so a
    // plugin's terminal None report must move that context past the stale
    // pre-attempt state (#2929).
    let rt = Arc::new(Runtime::single());
    let recorder = ReportRecorder::default();
    let (port, server_task) = rt.block_on(recorder.start());
    rt.block_on(async {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![format!("127.0.0.1:{port}")];
        let manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let task = manager.tasks.insert(sample_task());
        let reporter = manager.progress_reporter(task.clone()).unwrap();
        let query =
            |attempt, session| manager.query_transfer_task("job", "task", 1, attempt, session);

        let failed = WorkerTaskProgress {
            state: WorkerTaskState::Failed,
            ..task.progress()
        };
        reporter.report(failed, None).await.unwrap();
        let (progress, result) = query(2, "session").unwrap();
        assert_eq!(progress.state, WorkerTaskState::Failed);
        assert_eq!(result, None);
    });
    server_task.abort();
}

#[test]
fn progress_only_completion_preserves_attempt_result() {
    for via_progress in [false, true] {
        let context = super::TaskContext::new(sample_task());
        let result = TransferTaskResult::Inline(vec![1]);
        context
            .publish_result(&context.progress(), result.clone())
            .unwrap();
        if via_progress {
            context.update_progress(1, 1, true);
        } else {
            context.update_state(WorkerTaskState::Completed, "completed");
        }
        let (progress, actual) = context.progress_with_result();
        assert_eq!(progress.state, WorkerTaskState::Completed);
        assert_eq!(actual, Some(result));
    }
}

#[test]
fn progress_without_result_publishes_the_terminal_snapshot() {
    let context = super::TaskContext::new(sample_task());
    let failed = WorkerTaskProgress {
        state: WorkerTaskState::Failed,
        ..context.progress()
    };
    context.publish_progress(&failed).unwrap();

    let (progress, result) = context.progress_with_result();
    assert_eq!(progress.state, WorkerTaskState::Failed);
    assert_eq!(result, None);
}

#[test]
fn stale_progress_without_result_is_rejected() {
    let context = super::TaskContext::new(sample_task());
    let stale = context.progress();
    // set_loaded_size bumps the retained update_time past the snapshot's.
    context.set_loaded_size(10);
    assert!(stale.update_time < context.progress().update_time);
    context.publish_progress(&stale).unwrap_err();
}

#[test]
fn progress_without_result_cannot_override_a_different_terminal_state() {
    let context = super::TaskContext::new(sample_task());
    context.update_state(WorkerTaskState::Completed, "completed");

    let failed = WorkerTaskProgress {
        state: WorkerTaskState::Failed,
        ..context.progress()
    };
    context.publish_progress(&failed).unwrap_err();
    assert_eq!(context.progress().state, WorkerTaskState::Completed);
}

#[test]
fn malformed_report_endpoints_reject_before_publishing_attempt() {
    let manager = TaskManager::with_rt(
        Arc::new(Runtime::single()),
        &ClusterConf::default(),
        "session",
    )
    .unwrap();
    let mut task = sample_task();
    task.transfer_report.as_mut().unwrap().report_endpoints = vec!["not-an-endpoint".into()];
    let result = manager
        .submit_task_with_kind(curvine_model::TransferKind::Load, task)
        .unwrap();
    assert!(!result.accepted);
    assert!(result
        .reject_reason
        .contains("Invalid transfer report endpoints"));
    assert!(!manager.tasks.contains("task"));
}

#[tokio::test]
async fn oversize_inline_result_is_rejected_on_worker() {
    let mut conf = ClusterConf::default();
    conf.job.worker_max_inline_result_bytes = 2;
    let manager = TaskManager::with_rt(Arc::new(Runtime::single()), &conf, "session").unwrap();
    let task = manager.tasks.insert(sample_task());
    let reporter = manager.progress_reporter(task.clone()).unwrap();
    let progress = WorkerTaskProgress {
        state: WorkerTaskState::Completed,
        ..task.progress()
    };
    let blank = reporter
        .report(
            progress.clone(),
            Some(TransferTaskResult::Reference {
                reference: "  ".into(),
                size: 0,
            }),
        )
        .await
        .unwrap_err();
    assert!(blank.to_string().contains("must not be blank"));
    let err = reporter
        .report(progress, Some(TransferTaskResult::Inline(vec![0; 3])))
        .await
        .unwrap_err();
    assert!(err
        .to_string()
        .contains("3 bytes, exceeding worker limit 2"));
    let (progress, result) = manager
        .query_transfer_task("job", "task", 1, 2, "session")
        .unwrap();
    assert_eq!(progress.state, WorkerTaskState::Pending);
    assert_eq!(result, None);
}

struct ErroringExecutor;

impl JobExecutor for ErroringExecutor {
    fn run(self: Box<Self>, _: TaskExecCtx) -> JobFuture {
        Box::pin(async { Err(FsError::common("plugin executor crashed")) })
    }
}

struct ErroringPlugin;

impl JobPlugin for ErroringPlugin {
    fn task_kinds(&self) -> Vec<TransferKind> {
        vec![TransferKind::Load]
    }

    fn name(&self) -> &'static str {
        "erroring-result-test-plugin"
    }

    fn resource_class(&self) -> ResourceClass {
        ResourceClass::Cpu
    }

    fn create_executor(
        &self,
        _task: Arc<TaskContext>,
        _reporter: ProgressReporter,
    ) -> FsResult<Box<dyn JobExecutor>> {
        Ok(Box::new(ErroringExecutor))
    }
}

#[test]
fn executor_error_is_reported_as_a_failed_attempt() {
    let rt = Arc::new(Runtime::single());
    let recorder = ReportRecorder::default();
    let (port, server_task) = rt.block_on(recorder.start());

    rt.block_on(async {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![format!("127.0.0.1:{port}")];
        let mut manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let mut registry = JobRegistry::new();
        registry.register(ErroringPlugin).unwrap();
        manager.registry = Arc::new(registry);

        let submitted = manager.submit_task(sample_task()).unwrap();
        assert!(
            submitted.accepted,
            "submit rejected: {}",
            submitted.reject_reason
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while recorder.0.lock().unwrap().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the failed attempt must be reported instead of dropped"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    server_task.abort();
    let _ = rt.block_on(server_task);

    let reports = recorder.0.lock().unwrap();
    assert_eq!(reports.len(), 1);
    let report = &reports[0];
    assert_eq!(report.job_id, "job");
    assert_eq!(report.run_id, 1);
    assert_eq!(report.attempt_id, 2);
    assert_eq!(
        report.state,
        TransferTaskStateProto::TransferTaskFailed as i32
    );
    assert!(
        report.progress.message.contains("plugin executor crashed"),
        "unexpected message: {}",
        report.progress.message
    );
}

#[test]
fn unconfirmed_failure_report_keeps_the_failed_attempt_queryable() {
    let rt = Arc::new(Runtime::single());
    let dead_port = NetUtils::get_available_port();
    let mut conf = ClusterConf::default();
    conf.transfer.endpoints = vec![format!("127.0.0.1:{dead_port}")];
    let mut manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
    let mut registry = JobRegistry::new();
    registry.register(ErroringPlugin).unwrap();
    manager.registry = Arc::new(registry);

    let submitted = manager.submit_task(sample_task()).unwrap();
    assert!(
        submitted.accepted,
        "submit rejected: {}",
        submitted.reject_reason
    );
    rt.block_on(async {
        // Run past the bounded initial delivery attempts (three tries with
        // backoff). No acknowledgement can arrive on a closed port, so the
        // attempt must be retained for scheduler probes instead of removed.
        tokio::time::sleep(Duration::from_millis(2500)).await;
    });

    let (progress, result) = manager
        .query_transfer_task("job", "task", 1, 2, "session")
        .expect("an unacknowledged failure report must keep the attempt queryable");
    assert_eq!(progress.state, WorkerTaskState::Failed);
    assert!(
        progress.message.contains("plugin executor crashed"),
        "unexpected message: {}",
        progress.message
    );
    assert_eq!(result, None);
}

struct CancelThenErrorExecutor {
    started: Arc<AtomicBool>,
}

impl JobExecutor for CancelThenErrorExecutor {
    fn run(self: Box<Self>, ctx: TaskExecCtx) -> JobFuture {
        Box::pin(async move {
            self.started.store(true, Ordering::Release);
            while !ctx.is_cancelled() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(FsError::common(
                "plugin executor stopped after cancellation",
            ))
        })
    }
}

struct CancelThenErrorPlugin(Arc<AtomicBool>);

impl JobPlugin for CancelThenErrorPlugin {
    fn task_kinds(&self) -> Vec<TransferKind> {
        vec![TransferKind::Load]
    }

    fn name(&self) -> &'static str {
        "cancel-then-error-test-plugin"
    }

    fn resource_class(&self) -> ResourceClass {
        ResourceClass::Cpu
    }

    fn create_executor(
        &self,
        _task: Arc<TaskContext>,
        _reporter: ProgressReporter,
    ) -> FsResult<Box<dyn JobExecutor>> {
        Ok(Box::new(CancelThenErrorExecutor {
            started: self.0.clone(),
        }))
    }
}

#[test]
fn executor_error_after_cancellation_reports_canceled() {
    let rt = Arc::new(Runtime::single());
    let dead_port = NetUtils::get_available_port();
    let mut conf = ClusterConf::default();
    conf.transfer.endpoints = vec![format!("127.0.0.1:{dead_port}")];
    let mut manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let mut registry = JobRegistry::new();
    registry
        .register(CancelThenErrorPlugin(started.clone()))
        .unwrap();
    manager.registry = Arc::new(registry);

    let submitted = manager.submit_task(sample_task()).unwrap();
    assert!(
        submitted.accepted,
        "submit rejected: {}",
        submitted.reject_reason
    );
    rt.block_on(async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !started.load(Ordering::Acquire) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the plugin executor did not start"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    manager.cancel_job("job").unwrap();
    rt.block_on(async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let state = manager
                .query_transfer_task("job", "task", 1, 2, "session")
                .map(|(progress, _)| progress.state);
            if state == Some(WorkerTaskState::Canceled) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the canceled attempt was never recorded: state={state:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let (progress, result) = manager
        .query_transfer_task("job", "task", 1, 2, "session")
        .expect("the canceled attempt stays queryable while its report is unacknowledged");
    assert_eq!(progress.state, WorkerTaskState::Canceled);
    assert!(
        !progress.message.contains("task executor failed"),
        "a canceled attempt must not be reported as failed: {}",
        progress.message
    );
    assert_eq!(result, None);
}

struct PublishThenErrorExecutor {
    task: Arc<TaskContext>,
    reporter: ProgressReporter,
}

impl JobExecutor for PublishThenErrorExecutor {
    fn run(self: Box<Self>, _: TaskExecCtx) -> JobFuture {
        Box::pin(async move {
            let progress = WorkerTaskProgress {
                state: WorkerTaskState::Completed,
                ..self.task.progress()
            };
            let result = TransferTaskResult::Reference {
                reference: "cv:///results/task".into(),
                size: 11,
            };
            // The recorder rejects reference results, so the plugin's own
            // final report fails after it has published the result locally.
            self.reporter.report(progress, Some(result)).await?;
            Ok(TaskOutcome::Completed.into())
        })
    }
}

struct PublishThenErrorPlugin;

impl JobPlugin for PublishThenErrorPlugin {
    fn task_kinds(&self) -> Vec<TransferKind> {
        vec![TransferKind::Load]
    }

    fn name(&self) -> &'static str {
        "publish-then-error-test-plugin"
    }

    fn resource_class(&self) -> ResourceClass {
        ResourceClass::Cpu
    }

    fn create_executor(
        &self,
        task: Arc<TaskContext>,
        reporter: ProgressReporter,
    ) -> FsResult<Box<dyn JobExecutor>> {
        Ok(Box::new(PublishThenErrorExecutor { task, reporter }))
    }
}

#[test]
fn completed_result_survives_a_failed_final_report() {
    let rt = Arc::new(Runtime::single());
    let recorder = ReportRecorder::default();
    let (port, server_task) = rt.block_on(recorder.start());

    rt.block_on(async {
        let mut conf = ClusterConf::default();
        conf.transfer.endpoints = vec![format!("127.0.0.1:{port}")];
        let mut manager = TaskManager::with_rt(rt.clone(), &conf, "session").unwrap();
        let mut registry = JobRegistry::new();
        registry.register(PublishThenErrorPlugin).unwrap();
        manager.registry = Arc::new(registry);

        let submitted = manager.submit_task(sample_task()).unwrap();
        assert!(
            submitted.accepted,
            "submit rejected: {}",
            submitted.reject_reason
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while recorder.0.lock().unwrap().len() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the fallback terminal report was not delivered"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    server_task.abort();
    let _ = rt.block_on(server_task);

    let reports = recorder.0.lock().unwrap();
    assert_eq!(
        reports.len(),
        2,
        "the plugin report and the fallback terminal report"
    );
    assert_eq!(
        reports[1].state,
        TransferTaskStateProto::TransferTaskCompleted as i32
    );
    assert_eq!(
        reports[1].result_ref.as_deref(),
        Some("cv:///results/task"),
        "the fallback report must carry the result the plugin published"
    );
    assert_eq!(reports[1].result_size, Some(11));
}
