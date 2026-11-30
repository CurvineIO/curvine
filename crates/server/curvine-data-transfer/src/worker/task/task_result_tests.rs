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
use curvine_config::ClusterConf;
use curvine_model::{
    TransferJobInfo, TransferTaskInfo, TransferTaskReportInfo, TransferTaskResult,
    WorkerTaskProgress, WorkerTaskState,
};
use curvine_proto::{transfer_service_server::TransferServiceServer, *};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
pub(super) struct ReportRecorder(pub(super) Arc<Mutex<Vec<TransferTaskReportRequest>>>);

impl ReportRecorder {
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
        Ok(Response::new(TransferTaskReportResponse { accepted }))
    }

    async fn submit_transfer(
        &self,
        _: Request<SubmitTransferRequest>,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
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
