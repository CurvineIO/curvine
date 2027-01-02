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

use std::time::Duration;

use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_model::{TransferKind, TransferTaskInfo};
use curvine_proto::worker_control_service_client::WorkerControlServiceClient;
use curvine_proto::*;
use curvine_rpc::client::RpcClient;
use curvine_runtime::common::SerdeUtils;
use curvine_runtime::common::Utils;
use prost::Message as PMessage;
use tonic::transport::Channel;

/// Build the bincode worker request for a Load/Export task.
///
/// The kind travels with the payload: the worker dispatches on it, so a
/// hard-coded Load would send an Export task to the Load plugin.
#[allow(dead_code)] // reached through the LoadExportPlanner payload builder
pub(crate) fn legacy_load_task_request(
    kind: TransferKind,
    task: &TransferTaskInfo,
) -> FsResult<SubmitTaskRequest> {
    Ok(SubmitTaskRequest {
        task_type: kind.into(),
        task_command: SerdeUtils::serialize(task)?,
    })
}

#[derive(Clone)]
pub struct JobWorkerClient {
    client: WorkerTransport,
    timeout: Duration,
}

#[derive(Clone)]
enum WorkerTransport {
    Grpc(Channel),
    Orpc(RpcClient),
}

impl JobWorkerClient {
    pub fn with_orpc(client: RpcClient, timeout: Duration) -> Self {
        Self {
            client: WorkerTransport::Orpc(client),
            timeout,
        }
    }

    /// Wraps an already-connected gRPC channel as a worker client.
    pub fn with_grpc(channel: Channel, timeout: Duration) -> Self {
        Self {
            client: WorkerTransport::Grpc(channel),
            timeout,
        }
    }

    pub async fn connect_grpc(host: &str, port: u16, timeout: Duration) -> FsResult<Self> {
        Self::connect_grpc_with_config(host, port, timeout, &Default::default()).await
    }

    pub async fn connect_grpc_with_config(
        host: &str,
        port: u16,
        timeout: Duration,
        grpc: &curvine_rpc::grpc::GrpcConfig,
    ) -> FsResult<Self> {
        let uri = grpc.uri(host, port);
        let tls = grpc
            .client_tls(host)
            .map_err(|e| curvine_error::FsError::common(e.to_string()))?;
        let transport = curvine_rpc::grpc::TransportConfig {
            connect_timeout: timeout,
            request_timeout: Some(timeout),
            ..Default::default()
        };
        let endpoint = transport
            .endpoint(uri, tls.as_ref())
            .map_err(|e| curvine_error::FsError::common(e.to_string()))?;
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| curvine_error::FsError::io(std::io::Error::other(e)))?;
        Ok(Self::with_grpc(channel, timeout))
    }

    pub async fn rpc<T, R>(&self, code: RpcCode, header: T) -> FsResult<R>
    where
        T: PMessage + Default,
        R: PMessage + Default,
    {
        {
            let channel = match &self.client {
                WorkerTransport::Orpc(client) => {
                    return curvine_rpc::RpcUtils::proto_rpc(client, self.timeout, code, header)
                        .await
                }
                WorkerTransport::Grpc(channel) => channel.clone(),
            };
            let mut client = WorkerControlServiceClient::new(channel)
                .max_decoding_message_size(curvine_rpc::grpc::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(curvine_rpc::grpc::MAX_MESSAGE_BYTES);
            let bytes = header.encode_to_vec();
            let id = Utils::req_id();
            macro_rules! call {
                ($method:ident, $request:ty) => {{
                    let request = <$request>::decode(bytes.as_slice())
                        .map_err(|e| curvine_error::FsError::common(e.to_string()))?;
                    let mut request = tonic::Request::new(request);
                    curvine_rpc::grpc::set_request_id(&mut request, id);
                    let response = tokio::time::timeout(self.timeout, client.$method(request))
                        .await
                        .map_err(|e| {
                            curvine_error::FsError::io(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                e,
                            ))
                        })?
                        .map_err(curvine_error::grpc::from_status)?
                        .into_inner();
                    R::decode(response.encode_to_vec().as_slice())
                        .map_err(|e| curvine_error::FsError::common(e.to_string()))
                }};
            }
            match code {
                RpcCode::SubmitTask => call!(submit_task, SubmitTaskRequest),
                RpcCode::CancelJob => call!(cancel_job, CancelJobRequest),
                RpcCode::QueryTransferTask => {
                    call!(query_transfer_task, QueryTransferTaskRequest)
                }
                RpcCode::PrepareReplication => {
                    call!(prepare_replication, PrepareReplicationRequest)
                }
                RpcCode::ReconcileReplication => {
                    call!(reconcile_replication, ReconcileReplicationRequest)
                }
                RpcCode::SubmitBlockReplicationJob => {
                    call!(submit_block_replication_job, SubmitBlockReplicationRequest)
                }
                RpcCode::SubmitFencedReplication => {
                    call!(submit_fenced_replication, SubmitBlockReplicationRequest)
                }
                _ => Err(curvine_error::FsError::unsupported(format!(
                    "unsupported worker control RPC: {code}"
                ))),
            }
        }
    }

    pub async fn submit_task_response(
        &self,
        request: SubmitTaskRequest,
    ) -> FsResult<SubmitTaskResponse> {
        self.rpc(RpcCode::SubmitTask, request).await
    }

    pub async fn cancel_job(&self, job_id: impl AsRef<str>) -> FsResult<()> {
        let request = CancelJobRequest {
            job_id: job_id.as_ref().to_string(),
        };

        let _: CancelJobResponse = self.rpc(RpcCode::CancelJob, request).await?;
        Ok(())
    }

    pub async fn query_transfer_task(
        &self,
        job_id: impl AsRef<str>,
        run_id: u64,
        task_id: impl AsRef<str>,
        attempt_id: u64,
        worker_session_id: impl AsRef<str>,
    ) -> FsResult<QueryTransferTaskResponse> {
        let request = QueryTransferTaskRequest {
            job_id: job_id.as_ref().to_string(),
            run_id,
            task_id: task_id.as_ref().to_string(),
            attempt_id,
            worker_session_id: worker_session_id.as_ref().to_string(),
        };

        self.rpc(RpcCode::QueryTransferTask, request).await
    }
}

#[cfg(test)]
pub(crate) mod grpc_tests {
    use super::*;
    use curvine_proto::worker_control_service_server::{
        WorkerControlService, WorkerControlServiceServer,
    };
    use tonic::{Request, Response, Status};

    type OnQuery = Box<
        dyn Fn(QueryTransferTaskRequest) -> Result<QueryTransferTaskResponse, Status> + Send + Sync,
    >;

    struct FakeWorker {
        on_submit: Box<dyn Fn(SubmitTaskRequest) -> SubmitTaskResponse + Send + Sync>,
        on_query: Option<OnQuery>,
    }

    #[tonic::async_trait]
    impl WorkerControlService for FakeWorker {
        async fn submit_task(
            &self,
            request: Request<SubmitTaskRequest>,
        ) -> Result<Response<SubmitTaskResponse>, Status> {
            curvine_rpc::grpc::request_id(&request)?;
            Ok(Response::new((self.on_submit)(request.into_inner())))
        }
        async fn query_transfer_task(
            &self,
            request: Request<QueryTransferTaskRequest>,
        ) -> Result<Response<QueryTransferTaskResponse>, Status> {
            let on_query = self
                .on_query
                .as_ref()
                .ok_or_else(|| Status::unimplemented("unused"))?;
            curvine_rpc::grpc::request_id(&request)?;
            on_query(request.into_inner()).map(Response::new)
        }
        async fn cancel_job(
            &self,
            _: Request<CancelJobRequest>,
        ) -> Result<Response<CancelJobResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn submit_block_replication_job(
            &self,
            _: Request<SubmitBlockReplicationRequest>,
        ) -> Result<Response<SubmitBlockReplicationResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn submit_fenced_replication(
            &self,
            request: Request<SubmitBlockReplicationRequest>,
        ) -> Result<Response<SubmitBlockReplicationResponse>, Status> {
            curvine_rpc::grpc::request_id(&request)?;
            let request = request.into_inner();
            assert_eq!(request.target_token.as_deref(), Some("token"));
            Ok(Response::new(SubmitBlockReplicationResponse {
                success: true,
                message: None,
                attempt_id: request.attempt_id,
            }))
        }
        async fn prepare_replication(
            &self,
            request: Request<PrepareReplicationRequest>,
        ) -> Result<Response<PrepareReplicationResponse>, Status> {
            curvine_rpc::grpc::request_id(&request)?;
            assert_eq!(request.get_ref().attempt_id, "attempt");
            Ok(Response::new(PrepareReplicationResponse {
                token: "token".into(),
            }))
        }
        async fn reconcile_replication(
            &self,
            request: Request<ReconcileReplicationRequest>,
        ) -> Result<Response<ReconcileReplicationResponse>, Status> {
            curvine_rpc::grpc::request_id(&request)?;
            assert_eq!(request.get_ref().attempt_id, "attempt");
            Ok(Response::new(ReconcileReplicationResponse {
                storage_type: None,
            }))
        }
    }

    pub(crate) async fn start_test_worker(
        on_submit: impl Fn(SubmitTaskRequest) -> SubmitTaskResponse + Send + Sync + 'static,
    ) -> (
        u16,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        serve_fake_worker(FakeWorker {
            on_submit: Box::new(on_submit),
            on_query: None,
        })
        .await
    }

    /// A worker that answers QueryTransferTask with `on_query` (an `Err` is
    /// returned to the caller as the RPC status) and rejects task submissions.
    pub(crate) async fn start_test_query_worker(
        on_query: impl Fn(QueryTransferTaskRequest) -> Result<QueryTransferTaskResponse, Status>
            + Send
            + Sync
            + 'static,
    ) -> (
        u16,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        serve_fake_worker(FakeWorker {
            on_submit: Box::new(|_| panic!("unexpected task submission")),
            on_query: Some(Box::new(on_query)),
        })
        .await
    }

    async fn serve_fake_worker(
        worker: FakeWorker,
    ) -> (
        u16,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(WorkerControlServiceServer::new(worker))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });
        (port, stop_tx, server)
    }

    #[tokio::test]
    async fn replication_control_calls_use_typed_grpc_and_request_ids() {
        let (port, stop_tx, server) =
            start_test_worker(|_| panic!("unexpected task submission")).await;
        let client = JobWorkerClient::connect_grpc("127.0.0.1", port, Duration::from_secs(2))
            .await
            .unwrap();
        let prepared: PrepareReplicationResponse = client
            .rpc(
                RpcCode::PrepareReplication,
                PrepareReplicationRequest {
                    block_id: 9,
                    attempt_id: "attempt".into(),
                    target_session_id: "session".into(),
                    lifetime_ms: 1000,
                },
            )
            .await
            .unwrap();
        let submitted: SubmitBlockReplicationResponse = client
            .rpc(
                RpcCode::SubmitFencedReplication,
                SubmitBlockReplicationRequest {
                    block_id: 9,
                    target_worker_info: WorkerAddressProto::default(),
                    attempt_id: Some("attempt".into()),
                    target_token: Some(prepared.token),
                    job_timeout_ms: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(submitted.attempt_id.as_deref(), Some("attempt"));
        let reconciled: ReconcileReplicationResponse = client
            .rpc(
                RpcCode::ReconcileReplication,
                ReconcileReplicationRequest {
                    block_id: 9,
                    attempt_id: "attempt".into(),
                    target_session_id: "session".into(),
                    release: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(reconciled.storage_type, None);
        drop(client);
        let _ = stop_tx.send(());
        server.await.unwrap();
    }
}
