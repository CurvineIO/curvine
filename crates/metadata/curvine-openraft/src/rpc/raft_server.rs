// Copyright 2026 OPPO.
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

use std::sync::{Arc, Mutex};

use crate::codec::{FullSnapshot, LabCodec, ReportSnapshotRequest, ReportSnapshotResponse};
use crate::rpc::{RaftClientFactory, RaftCode};
use crate::snapshot::{
    SnapshotDirManager, SnapshotDownloadHandler, SnapshotFetcher, SnapshotReportHandler,
};
use crate::{Config, JournalConfExt, LabError, LabRaft, LabResult};
use curvine_config::JournalConf;
use curvine_core_error::{err_box, err_ext};
use curvine_net::net::ConnState;
use curvine_rpc::handler::{HandlerService, LimitConf, MessageHandler};
use curvine_rpc::message::Message;
use curvine_rpc::server::{RpcServer, ServerStateListener};
use openraft_core::raft::{
    AppendEntriesRequest, StreamAppendError, StreamAppendResult, TransferLeaderRequest, VoteRequest,
};
use openraft_core::storage::Snapshot;
use tokio::task::spawn_blocking;

pub struct RaftServer<SM: SnapshotReportHandler> {
    server: RpcServer<RaftService<SM>>,
}

impl<SM: SnapshotReportHandler> RaftServer<SM> {
    pub fn new(
        node_id: u64,
        raft: LabRaft<SM>,
        factory: RaftClientFactory,
        snapshot_dirs: SnapshotDirManager,
        conf: Arc<JournalConf>,
        limit: LimitConf,
    ) -> Self {
        Self::build(node_id, raft, factory, snapshot_dirs, conf, limit)
    }

    fn build(
        node_id: u64,
        raft: LabRaft<SM>,
        factory: RaftClientFactory,
        snapshot_dirs: SnapshotDirManager,
        conf: Arc<JournalConf>,
        limit: LimitConf,
    ) -> Self {
        let server_conf = conf.new_server_conf();
        let service = RaftService {
            node_id,
            raft,
            factory,
            snapshot_dirs,
            conf,
            limit,
        };
        Self {
            server: RpcServer::new(server_conf, service),
        }
    }

    pub fn start(self) -> ServerStateListener {
        RpcServer::run_server(self.server)
    }

    pub fn start_with_stop(self) -> (ServerStateListener, Arc<tokio::sync::Notify>) {
        let stop = self.server.stop_handle();
        (self.start(), stop)
    }
}

pub struct RaftService<SM: SnapshotReportHandler> {
    node_id: u64,
    raft: LabRaft<SM>,
    factory: RaftClientFactory,
    snapshot_dirs: SnapshotDirManager,
    conf: Arc<JournalConf>,
    limit: LimitConf,
}

impl<SM: SnapshotReportHandler> HandlerService for RaftService<SM> {
    type Item = RaftHandler<SM>;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        RaftHandler {
            node_id: self.node_id,
            raft: self.raft.clone(),
            factory: self.factory.clone(),
            conf: self.conf.clone(),
            download_handler: Arc::new(Mutex::new(SnapshotDownloadHandler::new(
                self.conf.snapshot_read_chunk_size,
                self.snapshot_dirs.clone(),
            ))),
        }
    }

    fn is_stream(&self) -> bool {
        false
    }

    fn get_limit(&self) -> LimitConf {
        self.limit.clone()
    }
}

pub struct RaftHandler<SM: SnapshotReportHandler> {
    node_id: u64,
    raft: LabRaft<SM>,
    factory: RaftClientFactory,
    conf: Arc<JournalConf>,
    download_handler: Arc<Mutex<SnapshotDownloadHandler>>,
}

impl<SM: SnapshotReportHandler> RaftHandler<SM> {
    async fn handle_report_snapshot(
        &self,
        req: ReportSnapshotRequest,
    ) -> LabResult<ReportSnapshotResponse> {
        if !self.raft.is_leader() {
            if let Some(leader_id) = self.raft.current_leader().await {
                if leader_id != self.node_id {
                    if let Ok(group) = self.conf.get_group() {
                        if let Some(node) = group.nodes().get(&leader_id).cloned() {
                            return Err(LabError::not_leader(leader_id, node));
                        }
                    }
                }
            }
            return Err(LabError::leader_not_ready());
        }

        let snapshot = req.snapshot;
        let accepted = self
            .raft
            .with_state_machine(move |sm| {
                Box::pin(async move { sm.handle_report_snapshot(snapshot).await })
            })
            .await??;

        Ok(ReportSnapshotResponse { accepted })
    }
}

impl<SM: SnapshotReportHandler> MessageHandler for RaftHandler<SM> {
    type Error = LabError;

    fn is_sync(&self, _msg: &Message) -> bool {
        false
    }

    fn handle(&self, msg: &Message) -> LabResult<Message> {
        let code = RaftCode::from(msg.code());
        err_ext!(LabError::invalid(format!(
            "raft rpc {code:?} must be handled asynchronously"
        )))
    }

    async fn async_handle(&self, msg: Message) -> LabResult<Message> {
        let code = RaftCode::from(msg.code());
        let raft = &self.raft;

        if code == RaftCode::SnapshotDownload {
            // Chunk read requests carry no header; only the open request does.
            let handler = self.download_handler.clone();
            return spawn_blocking(move || handler.lock().unwrap().handle(&msg))
                .await
                .map_err(LabError::from)?;
        }

        let Some(header) = &msg.header else {
            return err_box!("missing message header");
        };

        let payload = match code {
            RaftCode::AppendEntries => {
                let req = AppendEntriesRequest::<Config>::decode(header)?;
                let result = raft.append_entries(req).await?;
                let result: StreamAppendResult<Config> = result.map_err(StreamAppendError::from);
                result.encode()?
            }

            RaftCode::Vote => {
                let req = VoteRequest::<Config>::decode(header)?;
                raft.vote(req).await?.encode()?
            }

            RaftCode::PreVote => {
                let req = VoteRequest::<Config>::decode(header)?;
                raft.pre_vote(req).await?.encode()?
            }

            RaftCode::FullSnapshot => {
                let req = FullSnapshot::decode(header)?;
                let mut data = SnapshotFetcher::new(
                    self.node_id,
                    &self.conf,
                    self.factory.clone(),
                    req.snapshot.snapshot,
                )?
                .fetch()
                .await?;
                data.node_id = self.node_id;

                let snapshot = Snapshot {
                    meta: req.snapshot.meta,
                    snapshot: data,
                };
                raft.install_full_snapshot(req.vote, snapshot)
                    .await?
                    .encode()?
            }

            RaftCode::TransferLeader => {
                let req = TransferLeaderRequest::<Config>::decode(header)?;
                raft.handle_transfer_leader(req).await?.encode()?
            }

            RaftCode::SnapshotDownload => unreachable!("handled before the header check"),

            RaftCode::ReportSnapshot => {
                let req = ReportSnapshotRequest::decode(header)?;
                self.handle_report_snapshot(req).await?.encode()?
            }

            RaftCode::Unknown => {
                return err_ext!(LabError::invalid(format!(
                    "unsupported raft rpc code {}",
                    msg.code()
                )))
            }
        };

        Ok(msg.success_with_header(payload))
    }
}
