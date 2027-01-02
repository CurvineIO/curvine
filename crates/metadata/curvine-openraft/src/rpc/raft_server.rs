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
    FetchedSnapshot, SnapshotDownloadHandler, SnapshotFetcher, SnapshotReportHandler,
    StagingCleanup, StagingDir,
};
use crate::{Config, LabError, LabRaft, LabResult};
use curvine_config::JournalConf;
use curvine_core_error::{err_box, err_ext};
use curvine_net::net::ConnState;
use curvine_rpc::handler::{HandlerService, LimitConf, MessageHandler};
use curvine_rpc::message::Message;
use curvine_rpc::server::{RpcServer, ServerStateListener};
use openraft_core::raft::{
    AppendEntriesRequest, StreamAppendError, StreamAppendResult, TransferLeaderRequest, VoteRequest,
};
use openraft_core::rt::watch::WatchReceiver;
use openraft_core::storage::Snapshot;

pub struct RaftServer<SM: SnapshotReportHandler> {
    server: RpcServer<RaftService<SM>>,
}

impl<SM: SnapshotReportHandler> RaftServer<SM> {
    pub fn new(
        node_id: u64,
        raft: LabRaft<SM>,
        factory: RaftClientFactory,
        conf: Arc<JournalConf>,
        limit: LimitConf,
        checkpoint_root: String,
    ) -> Self {
        Self::build(node_id, raft, factory, conf, limit, checkpoint_root)
    }

    fn build(
        node_id: u64,
        raft: LabRaft<SM>,
        factory: RaftClientFactory,
        conf: Arc<JournalConf>,
        limit: LimitConf,
        checkpoint_root: String,
    ) -> Self {
        let server_conf = conf.new_server_conf();
        let cleanup = StagingCleanup::new();
        let service = RaftService {
            node_id,
            raft,
            factory,
            conf,
            limit,
            checkpoint_root,
            cleanup: cleanup.clone(),
        };
        let server = RpcServer::new(server_conf, service);
        // Report the stop only after the scheduled staging cleanups finished.
        server.add_shutdown_hook(move || cleanup.drain_blocking());
        Self { server }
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
    conf: Arc<JournalConf>,
    limit: LimitConf,
    checkpoint_root: String,
    cleanup: StagingCleanup,
}

impl<SM: SnapshotReportHandler> HandlerService for RaftService<SM> {
    type Item = RaftHandler<SM>;

    fn get_message_handler(&self, _: Option<ConnState>) -> Self::Item {
        RaftHandler {
            node_id: self.node_id,
            raft: self.raft.clone(),
            factory: self.factory.clone(),
            conf: self.conf.clone(),
            checkpoint_root: self.checkpoint_root.clone(),
            cleanup: self.cleanup.clone(),
            download_handler: Arc::new(Mutex::new(SnapshotDownloadHandler::new(
                self.conf.snapshot_read_chunk_size,
                self.checkpoint_root.clone(),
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
    checkpoint_root: String,
    cleanup: StagingCleanup,
    download_handler: Arc<Mutex<SnapshotDownloadHandler>>,
}

impl<SM: SnapshotReportHandler> RaftHandler<SM> {
    async fn handle_report_snapshot(
        &self,
        req: ReportSnapshotRequest,
    ) -> LabResult<ReportSnapshotResponse> {
        if !self.raft.is_leader() {
            return Err(self.leader_hint().await);
        }

        let snapshot = req.snapshot;
        let FetchedSnapshot { mut data, staging } = SnapshotFetcher::new(
            self.node_id,
            &self.conf,
            self.factory.clone(),
            snapshot.data,
            &self.checkpoint_root,
            self.cleanup.clone(),
        )?
        .fetch()
        .await?;
        // Leadership can change while the download is in flight; never adopt a
        // report on a node that is no longer the leader. A fresh download is
        // never the selected snapshot, so dropping it removes the directory.
        if !self.raft.is_leader() {
            drop(staging);
            return Err(self.leader_hint().await);
        }
        data.node_id = self.node_id;
        let snapshot = crate::StoredSnapshot {
            meta: snapshot.meta,
            data,
        };

        // The state machine settles the staging directory inside its own
        // operation, so a report connection that resets while the operation is
        // pending neither leaks a rejected directory nor removes a selected one.
        let accepted = self
            .raft
            .with_state_machine(move |sm| {
                Box::pin(async move {
                    let result = sm.handle_report_snapshot(snapshot).await;
                    settle_staging(sm, staging, &result).await;
                    result
                })
            })
            .await
            .map_err(LabError::from)??;

        Ok(ReportSnapshotResponse { accepted })
    }

    /// Redirects a non-leader report to the live leader; retry if its address is unknown.
    async fn leader_hint(&self) -> LabError {
        let leader_id = match self.raft.current_leader().await {
            Some(leader_id) if leader_id != self.node_id => leader_id,
            _ => return LabError::leader_not_ready(),
        };

        let node = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .get_node(&leader_id)
            .cloned();

        match node {
            Some(node) => LabError::not_leader(leader_id, node),
            None => LabError::leader_not_ready(),
        }
    }
}

/// Releases a fetched staging directory once the state machine handled the
/// report: a selected snapshot keeps its directory, a rejected or failed one
/// is removed unless the state machine reports it is still the selected
/// snapshot.
async fn settle_staging<SM: SnapshotReportHandler>(
    sm: &mut SM,
    staging: Option<StagingDir>,
    result: &LabResult<bool>,
) {
    let Some(staging) = staging else {
        return;
    };
    if matches!(result, Ok(true)) {
        staging.keep();
        return;
    }
    let dir = staging.dir().to_string();
    sm.remove_unselected_staging_dir(&dir).await;
    staging.keep();
}

impl<SM: SnapshotReportHandler> MessageHandler for RaftHandler<SM> {
    type Error = LabError;

    fn is_sync(&self, msg: &Message) -> bool {
        // Keep the connection permit with the blocking read if the caller is cancelled.
        RaftCode::from(msg.code()) == RaftCode::SnapshotDownload
    }

    fn handle(&self, msg: &Message) -> LabResult<Message> {
        let code = RaftCode::from(msg.code());
        if code == RaftCode::SnapshotDownload {
            // Chunk read requests carry no header; only the open request does.
            return self.download_handler.lock().unwrap().handle(msg);
        }
        err_ext!(LabError::invalid(format!(
            "raft rpc {code:?} must be handled asynchronously"
        )))
    }

    async fn async_handle(&self, msg: Message) -> LabResult<Message> {
        let code = RaftCode::from(msg.code());
        let raft = &self.raft;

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
                // Every chunk RPC carries its own io timeout, so the fetch is
                // already bounded; a wall-clock cap over the whole download
                // would only falsely fail a large but healthy transfer.
                let FetchedSnapshot { mut data, staging } = SnapshotFetcher::new(
                    self.node_id,
                    &self.conf,
                    self.factory.clone(),
                    req.snapshot.snapshot,
                    &self.checkpoint_root,
                    self.cleanup.clone(),
                )?
                .fetch()
                .await?;
                // The receiver keeps the downloaded files it will install.
                if let Some(staging) = staging {
                    staging.keep();
                }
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

            RaftCode::SnapshotDownload => unreachable!("handled on the synchronous path"),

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raft_code_covers_every_protocol_code() {
        assert_eq!(RaftCode::from(0), RaftCode::Unknown);
        assert_eq!(RaftCode::from(1), RaftCode::AppendEntries);
        assert_eq!(RaftCode::from(2), RaftCode::Vote);
        assert_eq!(RaftCode::from(3), RaftCode::PreVote);
        assert_eq!(RaftCode::from(4), RaftCode::FullSnapshot);
        assert_eq!(RaftCode::from(5), RaftCode::TransferLeader);
        assert_eq!(RaftCode::from(6), RaftCode::SnapshotDownload);
        assert_eq!(RaftCode::from(7), RaftCode::ReportSnapshot);
    }

    #[test]
    fn unknown_raft_codes_collapse_to_unknown() {
        assert_eq!(RaftCode::from(-1), RaftCode::Unknown);
        assert_eq!(RaftCode::from(8), RaftCode::Unknown);
        assert_eq!(RaftCode::from(i8::MAX), RaftCode::Unknown);
    }
}
