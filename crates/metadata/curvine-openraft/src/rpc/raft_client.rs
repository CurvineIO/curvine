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

use crate::codec::{FullSnapshot, LabCodec, ReportSnapshotRequest, ReportSnapshotResponse};
use crate::rpc::RaftCode;
use crate::snapshot::SnapshotClient;
use crate::{
    Config, LabError, LabGroup, LabNode, LabResult, SnapshotData, SnapshotFileInfo, StoredSnapshot,
};
use curvine_config::JournalConf;
use curvine_net::net::NodeAddr;
use curvine_rpc::client::{ClusterConnector, RpcClient};
use curvine_rpc::message::Builder;
use curvine_runtime::runtime::Runtime;
use futures::future::Either;
use log::warn;
use openraft_core::error::{RPCError, ReplicationClosed, StreamingError};
use openraft_core::network::RPCOption;
use openraft_core::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft_core::type_config::alias::{SnapshotOf, VoteOf};
use openraft_core::{OptionalSend, RaftNetworkFactory, RaftNetworkV2};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

pub struct RaftClient {
    pub connector: Arc<ClusterConnector>,
    source: u64,
    target: u64,
    report_timeout: Duration,
}

impl RaftClient {
    async fn call<Rq, Rep>(&self, code: RaftCode, req: &Rq, option: RPCOption) -> LabResult<Rep>
    where
        Rq: LabCodec,
        Rep: LabCodec,
    {
        let source = self.source;
        let target = self.target;
        let code_value = code as i8 as i64;
        let _ = (source, target, code_value);
        crate::fault_point! {
            async,
            name: "openraft.network.before_send",
            description: "Before a raft RPC is sent to a peer",
            context: {
                "source" => source as i64,
                "target" => target as i64,
                "code" => code_value,
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }

        let header = req.encode()?;
        let msg = Builder::new_rpc(code).header(header).build();

        let ttl = option.soft_ttl();
        let result = if ttl.is_zero() {
            self.connector
                .timeout_rpc::<LabError>(self.target, msg)
                .await
        } else {
            self.connector
                .timeout_rpc_with_timeout::<LabError>(self.target, msg, ttl)
                .await
        };
        crate::fault_point! {
            async,
            name: "openraft.network.after_send",
            description: "After a raft RPC was sent to a peer",
            context: {
                "source" => source as i64,
                "target" => target as i64,
                "code" => code_value,
                "ok" => result.is_ok(),
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }
        let response = result.map_err(|(_, e)| e)?;
        response.check_error_ext::<LabError>()?;

        // proto3 omits defaults, so `{ accepted: false }` arrives without a header.
        let header = response.header.unwrap_or_default();
        Rep::decode(&header)
    }
}

impl RaftClient {
    pub async fn report_snapshot(&self, snapshot: &StoredSnapshot) -> LabResult<bool> {
        let req = ReportSnapshotRequest {
            snapshot: snapshot.clone(),
        };
        let resp: ReportSnapshotResponse = self
            .call(
                RaftCode::ReportSnapshot,
                &req,
                RPCOption::new(self.report_timeout),
            )
            .await?;
        Ok(resp.accepted)
    }
}

impl RaftNetworkV2<Config> for RaftClient {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Config>,
        option: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        let result: StreamAppendResult<Config> = self
            .call(RaftCode::AppendEntries, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))?;
        Ok(result.map_err(AppendError::from))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::Vote, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<Config>,
        option: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::PreVote, &rpc, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Config>,
        snapshot: SnapshotOf<Config, SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let req = FullSnapshot { vote, snapshot };
        let call = std::pin::pin!(self.call(RaftCode::FullSnapshot, &req, option));
        let cancel = std::pin::pin!(cancel);

        match futures::future::select(call, cancel).await {
            Either::Left((result, _)) => result.map_err(|e| e.into_streaming_error(self.target)),
            Either::Right((closed, _)) => Err(StreamingError::Closed(closed)),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<Config>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Config>, RPCError<Config>> {
        self.call(RaftCode::TransferLeader, &req, option)
            .await
            .map_err(|e| e.into_rpc_error(self.target))
    }
}

#[derive(Clone)]
pub struct RaftClientFactory {
    connector: Arc<ClusterConnector>,
    source: u64,
    report_timeout: Duration,
}

impl RaftClientFactory {
    pub fn new(rt: Arc<Runtime>, conf: &JournalConf, group: LabGroup) -> LabResult<Self> {
        let connector = Arc::new(ClusterConnector::with_rt(
            conf.new_client_conf(),
            rt.clone(),
        ));
        for (id, addr) in group.nodes().iter() {
            let port = u16::try_from(addr.port).map_err(|_| {
                LabError::input(format!("node {} has out-of-range port {}", id, addr.port))
            })?;
            let node_addr = NodeAddr::new(*id, &addr.hostname, port);
            connector.add_node(node_addr)?;
        }

        Ok(RaftClientFactory {
            connector,
            source: 0,
            report_timeout: Duration::from_millis(conf.openraft_install_snapshot_timeout_ms),
        })
    }

    pub fn with_source_node_id(mut self, node_id: u64) -> Self {
        self.source = node_id;
        self
    }

    pub async fn create_client(&self, node_id: u64) -> LabResult<RpcClient> {
        let client = self.connector.create_client_with_id(node_id, false).await?;
        Ok(client)
    }

    pub async fn snapshot_client(
        &self,
        node_id: u64,
        dir: impl Into<String>,
        file: SnapshotFileInfo,
        chunk_size: usize,
    ) -> LabResult<SnapshotClient> {
        let client = self.create_client(node_id).await?;
        Ok(SnapshotClient::new(
            dir.into(),
            file,
            client,
            chunk_size,
            self.connector.data_timeout(),
        ))
    }

    pub fn client(&self, target: u64) -> RaftClient {
        RaftClient {
            connector: self.connector.clone(),
            source: self.source,
            target,
            report_timeout: self.report_timeout,
        }
    }
}

impl RaftNetworkFactory<Config> for RaftClientFactory {
    type Network = RaftClient;

    async fn new_client(&mut self, target: u64, node: &LabNode) -> RaftClient {
        match u16::try_from(node.port) {
            Ok(port) => {
                let peer = NodeAddr::new(target, node.hostname.clone(), port);
                if let Err(e) = self.connector.add_node(peer) {
                    warn!("raft node {target} address {} is rejected: {e}", node);
                }
            }
            // Leave the node unregistered so a dial fails with an explicit
            // "node not exist" instead of reaching a truncated address.
            Err(_) => warn!(
                "raft node {target} has out-of-range port {}; not registering it",
                node.port
            ),
        }

        RaftClient {
            connector: self.connector.clone(),
            source: self.source,
            target,
            report_timeout: self.report_timeout,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use curvine_config::{JournalBackend, JournalConf};
    use curvine_runtime::common::FastHashMap;
    use curvine_runtime::runtime::Runtime;

    use crate::{LabGroup, LabNode, LabResult};

    use super::RaftClientFactory;

    fn factory(port: u32) -> LabResult<RaftClientFactory> {
        let conf = JournalConf {
            backend: JournalBackend::OpenRaft,
            ..Default::default()
        };
        let mut nodes = FastHashMap::default();
        nodes.insert(1, LabNode::new("127.0.0.1", port));
        let rt = Arc::new(Runtime::new("openraft-client-test", 2, 4));
        RaftClientFactory::new(rt, &conf, LabGroup::new(nodes))
    }

    #[test]
    fn an_out_of_range_node_port_is_rejected() {
        assert!(factory(9000).is_ok());

        let Err(err) = factory(65537) else {
            panic!("a port above 65535 must be rejected");
        };
        assert_eq!(
            err.io_kind(),
            std::io::ErrorKind::InvalidInput,
            "unexpected error: {err}"
        );
    }
}
