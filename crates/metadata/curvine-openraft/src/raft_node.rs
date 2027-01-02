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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::conf::JournalConfExt;
use crate::log::LogStorage;
use crate::{
    Config, LabCommand, LabError, LabNode, LabRaft, LabResponse, LabResult, ReadAuthorization,
};
use curvine_config::JournalConf;
use curvine_core_error::err_ext;
use openraft_core::base::BoxFuture;
use openraft_core::errors::{InitializeError, RaftError};
use openraft_core::impls::ProgressResponder;
use openraft_core::metrics::MetricsRecorder;
use openraft_core::network::NetSnapshot;
use openraft_core::raft::linearizable_read::Linearizer;
use openraft_core::raft::ClientWriteResult;
use openraft_core::storage::RaftStateMachine;
use openraft_core::type_config::alias::{LogIdOf, OneshotReceiverOf, WatchReceiverOf};
use openraft_core::{LinearizerOption, OptionalSend, RaftMetrics, RaftNetworkFactory, ReadPolicy};

/// A Raft node assembled from a log store, a state machine and a network.
///
/// [`openraft_core::Raft::build`] recovers the initial state but starts no
/// task; call [`Self::run`] once the rest of the server can answer RPCs.
pub struct RaftNode<LS, SM>
where
    LS: LogStorage,
    SM: RaftStateMachine<Config>,
{
    id: u64,
    conf: Arc<JournalConf>,
    raft: LabRaft<SM>,
    log_storage: LS,
}

/// A submitted write observed at both openraft progress stages.
///
/// [`Self::wait_commit`] returns when a quorum commits the entry, before the
/// state machine necessarily applies it. The returned [`CompleteHandle`] then
/// waits for the applied result or the rejection error. A write rejected
/// before commit (such as `ForwardToLeader`) reports its error from
/// `wait_commit` instead.
pub struct WriteHandle {
    commit_rx: Option<OneshotReceiverOf<Config, LogIdOf<Config>>>,
    complete_rx: Option<OneshotReceiverOf<Config, ClientWriteResult<Config>>>,
}

impl WriteHandle {
    pub async fn wait_commit(mut self) -> LabResult<(LogIdOf<Config>, CompleteHandle)> {
        let commit_rx = self
            .commit_rx
            .take()
            .ok_or_else(|| LabError::other("write handle commit receiver is missing"))?;
        let complete_rx = self
            .complete_rx
            .take()
            .ok_or_else(|| LabError::other("write handle complete receiver is missing"))?;
        let log_id = match commit_rx.await {
            Ok(log_id) => log_id,
            Err(_) => {
                // A write rejected before commit reports only on the completion
                // channel, which drops the commit sender.
                let result = complete_rx.await.map_err(|e| {
                    LabError::other(format!(
                        "write outcome unknown: commit channel closed without a log id and \
                         completion channel closed: {e}"
                    ))
                })?;
                return match result {
                    Ok(response) => Err(LabError::other(format!(
                        "write completed at log_id {} without a commit notification",
                        response.log_id
                    ))),
                    Err(error) => Err(error.into()),
                };
            }
        };
        Ok((log_id, CompleteHandle { rx: complete_rx }))
    }

    pub async fn wait_complete(mut self) -> LabResult<LabResponse> {
        let complete_rx = self
            .complete_rx
            .take()
            .ok_or_else(|| LabError::other("write handle complete receiver is missing"))?;
        CompleteHandle { rx: complete_rx }.wait().await
    }
}

pub struct CompleteHandle {
    rx: OneshotReceiverOf<Config, ClientWriteResult<Config>>,
}

impl CompleteHandle {
    pub async fn wait(self) -> LabResult<LabResponse> {
        let result = self.rx.await.map_err(|e| {
            LabError::other(format!(
                "write outcome unknown: completion channel closed without result: {e}"
            ))
        })?;
        Ok(result?.data)
    }
}

impl<LS, SM> RaftNode<LS, SM>
where
    LS: LogStorage,
    SM: RaftStateMachine<Config>,
{
    pub async fn build<N>(
        conf: Arc<JournalConf>,
        log_storage: LS,
        sm: SM,
        network: N,
    ) -> LabResult<Self>
    where
        N: RaftNetworkFactory<Config>,
        N::Network:
            NetSnapshot<Config, SnapshotData = <SM as RaftStateMachine<Config>>::SnapshotData>,
    {
        conf.get_group()?;
        let id = conf.node_id()?;
        let raft_conf = conf.openraft_config()?;
        let raft =
            LabRaft::build(id, Arc::new(raft_conf), network, log_storage.clone(), sm).await?;
        Ok(Self {
            id,
            conf,
            raft,
            log_storage,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn raft(&self) -> &LabRaft<SM> {
        &self.raft
    }

    pub fn log_storage(&self) -> &LS {
        &self.log_storage
    }

    pub fn run(&self) {
        self.raft.run();
    }

    pub async fn start(&self, timeout: Duration) -> LabResult<u64> {
        self.raft.run();
        self.initialize().await?;
        self.wait_leader(timeout).await
    }

    pub async fn set_metrics_recorder(&self, recorder: Arc<dyn MetricsRecorder>) -> LabResult<()> {
        self.raft.set_metrics_recorder(Some(recorder)).await?;
        Ok(())
    }

    pub async fn shutdown(&self) -> LabResult<()> {
        let shutdown = self.raft.try_shutdown().await;
        self.log_storage.wait_idle().await;
        shutdown.map_err(|e| LabError::other(format!("raft core shutdown failed: {e}")))?;
        Ok(())
    }

    pub async fn initialize(&self) -> LabResult<()> {
        // Pick the lowest id so bootstrap does not depend on peer-list order.
        let Some(bootstrap_id) = self.conf.journal_addrs.iter().map(|peer| peer.id).min() else {
            return err_ext!(LabError::invalid("journal_addrs is empty"));
        };
        if bootstrap_id != self.id {
            return Ok(());
        }
        if self.raft.is_initialized().await? {
            return Ok(());
        }

        let members: BTreeMap<u64, LabNode> = self
            .conf
            .journal_addrs
            .iter()
            .map(|peer| {
                (
                    peer.id,
                    LabNode::new(peer.hostname.clone(), peer.port as u32),
                )
            })
            .collect();

        match self.raft.initialize(members).await {
            Ok(()) => Ok(()),
            Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Wait until this node has seen a leader and return its id.
    pub async fn wait_leader(&self, timeout: Duration) -> LabResult<u64> {
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(
                |m| m.running_state.is_ok() && m.current_leader.is_some(),
                "current_leader is set and the core is running",
            )
            .await?;
        Ok(metrics
            .current_leader
            .expect("metrics predicate checked current_leader"))
    }

    /// Wait until this node is leader and a quorum has freshly acknowledged it.
    pub async fn wait_leader_ready(&self, timeout: Duration) -> LabResult<()> {
        let started = std::time::Instant::now();
        self.raft
            .wait(Some(timeout))
            .leader_with_quorum_acked(None, "leader quorum ack")
            .await?;
        let remaining = timeout.saturating_sub(started.elapsed());
        let option = LinearizerOption::from(ReadPolicy::ReadIndex).with_wait_timeout(remaining);
        // The quorum timer inside RaftCore starts only once the request is
        // dequeued, so bound the API call itself as well.
        let result = tokio::time::timeout(remaining, self.raft.get_read_linearizer(option))
            .await
            .map_err(|_| {
                LabError::other(format!("leader quorum ack not ready within {timeout:?}"))
            })?;
        let _linearizer = result?;
        Ok(())
    }

    /// Authorize one linearizable read on this node; the node must be the
    /// leader.
    ///
    /// `wait` bounds how long the authorization waits for a qualifying quorum
    /// acknowledgement. It replaces the policy's default wait, so
    /// `ReadPolicy::LeaseRead` fails fast only with `Duration::ZERO`.
    pub async fn authorize_read(
        &self,
        policy: ReadPolicy,
        wait: Duration,
    ) -> LabResult<ReadAuthorization> {
        let option = LinearizerOption::from(policy).with_wait_timeout(wait);
        // The quorum timer inside RaftCore starts only once the request is
        // dequeued, so bound the API call itself as well.
        let result = tokio::time::timeout(wait, self.raft.get_read_linearizer(option))
            .await
            .map_err(|_| {
                LabError::other(format!("read authorization not ready within {wait:?}"))
            })?;
        let linearizer = result?;
        Ok(ReadAuthorization {
            node_id: *linearizer.node_id(),
            noop_log_id: *linearizer.noop_log_id(),
            committed: linearizer.committed().copied(),
            applied: linearizer.applied().copied(),
        })
    }

    /// Wait until this node's state machine applies the boundary of `auth`.
    /// Reads of the local state machine are linearizable for that
    /// authorization once this returns.
    pub async fn wait_read_ready(
        &self,
        auth: ReadAuthorization,
        timeout: Duration,
    ) -> LabResult<()> {
        let linearizer =
            Linearizer::new(auth.node_id, auth.noop_log_id, auth.committed, auth.applied);
        match linearizer
            .try_await_ready(&self.raft, Some(timeout))
            .await?
        {
            Ok(_) => Ok(()),
            Err(state) => Err(LabError::other(format!(
                "state machine not ready for read {state} within {timeout:?}"
            ))),
        }
    }

    pub async fn trigger_snapshot(&self) -> LabResult<()> {
        Ok(self.raft.trigger().snapshot().await?)
    }

    /// Submit one replicated command and wait until it is applied.
    pub async fn client_write(&self, command: LabCommand) -> LabResult<LabResponse> {
        let response = self.raft.client_write(command).await?;
        Ok(response.data)
    }

    /// Submit one replicated command without waiting for commit or apply.
    ///
    /// The write is admitted or rejected by RaftCore asynchronously; use
    /// [`WriteHandle::wait_commit`] to observe quorum commit and
    /// [`CompleteHandle::wait`] to observe the applied result.
    pub async fn submit_write(&self, command: LabCommand) -> LabResult<WriteHandle> {
        let (responder, commit_rx, complete_rx) =
            ProgressResponder::<Config, ClientWriteResult<Config>>::new();
        self.raft.write(command).responder(responder).await?;
        Ok(WriteHandle {
            commit_rx: Some(commit_rx),
            complete_rx: Some(complete_rx),
        })
    }

    pub fn metrics_watch(&self) -> WatchReceiverOf<Config, RaftMetrics<Config>> {
        self.raft.metrics()
    }

    /// Run `func` against the state machine on the raft core task.
    pub async fn with_state_machine<F, V>(&self, func: F) -> LabResult<V>
    where
        SM: OptionalSend + 'static,
        F: FnOnce(&mut SM) -> BoxFuture<V> + OptionalSend + 'static,
        V: OptionalSend + 'static,
    {
        Ok(self.raft.with_state_machine(func).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LogId;
    use openraft_core::errors::{ClientWriteError, ForwardToLeader};
    use openraft_core::raft::responder::Responder;
    use openraft_core::raft::ClientWriteResponse;
    use openraft_core::type_config::alias::LeaderIdOf;
    use openraft_core::vote::RaftLeaderId;

    fn log_id(index: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(1, 1), index)
    }

    fn new_handle() -> (
        ProgressResponder<Config, ClientWriteResult<Config>>,
        WriteHandle,
    ) {
        let (responder, commit_rx, complete_rx) =
            ProgressResponder::<Config, ClientWriteResult<Config>>::new();
        (
            responder,
            WriteHandle {
                commit_rx: Some(commit_rx),
                complete_rx: Some(complete_rx),
            },
        )
    }

    fn applied(index: u64, data: LabResponse) -> ClientWriteResult<Config> {
        Ok(ClientWriteResponse {
            log_id: log_id(index),
            data,
            membership: None,
        })
    }

    fn forward(leader: u64) -> ClientWriteError<Config> {
        ClientWriteError::ForwardToLeader(ForwardToLeader::new(leader, LabNode::new("node", 9000)))
    }

    #[tokio::test]
    async fn wait_commit_reports_log_id_and_completion() {
        let (mut responder, handle) = new_handle();
        responder.on_commit(log_id(7));
        responder.on_complete(applied(7, LabResponse::Applied));

        let (got, complete) = handle.wait_commit().await.unwrap();
        assert_eq!(got, log_id(7));
        assert_eq!(complete.wait().await.unwrap(), LabResponse::Applied);
    }

    #[tokio::test]
    async fn wait_commit_propagates_rejection_without_commit() {
        let (responder, handle) = new_handle();
        responder.on_complete(Err(forward(2)));

        let error = match handle.wait_commit().await {
            Ok(_) => panic!("rejected write must not report a commit"),
            Err(error) => error,
        };
        assert!(matches!(&error, LabError::NotLeader(f) if f.leader_id == Some(2)));
    }

    #[tokio::test]
    async fn wait_commit_reports_unknown_outcome_when_both_channels_close() {
        let (responder, handle) = new_handle();
        drop(responder);

        let error = match handle.wait_commit().await {
            Ok(_) => panic!("dropped responder must not report a commit"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("outcome unknown"), "{error}");
    }

    #[tokio::test]
    async fn wait_commit_rejects_completion_without_commit_notification() {
        let (responder, handle) = new_handle();
        responder.on_complete(applied(5, LabResponse::Applied));

        let error = match handle.wait_commit().await {
            Ok(_) => panic!("missed commit notification must not report a commit"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("without a commit notification"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn wait_complete_skips_commit_channel() {
        let (responder, handle) = new_handle();
        responder.on_complete(applied(3, LabResponse::Rejected("nope".into())));

        assert_eq!(
            handle.wait_complete().await.unwrap(),
            LabResponse::Rejected("nope".into())
        );
    }

    #[tokio::test]
    async fn wait_complete_propagates_rejection() {
        let (responder, handle) = new_handle();
        responder.on_complete(Err(forward(4)));

        let error = match handle.wait_complete().await {
            Ok(_) => panic!("rejected write must not complete successfully"),
            Err(error) => error,
        };
        assert!(matches!(&error, LabError::NotLeader(f) if f.leader_id == Some(4)));
    }
}
