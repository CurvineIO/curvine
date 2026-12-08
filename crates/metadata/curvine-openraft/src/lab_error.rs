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

use std::collections::BTreeSet;
use std::io;

use openraft_core::errors::ClientWriteError;
use openraft_core::errors::Fatal;
use openraft_core::errors::ForwardReason;
use openraft_core::errors::ForwardToLeader;
use openraft_core::errors::Infallible;
use openraft_core::errors::InitializeError;
use openraft_core::errors::LinearizableReadError;
use openraft_core::errors::RaftError;
use openraft_core::type_config::alias::NodeIdOf;
use openraft_core::StorageError;

use crate::types::LabNode;
use crate::types::LabTypeConfig;

type Config = LabTypeConfig;

/// Lab counterpart of `curvine_raft::RaftError`.
///
/// openraft returns a different API error for each operation, so this type
/// classifies them into the kinds a client routes on: retry against the hinted
/// leader, retry later, or give up.
///
/// Classification treats every `ForwardReason` as "retry against the hinted
/// leader", including `LeadershipTransfer`, whose target may not have
/// established leadership yet. A client following the hint can bounce once
/// more in that case. When the hint names a leader, the reason stays
/// observable through [`LabError::forward_reason`]; an empty hint collapses to
/// [`LabError::LeaderNotReady`] and drops it.
#[derive(Debug, thiserror::Error)]
pub enum LabError {
    /// The raft core stopped: storage failure, panic or shutdown.
    #[error(transparent)]
    Raft(#[from] Fatal<Config>),

    /// This node cannot serve the request; retry against the hinted leader.
    ///
    /// The full [`ForwardToLeader`] is kept, so `leader_id`, `leader_node` and
    /// `reason` remain available.
    #[error("not leader: {0}")]
    NotLeader(#[source] ForwardToLeader<Config>),

    /// No leader is ready yet; retry later.
    #[error("leader not ready")]
    LeaderNotReady,

    /// The leader cannot confirm a write quorum yet; retry later.
    #[error("quorum not enough: expected {cluster}, answered {got:?}")]
    QuorumNotEnough {
        cluster: String,
        got: BTreeSet<NodeIdOf<Config>>,
    },

    /// Local IO failure.
    #[error(transparent)]
    IO(#[from] io::Error),

    /// Any other failure.
    #[error("{0}")]
    Other(String),
}

impl LabError {
    pub fn not_leader(leader_id: NodeIdOf<Config>, node: LabNode) -> Self {
        Self::NotLeader(ForwardToLeader::new(leader_id, node))
    }

    pub fn leader_not_ready() -> Self {
        Self::LeaderNotReady
    }

    pub fn other(error: impl ToString) -> Self {
        Self::Other(error.to_string())
    }

    /// Routing reason of a forwarded request, if this error carries one.
    pub fn forward_reason(&self) -> Option<ForwardReason> {
        match self {
            Self::NotLeader(error) => Some(error.reason),
            _ => None,
        }
    }

    pub fn retry_leader(&self) -> bool {
        matches!(
            self,
            Self::NotLeader(_) | Self::LeaderNotReady | Self::QuorumNotEnough { .. }
        )
    }
}

impl From<ForwardToLeader<Config>> for LabError {
    fn from(value: ForwardToLeader<Config>) -> Self {
        if value.leader_id.is_some() {
            Self::NotLeader(value)
        } else {
            Self::LeaderNotReady
        }
    }
}

impl From<ClientWriteError<Config>> for LabError {
    fn from(value: ClientWriteError<Config>) -> Self {
        match value {
            ClientWriteError::ForwardToLeader(error) => error.into(),
            // The entry may still commit through another leader, so a retry
            // needs application-level deduplication.
            ClientWriteError::LogEntryDiscarded(error) => {
                Self::Other(format!("log entry discarded, commit unknown: {error}"))
            }
            ClientWriteError::ChangeMembershipError(error) => Self::other(error),
            ClientWriteError::PreconditionFailed(error) => Self::other(error),
        }
    }
}

impl From<LinearizableReadError<Config>> for LabError {
    fn from(value: LinearizableReadError<Config>) -> Self {
        match value {
            LinearizableReadError::ForwardToLeader(error) => error.into(),
            // The leader cannot confirm a write quorum yet; retrying later may succeed.
            // Keep the quorum description for logs and metrics.
            LinearizableReadError::QuorumNotEnough(error) => Self::QuorumNotEnough {
                cluster: error.cluster,
                got: error.got,
            },
        }
    }
}

impl From<InitializeError<Config>> for LabError {
    fn from(value: InitializeError<Config>) -> Self {
        Self::other(value)
    }
}

impl From<Infallible> for LabError {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

impl From<StorageError<Config>> for LabError {
    fn from(value: StorageError<Config>) -> Self {
        Self::Raft(Fatal::StorageError(value))
    }
}

impl<E> From<RaftError<Config, E>> for LabError
where
    LabError: From<E>,
{
    fn from(value: RaftError<Config, E>) -> Self {
        match value {
            RaftError::APIError(error) => error.into(),
            RaftError::Fatal(error) => Self::Raft(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use openraft_core::errors::QuorumNotEnough;
    use openraft_core::type_config::TypeConfigExt;

    use super::*;

    fn forward(leader: u64) -> ForwardToLeader<Config> {
        ForwardToLeader::new(leader, LabNode::new("node", 9000))
    }

    #[test]
    fn known_leader_forward_is_retryable() {
        let error = LabError::from(forward(2));

        assert!(matches!(&error, LabError::NotLeader(f) if f.leader_id == Some(2)));
        assert_eq!(error.forward_reason(), Some(ForwardReason::NotLeader));
        assert!(error.retry_leader());
        assert!(error.to_string().contains("not leader"));
    }

    #[test]
    fn leadership_transfer_keeps_its_reason() {
        let error = LabError::from(forward(2).with_reason(ForwardReason::LeadershipTransfer));

        assert_eq!(
            error.forward_reason(),
            Some(ForwardReason::LeadershipTransfer)
        );
        assert!(error.retry_leader());
    }

    #[test]
    fn unknown_leader_forward_waits_for_leader() {
        let error = LabError::from(ForwardToLeader::<Config>::empty());

        assert!(matches!(&error, LabError::LeaderNotReady));
        assert_eq!(error.forward_reason(), None);
        assert!(error.retry_leader());
    }

    #[test]
    fn stopped_core_is_not_retryable() {
        let error = LabError::from(Fatal::<Config>::Stopped);

        assert!(matches!(&error, LabError::Raft(_)));
        assert!(!error.retry_leader());
        assert_eq!(error.to_string(), "raft stopped");
    }

    #[test]
    fn io_error_maps_to_io() {
        let error = LabError::from(io::Error::other("disk full"));

        assert!(matches!(&error, LabError::IO(_)));
        assert!(!error.retry_leader());
    }

    #[test]
    fn client_write_forward_to_leader_is_routed() {
        let error: RaftError<Config, ClientWriteError<Config>> =
            RaftError::APIError(ClientWriteError::ForwardToLeader(forward(3)));
        let error = LabError::from(error);

        assert!(matches!(&error, LabError::NotLeader(f) if f.leader_id == Some(3)));
        assert!(error.retry_leader());
    }

    #[test]
    fn discarded_write_requires_dedup() {
        let error: RaftError<Config, ClientWriteError<Config>> =
            RaftError::APIError(ClientWriteError::LogEntryDiscarded(forward(3)));
        let error = LabError::from(error);

        assert!(matches!(&error, LabError::Other(_)));
        assert!(!error.retry_leader());
    }

    #[test]
    fn read_without_quorum_retries_later() {
        let error: RaftError<Config, LinearizableReadError<Config>> =
            RaftError::APIError(LinearizableReadError::QuorumNotEnough(QuorumNotEnough {
                cluster: "1,2,3".to_string(),
                got: BTreeSet::from([1, 2]),
            }));
        let error = LabError::from(error);

        assert!(matches!(
            &error,
            LabError::QuorumNotEnough { cluster, got }
                if cluster == "1,2,3" && got == &BTreeSet::from([1, 2])
        ));
        assert!(error.retry_leader());
        assert!(error.to_string().contains("1,2,3"));
    }

    #[test]
    fn storage_error_is_fatal() {
        let error = LabError::from(StorageError::<Config>::write_logs(Config::err_from_string(
            "disk full",
        )));

        assert!(matches!(&error, LabError::Raft(Fatal::StorageError(_))));
        assert!(!error.retry_leader());
    }

    #[test]
    fn infallible_api_error_carries_fatal() {
        let error: RaftError<Config> = RaftError::Fatal(Fatal::Panicked);
        let error = LabError::from(error);

        assert!(matches!(&error, LabError::Raft(Fatal::Panicked)));
    }

    #[test]
    fn explicit_constructors_set_the_kind() {
        assert!(matches!(
            LabError::not_leader(5, LabNode::new("node", 9000)),
            LabError::NotLeader(_)
        ));
        assert!(matches!(
            LabError::leader_not_ready(),
            LabError::LeaderNotReady
        ));
        assert_eq!(LabError::other("boom").to_string(), "boom");
    }
}
