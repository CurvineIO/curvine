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

use crate::types::LabNode;
use crate::types::LabTypeConfig;
use bytes::BytesMut;
use curvine_core_error::{CommonError, ErrorDecoder, ErrorExt, ErrorImpl, StringError};
use curvine_io::IOError;
use num_enum::{FromPrimitive, IntoPrimitive};
use openraft_core::error::{NetworkError, RPCError, StreamingError, Unreachable};
use openraft_core::errors::ClientWriteError;
use openraft_core::errors::Fatal;
use openraft_core::errors::ForwardReason;
use openraft_core::errors::ForwardToLeader;
use openraft_core::errors::Infallible;
use openraft_core::errors::InitializeError;
use openraft_core::errors::LinearizableReadError;
use openraft_core::errors::RaftError;
use openraft_core::metrics::WaitError;
use openraft_core::type_config::alias::NodeIdOf;
use openraft_core::StorageError;

type Config = LabTypeConfig;

/// Lab counterpart of `curvine_raft::RaftError`: classifies the per-operation
/// openraft API errors into retry-against-hinted-leader, retry-later, or
/// give-up.
///
/// Every [`ForwardReason`] routes to the hinted leader, including
/// `LeadershipTransfer` whose target may not be leader yet. An empty hint
/// collapses to [`LabError::LeaderNotReady`] and drops the reason; otherwise it
/// stays observable through [`LabError::forward_reason`].
#[derive(Debug, thiserror::Error)]
pub enum LabError {
    /// The raft core stopped: storage failure, panic or shutdown.
    #[error(transparent)]
    Raft(#[from] Fatal<Config>),

    /// This node cannot serve the request; retry against the hinted leader.
    /// The full [`ForwardToLeader`] is kept.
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

    #[error(transparent)]
    IO(#[from] io::Error),

    #[error("{0}")]
    Other(String),

    #[error(transparent)]
    RPC(#[from] RPCError<Config>),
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

    pub fn into_rpc_error(self, target: u64) -> RPCError<Config> {
        match self {
            Self::RPC(error) => error,
            Self::IO(error) => RPCError::Network(NetworkError::from_string(format!(
                "raft node {target}: {error}"
            ))),
            other => RPCError::Unreachable(Unreachable::from_string(format!(
                "raft node {target}: {other}"
            ))),
        }
    }

    pub fn into_streaming_error(self, target: u64) -> StreamingError<Config> {
        self.into_rpc_error(target).into()
    }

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

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::IO(io::Error::new(io::ErrorKind::InvalidData, message.into()))
    }

    pub fn input(message: impl Into<String>) -> Self {
        Self::IO(io::Error::new(io::ErrorKind::InvalidInput, message.into()))
    }

    pub fn io_kind(&self) -> io::ErrorKind {
        match self {
            Self::IO(e) => e.kind(),
            _ => io::ErrorKind::Other,
        }
    }

    /// Wire tag naming this variant so it survives the ORPC round trip.
    fn kind(&self) -> LabErrorKind {
        match self {
            Self::NotLeader(_) => LabErrorKind::NotLeader,
            Self::LeaderNotReady => LabErrorKind::LeaderNotReady,
            Self::QuorumNotEnough { .. } => LabErrorKind::QuorumNotEnough,
            Self::Raft(_) => LabErrorKind::Raft,
            Self::IO(_) => LabErrorKind::IO,
            Self::RPC(_) => LabErrorKind::Rpc,
            Self::Other(_) => LabErrorKind::Other,
        }
    }
}

/// Wire tag naming the [`LabError`] variant, mirroring `curvine_error::ErrorKind`.
/// Combined with [`ErrorImpl`]'s `data` field it keeps the routing variants from
/// collapsing into [`LabError::Other`] across the ORPC round trip.
#[repr(i32)]
#[derive(Debug, Copy, Clone, IntoPrimitive, FromPrimitive)]
enum LabErrorKind {
    NotLeader = 1,
    LeaderNotReady = 2,
    QuorumNotEnough = 3,
    Raft = 4,
    IO = 5,
    Rpc = 6,
    Other = 7,

    #[num_enum(default)]
    Unknown = 10000,
}

impl ErrorExt for LabError {
    /// Attaches the caller's `(file:line)` to the message; routing variants
    /// keep their structured data untouched.
    fn ctx(self, ctx: impl Into<String>) -> Self {
        let ctx = ctx.into();
        match self {
            Self::IO(error) => Self::IO(io::Error::new(error.kind(), format!("{error}: {ctx}"))),
            Self::Other(message) => Self::Other(format!("{message}: {ctx}")),
            other => other,
        }
    }

    /// Frames the error as a [`LabErrorKind`] tag plus the message, with the
    /// routing fields carried in [`ErrorImpl`]'s `data`. A message alone would
    /// lose the variant, turning a retryable `NotLeader`/`LeaderNotReady`/
    /// `QuorumNotEnough` into a non-retryable `Other` and dropping the leader
    /// hint after an ORPC round trip.
    fn encode(&self) -> BytesMut {
        let message = self.to_string();
        match self {
            Self::NotLeader(error) => {
                ErrorImpl::with_data(StringError::from(message), error.clone())
                    .encode(LabErrorKind::NotLeader)
            }
            Self::QuorumNotEnough { cluster, got } => ErrorImpl::with_data(
                StringError::from(message),
                (cluster.clone(), got.iter().copied().collect::<Vec<u64>>()),
            )
            .encode(LabErrorKind::QuorumNotEnough),
            other => ErrorImpl::<StringError, ()>::with_source(StringError::from(message))
                .encode(other.kind()),
        }
    }

    fn decode(byte: BytesMut) -> Self {
        let mut decoder = ErrorDecoder::new(byte);
        match decoder.kind() {
            LabErrorKind::NotLeader => match decoder.get_data::<ForwardToLeader<Config>>() {
                Some(error) => Self::NotLeader(error),
                None => Self::Other(decoder.source.to_string()),
            },
            LabErrorKind::LeaderNotReady => Self::LeaderNotReady,
            LabErrorKind::QuorumNotEnough => match decoder.get_data::<(String, Vec<u64>)>() {
                Some((cluster, got)) => Self::QuorumNotEnough {
                    cluster,
                    got: got.into_iter().collect(),
                },
                None => Self::Other(decoder.source.to_string()),
            },
            LabErrorKind::IO => Self::IO(io::Error::other(decoder.source.to_string())),
            LabErrorKind::Raft
            | LabErrorKind::Rpc
            | LabErrorKind::Other
            | LabErrorKind::Unknown => Self::Other(decoder.source.to_string()),
        }
    }

    fn should_retry(&self) -> bool {
        self.retry_leader()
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

impl From<IOError> for LabError {
    fn from(value: IOError) -> Self {
        Self::IO(value.into_raw())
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

impl From<WaitError> for LabError {
    fn from(value: WaitError) -> Self {
        match value {
            WaitError::Timeout(..) => Self::other(value),
            WaitError::ShuttingDown => Self::Raft(Fatal::Stopped),
        }
    }
}

impl From<openraft_core::ConfigError> for LabError {
    fn from(value: openraft_core::ConfigError) -> Self {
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

/// Storage backends such as `curvine-rocksdb` report `CommonError`, which is
/// already `Send + Sync` and boxed.
impl From<CommonError> for LabError {
    fn from(value: CommonError) -> Self {
        Self::IO(io::Error::other(value))
    }
}

/// The raw RocksDB iterator reports `rocksdb::Error`, distinct from the boxed
/// `CommonError` the engine methods return.
impl From<curvine_rocksdb::Error> for LabError {
    fn from(value: curvine_rocksdb::Error) -> Self {
        Self::IO(io::Error::other(value))
    }
}

/// [`openraft_core::Raft::shutdown`] joins the core task, which fails if that
/// task panicked or was cancelled.
impl From<tokio::task::JoinError> for LabError {
    fn from(value: tokio::task::JoinError) -> Self {
        Self::IO(io::Error::other(value))
    }
}

impl From<prost::DecodeError> for LabError {
    fn from(value: prost::DecodeError) -> Self {
        Self::IO(io::Error::new(io::ErrorKind::InvalidData, value))
    }
}

impl From<prost::EncodeError> for LabError {
    fn from(value: prost::EncodeError) -> Self {
        Self::IO(io::Error::new(io::ErrorKind::InvalidData, value))
    }
}

impl From<String> for LabError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

impl From<LabError> for io::Error {
    fn from(value: LabError) -> Self {
        match value {
            LabError::IO(error) => error,
            other => io::Error::new(other.io_kind(), other.to_string()),
        }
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

    #[test]
    fn ctx_appends_location_and_keeps_io_kind() {
        let error = LabError::invalid("bad index").ctx("(lab.rs:1)");

        assert_eq!(error.io_kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("(lab.rs:1)"));
    }

    #[test]
    fn should_retry_mirrors_retry_leader() {
        assert!(LabError::from(forward(2)).should_retry());
        assert!(!LabError::from(io::Error::other("disk full")).should_retry());
    }

    #[test]
    fn routing_errors_survive_the_wire_round_trip() {
        let not_leader = LabError::from(forward(2).with_reason(ForwardReason::LeadershipTransfer));
        let decoded = LabError::decode(not_leader.encode());
        assert!(matches!(&decoded, LabError::NotLeader(f) if f.leader_id == Some(2)));
        assert_eq!(
            decoded.forward_reason(),
            Some(ForwardReason::LeadershipTransfer)
        );
        assert!(decoded.should_retry());
        assert_eq!(decoded.to_string(), not_leader.to_string());

        let not_ready = LabError::from(ForwardToLeader::<Config>::empty());
        let decoded = LabError::decode(not_ready.encode());
        assert!(matches!(decoded, LabError::LeaderNotReady));
        assert!(decoded.should_retry());

        let quorum = LabError::QuorumNotEnough {
            cluster: "1,2,3".to_string(),
            got: BTreeSet::from([1, 2]),
        };
        let decoded = LabError::decode(quorum.encode());
        assert!(matches!(
            &decoded,
            LabError::QuorumNotEnough { cluster, got }
                if cluster == "1,2,3" && got == &BTreeSet::from([1, 2])
        ));
        assert!(decoded.should_retry());

        let io_error = LabError::from(io::Error::new(io::ErrorKind::InvalidData, "bad payload"));
        let decoded = LabError::decode(io_error.encode());
        assert!(matches!(&decoded, LabError::IO(_)));
        assert_eq!(decoded.to_string(), "bad payload");
        assert!(!decoded.should_retry());

        let other = LabError::other("boom");
        let decoded = LabError::decode(other.encode());
        assert_eq!(decoded.to_string(), "boom");
        assert!(!decoded.should_retry());
    }

    #[tokio::test]
    async fn join_error_maps_to_io() {
        let handle = tokio::spawn(async { panic!("core task panicked") });
        let error = LabError::from(handle.await.unwrap_err());

        assert!(matches!(&error, LabError::IO(_)));
        assert!(!error.retry_leader());
    }

    #[test]
    fn io_error_retries_at_once() {
        let error = LabError::from(io::Error::other("connection reset"));
        assert!(matches!(error.into_rpc_error(2), RPCError::Network(_)));

        let error = LabError::invalid("malformed header");
        assert!(matches!(error.into_rpc_error(2), RPCError::Network(_)));
    }

    #[test]
    fn remote_error_backs_off() {
        let error = LabError::other("raft stopped");
        assert!(matches!(error.into_rpc_error(2), RPCError::Unreachable(_)));
    }

    #[test]
    fn rpc_error_passes_through() {
        let error = LabError::RPC(RPCError::Unreachable(Unreachable::from_string("stopped")));
        let rpc = error.into_rpc_error(2);

        assert!(matches!(rpc, RPCError::Unreachable(e) if e.to_string().contains("stopped")));
    }

    #[test]
    fn streaming_error_keeps_the_classification() {
        assert!(matches!(
            LabError::from(io::Error::other("connection reset")).into_streaming_error(2),
            StreamingError::Network(_)
        ));
        assert!(matches!(
            LabError::other("raft stopped").into_streaming_error(2),
            StreamingError::Unreachable(_)
        ));
    }
}
