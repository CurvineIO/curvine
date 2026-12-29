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

use bytes::BytesMut;
use openraft_core::raft::{
    AppendEntriesRequest, SnapshotResponse, StreamAppendResult, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft_core::type_config::alias::{SnapshotOf, StoredMembershipOf, VoteOf};
use prost::Message;

use crate::proto_utils::ProtoUtils;
use crate::{Config, Entry, LabResult, LogId, SnapshotData, StoredSnapshot, Vote};

include!(concat!(env!("OUT_DIR"), "/protos/openraft_lab.rs"));

pub trait LabCodec: Sized {
    type Proto: prost::Message + Default;

    fn to_proto(&self) -> Self::Proto;

    fn from_proto(proto: Self::Proto) -> LabResult<Self>;

    fn encode(&self) -> LabResult<BytesMut> {
        let t = self.to_proto();
        let mut buf = BytesMut::with_capacity(t.encoded_len());
        t.encode(&mut buf)?;
        Ok(buf)
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        Self::from_proto(Self::Proto::decode(bytes)?)
    }
}

impl LabCodec for LogId {
    type Proto = LogIdProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::log_id_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::log_id_from_proto(proto)
    }
}

impl LabCodec for Vote {
    type Proto = VoteProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::vote_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::vote_from_proto(proto)
    }
}

impl LabCodec for Entry {
    type Proto = EntryProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::entry_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::entry_from_proto(proto)
    }
}

impl LabCodec for StoredSnapshot {
    type Proto = SnapshotProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::snapshot_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::snapshot_from_proto(proto)
    }
}

impl LabCodec for StoredMembershipOf<Config> {
    type Proto = StoredMembershipProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::stored_membership_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::stored_membership_from_proto(proto)
    }
}

impl LabCodec for AppendEntriesRequest<Config> {
    type Proto = AppendEntriesRequestProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::append_entries_request_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::append_entries_request_from_proto(proto)
    }
}

impl LabCodec for StreamAppendResult<Config> {
    type Proto = AppendEntriesResponseProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::append_entries_response_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::append_entries_response_from_proto(proto)
    }
}

impl LabCodec for VoteRequest<Config> {
    type Proto = VoteRequestProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::vote_request_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::vote_request_from_proto(proto)
    }
}

impl LabCodec for VoteResponse<Config> {
    type Proto = VoteResponseProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::vote_response_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::vote_response_from_proto(proto)
    }
}

impl LabCodec for TransferLeaderRequest<Config> {
    type Proto = TransferLeaderRequestProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::transfer_leader_request_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::transfer_leader_request_from_proto(proto)
    }
}

impl LabCodec for TransferLeaderResponse<Config> {
    type Proto = TransferLeaderResponseProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::transfer_leader_response_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::transfer_leader_response_from_proto(proto)
    }
}

impl LabCodec for SnapshotResponse<Config> {
    type Proto = SnapshotResponseProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::snapshot_response_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::snapshot_response_from_proto(proto)
    }
}

pub struct ReportSnapshotRequest {
    pub snapshot: StoredSnapshot,
}

pub struct ReportSnapshotResponse {
    pub accepted: bool,
}

pub struct FullSnapshot {
    pub vote: VoteOf<Config>,
    pub snapshot: SnapshotOf<Config, SnapshotData>,
}

impl LabCodec for FullSnapshot {
    type Proto = FullSnapshotRequestProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::full_snapshot_request_to_proto(&self.vote, &self.snapshot)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        let (vote, snapshot) = ProtoUtils::full_snapshot_request_from_proto(proto)?;
        Ok(Self { vote, snapshot })
    }
}

impl LabCodec for ReportSnapshotRequest {
    type Proto = ReportSnapshotRequestProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::report_snapshot_request_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::report_snapshot_request_from_proto(proto)
    }
}

impl LabCodec for ReportSnapshotResponse {
    type Proto = ReportSnapshotResponseProto;

    fn to_proto(&self) -> Self::Proto {
        ProtoUtils::report_snapshot_response_to_proto(self)
    }

    fn from_proto(proto: Self::Proto) -> LabResult<Self> {
        ProtoUtils::report_snapshot_response_from_proto(proto)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use openraft_core::entry::EntryPayload;
    use openraft_core::entry::RaftEntry;
    use openraft_core::type_config::alias::{LeaderIdOf, MembershipOf};
    use openraft_core::vote::RaftLeaderId;

    use super::*;
    use crate::{LabCommand, LabNode};

    fn log_id(term: u64, index: u64) -> LogId {
        let leader_id = <LeaderIdOf<Config> as RaftLeaderId>::new(term, 1);
        LogId::new(leader_id, index)
    }

    #[test]
    fn entry_codec_round_trips_normal_and_membership_payloads() {
        let normal = <Entry as RaftEntry>::new(
            log_id(2, 8),
            EntryPayload::Normal(LabCommand::new(b"journal-batch".to_vec())),
        );
        assert_eq!(Entry::decode(&normal.encode().unwrap()).unwrap(), normal);

        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap();
        let with_membership =
            <Entry as RaftEntry>::new(log_id(2, 9), EntryPayload::Membership(membership));
        assert_eq!(
            Entry::decode(&with_membership.encode().unwrap()).unwrap(),
            with_membership
        );
    }
}
