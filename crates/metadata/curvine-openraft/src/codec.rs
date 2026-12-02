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

use openraft_core::type_config::alias::LeaderIdOf;
use openraft_core::vote::RaftLeaderId;
use openraft_core::vote::RaftVote;
use prost::Message;

use crate::proto_utils::ProtoUtils;
use crate::{Config, Entry, LabResult, LogId, StoredSnapshot, Vote};

include!(concat!(env!("OUT_DIR"), "/protos/openraft_lab.rs"));

pub trait LabCodec: Sized {
    fn encode(&self) -> Vec<u8>;

    fn decode(bytes: &[u8]) -> LabResult<Self>;
}

impl LabCodec for LogId {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::log_id_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = LogIdProto::decode(bytes)?;
        Ok(ProtoUtils::log_id_from_proto(proto))
    }
}

impl LabCodec for Vote {
    fn encode(&self) -> Vec<u8> {
        VoteProto {
            term: self.leader_id.term,
            node_id: self.leader_id.node_id,
            committed: self.committed,
        }
        .encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = VoteProto::decode(bytes)?;
        Ok(<Vote as RaftVote>::from_leader_id(
            <LeaderIdOf<Config> as RaftLeaderId>::new(proto.term, proto.node_id),
            proto.committed,
        ))
    }
}

impl LabCodec for Entry {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::entry_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        let proto = EntryProto::decode(bytes)?;
        ProtoUtils::entry_from_proto(proto)
    }
}

impl LabCodec for StoredSnapshot {
    fn encode(&self) -> Vec<u8> {
        ProtoUtils::snapshot_to_proto(self).encode_to_vec()
    }

    fn decode(bytes: &[u8]) -> LabResult<Self> {
        ProtoUtils::snapshot_from_proto(SnapshotProto::decode(bytes)?)
    }
}
