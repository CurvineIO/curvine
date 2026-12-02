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
use std::collections::BTreeSet;

use openraft_core::entry::EntryPayload;
use openraft_core::entry::RaftEntry;
use openraft_core::type_config::alias::LeaderIdOf;
use openraft_core::type_config::alias::MembershipOf;
use openraft_core::type_config::alias::PayloadOf;
use openraft_core::type_config::alias::SnapshotMetaOf;
use openraft_core::type_config::alias::StoredMembershipOf;
use openraft_core::vote::RaftLeaderId;

use crate::codec::{
    AppliedIndexProto, ApplyStateProto, EntryPayloadProto, EntryProto, LogIdProto,
    MembershipConfig, MembershipNode, MembershipProto, SnapshotDataProto, SnapshotFileInfoProto,
    SnapshotFileListProto, SnapshotProto, StoredMembershipProto,
};
use crate::types::AppliedIndex;
use crate::types::ApplyState;
use crate::types::LabCommand;
use crate::types::LabNode;
use crate::types::SnapshotData;
use crate::types::SnapshotFileInfo;
use crate::types::SnapshotFileList;
use crate::types::StoredSnapshot;
use crate::{Config, Entry, LabError, LabResult, LogId};

pub struct ProtoUtils;

impl ProtoUtils {
    pub fn log_id_to_proto(log_id: &LogId) -> LogIdProto {
        LogIdProto {
            term: log_id.leader_id.term,
            node_id: log_id.leader_id.node_id,
            index: log_id.index,
        }
    }

    pub fn log_id_from_proto(proto: LogIdProto) -> LogId {
        LogId::new(
            <LeaderIdOf<Config> as RaftLeaderId>::new(proto.term, proto.node_id),
            proto.index,
        )
    }

    pub fn entry_to_proto(entry: &Entry) -> EntryProto {
        let (payload_kind, normal, membership) = match &entry.payload {
            EntryPayload::Blank => (EntryPayloadProto::Blank, Vec::new(), None),
            EntryPayload::Normal(command) => {
                (EntryPayloadProto::Normal, command.as_bytes().to_vec(), None)
            }
            EntryPayload::Membership(membership) => (
                EntryPayloadProto::Membership,
                Vec::new(),
                Some(Self::membership_to_proto(membership)),
            ),
        };

        EntryProto {
            log_id: Some(Self::log_id_to_proto(&entry.log_id)),
            payload_kind: payload_kind as i32,
            normal,
            membership,
        }
    }

    pub fn entry_from_proto(proto: EntryProto) -> LabResult<Entry> {
        let log_id = proto
            .log_id
            .ok_or_else(|| LabError::invalid("entry has no log id"))?;
        let log_id = Self::log_id_from_proto(log_id);

        let payload_kind = EntryPayloadProto::from_i32(proto.payload_kind).ok_or_else(|| {
            LabError::invalid(format!(
                "unknown entry payload kind: {}",
                proto.payload_kind
            ))
        })?;

        let payload: PayloadOf<Config> = match payload_kind {
            EntryPayloadProto::Blank => {
                if !proto.normal.is_empty() || proto.membership.is_some() {
                    return Err(LabError::invalid("blank entry carries a payload"));
                }
                EntryPayload::Blank
            }
            EntryPayloadProto::Normal => {
                if proto.membership.is_some() {
                    return Err(LabError::invalid("normal entry carries a membership"));
                }
                EntryPayload::Normal(LabCommand::new(proto.normal))
            }
            EntryPayloadProto::Membership => {
                if !proto.normal.is_empty() {
                    return Err(LabError::invalid("membership entry carries a command"));
                }
                let membership = proto
                    .membership
                    .ok_or_else(|| LabError::invalid("membership entry has no membership"))?;
                EntryPayload::Membership(Self::membership_from_proto(membership)?)
            }
            EntryPayloadProto::Unknown => {
                return Err(LabError::invalid("entry payload kind is unset"))
            }
        };

        Ok(<Entry as RaftEntry>::new(log_id, payload))
    }

    pub fn membership_to_proto(membership: &MembershipOf<Config>) -> MembershipProto {
        let configs = membership
            .get_joint_config()
            .iter()
            .map(|config| MembershipConfig {
                node_ids: config.iter().copied().collect(),
            })
            .collect();

        let nodes = membership
            .nodes()
            .map(|(node_id, node)| MembershipNode {
                node_id: *node_id,
                hostname: node.hostname.clone(),
                port: node.port as u32,
            })
            .collect();

        MembershipProto { configs, nodes }
    }

    pub fn membership_from_proto(proto: MembershipProto) -> LabResult<MembershipOf<Config>> {
        let configs: Vec<BTreeSet<u64>> = proto
            .configs
            .into_iter()
            .map(|config| config.node_ids.into_iter().collect())
            .collect();

        let nodes: BTreeMap<u64, LabNode> = proto
            .nodes
            .into_iter()
            .map(|node| {
                let port = u16::try_from(node.port).map_err(|_| {
                    LabError::invalid(format!("node port out of range: {}", node.port))
                })?;
                Ok((node.node_id, LabNode::new(node.hostname, port)))
            })
            .collect::<LabResult<_>>()?;

        MembershipOf::<Config>::new(configs, nodes)
            .map_err(|e| LabError::invalid(format!("invalid membership: {e:?}")))
    }

    pub fn stored_membership_to_proto(
        stored: &StoredMembershipOf<Config>,
    ) -> StoredMembershipProto {
        StoredMembershipProto {
            log_id: stored.log_id().as_ref().map(Self::log_id_to_proto),
            membership: Some(Self::membership_to_proto(stored.membership())),
        }
    }

    pub fn stored_membership_from_proto(
        proto: StoredMembershipProto,
    ) -> LabResult<StoredMembershipOf<Config>> {
        let log_id = proto.log_id.map(Self::log_id_from_proto);
        let membership = proto
            .membership
            .ok_or_else(|| LabError::invalid("stored membership has no membership"))?;
        let membership = Self::membership_from_proto(membership)?;
        Ok(StoredMembershipOf::<Config>::new(log_id, membership))
    }

    pub fn applied_index_to_proto(applied: &AppliedIndex) -> AppliedIndexProto {
        AppliedIndexProto {
            term: applied.term,
            index: applied.index,
            op_id: applied.op_id,
            rpc_id: applied.rpc_id,
        }
    }

    pub fn applied_index_from_proto(proto: AppliedIndexProto) -> AppliedIndex {
        AppliedIndex {
            term: proto.term,
            index: proto.index,
            op_id: proto.op_id,
            rpc_id: proto.rpc_id,
        }
    }

    pub fn apply_state_to_proto(apply_state: &ApplyState) -> ApplyStateProto {
        ApplyStateProto {
            applied: Some(Self::applied_index_to_proto(&apply_state.applied)),
            ufs_applied: Some(Self::applied_index_to_proto(&apply_state.ufs_applied)),
        }
    }

    pub fn apply_state_from_proto(proto: ApplyStateProto) -> LabResult<ApplyState> {
        let applied = proto
            .applied
            .ok_or_else(|| LabError::invalid("apply state has no applied index"))?;
        let ufs_applied = proto
            .ufs_applied
            .ok_or_else(|| LabError::invalid("apply state has no ufs applied index"))?;
        Ok(ApplyState {
            applied: Self::applied_index_from_proto(applied),
            ufs_applied: Self::applied_index_from_proto(ufs_applied),
        })
    }

    pub fn snapshot_file_list_to_proto(list: &SnapshotFileList) -> SnapshotFileListProto {
        SnapshotFileListProto {
            dir: list.dir.clone(),
            files: list
                .files
                .iter()
                .map(|file| SnapshotFileInfoProto {
                    path: file.path.clone(),
                    mtime: file.mtime,
                    ctime: file.ctime,
                    len: file.len,
                    checksum: file.checksum,
                })
                .collect(),
        }
    }

    pub fn snapshot_file_list_from_proto(proto: SnapshotFileListProto) -> SnapshotFileList {
        SnapshotFileList {
            dir: proto.dir,
            files: proto
                .files
                .into_iter()
                .map(|file| SnapshotFileInfo {
                    path: file.path,
                    mtime: file.mtime,
                    ctime: file.ctime,
                    len: file.len,
                    checksum: file.checksum,
                })
                .collect(),
        }
    }

    pub fn snapshot_data_to_proto(data: &SnapshotData) -> SnapshotDataProto {
        SnapshotDataProto {
            node_id: data.node_id,
            create_time: data.create_time,
            bytes_data: data.bytes_data.clone(),
            files_data: data
                .files_data
                .as_ref()
                .map(Self::snapshot_file_list_to_proto),
            apply_state: Some(Self::apply_state_to_proto(&data.apply_state)),
            bytes_checksum: data.bytes_checksum,
        }
    }

    pub fn snapshot_data_from_proto(proto: SnapshotDataProto) -> LabResult<SnapshotData> {
        let apply_state = proto
            .apply_state
            .ok_or_else(|| LabError::invalid("snapshot has no apply state"))?;
        Ok(SnapshotData {
            node_id: proto.node_id,
            create_time: proto.create_time,
            bytes_data: proto.bytes_data,
            files_data: proto.files_data.map(Self::snapshot_file_list_from_proto),
            apply_state: Self::apply_state_from_proto(apply_state)?,
            bytes_checksum: proto.bytes_checksum,
        })
    }

    pub fn snapshot_to_proto(snapshot: &StoredSnapshot) -> SnapshotProto {
        SnapshotProto {
            last_log_id: snapshot
                .meta
                .last_log_id
                .as_ref()
                .map(Self::log_id_to_proto),
            last_membership: Some(Self::stored_membership_to_proto(
                &snapshot.meta.last_membership,
            )),
            data: Some(Self::snapshot_data_to_proto(&snapshot.data)),
        }
    }

    pub fn snapshot_from_proto(proto: SnapshotProto) -> LabResult<StoredSnapshot> {
        let last_membership = proto
            .last_membership
            .ok_or_else(|| LabError::invalid("snapshot has no last membership"))?;
        let data = proto
            .data
            .ok_or_else(|| LabError::invalid("snapshot has no data"))?;
        let meta = SnapshotMetaOf::<Config> {
            last_log_id: proto.last_log_id.map(Self::log_id_from_proto),
            last_membership: Self::stored_membership_from_proto(last_membership)?,
        };
        let snapshot = StoredSnapshot {
            meta,
            data: Self::snapshot_data_from_proto(data)?,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }
}
