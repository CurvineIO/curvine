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
use openraft_core::raft::{
    AppendEntriesRequest, SnapshotResponse, StreamAppendError, StreamAppendResult,
    TransferLeaderError, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft_core::type_config::alias::LeaderIdOf;
use openraft_core::type_config::alias::MembershipOf;
use openraft_core::type_config::alias::PayloadOf;
use openraft_core::type_config::alias::SnapshotMetaOf;
use openraft_core::type_config::alias::SnapshotOf;
use openraft_core::type_config::alias::StoredMembershipOf;
use openraft_core::vote::RaftLeaderId;
use openraft_core::vote::RaftVote;

use crate::codec::{
    transfer_leader_error_proto, AppendEntriesRequestProto, AppendEntriesResponseProto,
    AppendErrorProto, EntryPayloadProto, EntryProto, FullSnapshotRequestProto, LeaderIdProto,
    LogIdProto, MembershipConfig, MembershipNode, MembershipProto, ReportSnapshotRequest,
    ReportSnapshotRequestProto, ReportSnapshotResponse, ReportSnapshotResponseProto,
    SnapshotDataProto, SnapshotFileInfoProto, SnapshotFileListProto, SnapshotMetaProto,
    SnapshotProto, SnapshotResponseProto, StoredMembershipProto, TransferLeaderErrorProto,
    TransferLeaderRequestProto, TransferLeaderResponseProto, VoteProto, VoteRequestProto,
    VoteResponseProto,
};
use crate::types::LabCommand;
use crate::types::LabNode;
use crate::types::SnapshotData;
use crate::types::SnapshotFileInfo;
use crate::types::SnapshotFileList;
use crate::types::StoredSnapshot;
use crate::{Config, Entry, LabError, LabResult, LogId, Vote};

pub struct ProtoUtils;

impl ProtoUtils {
    pub fn leader_id_to_proto(leader_id: &LeaderIdOf<Config>) -> LeaderIdProto {
        LeaderIdProto {
            term: leader_id.term,
            node_id: leader_id.node_id,
        }
    }

    pub fn leader_id_from_proto(proto: LeaderIdProto) -> LeaderIdOf<Config> {
        <LeaderIdOf<Config> as RaftLeaderId>::new(proto.term, proto.node_id)
    }

    pub fn log_id_to_proto(log_id: &LogId) -> LogIdProto {
        LogIdProto {
            leader_id: Some(Self::leader_id_to_proto(&log_id.leader_id)),
            index: log_id.index,
        }
    }

    pub fn log_id_from_proto(proto: LogIdProto) -> LabResult<LogId> {
        let leader_id = proto
            .leader_id
            .ok_or_else(|| LabError::invalid("log id has no leader id"))?;
        Ok(LogId::new(
            Self::leader_id_from_proto(leader_id),
            proto.index,
        ))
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
        let log_id = Self::log_id_from_proto(log_id)?;

        let payload_kind = EntryPayloadProto::from_i32(proto.payload_kind).ok_or_else(|| {
            LabError::invalid(format!(
                "unknown entry payload kind: {}",
                proto.payload_kind
            ))
        })?;

        let payload: PayloadOf<Config> = match payload_kind {
            EntryPayloadProto::Blank => {
                if !proto.normal.is_empty() || proto.membership.is_some() {
                    return Err(LabError::invalid(
                        "blank entry must not carry normal payload or membership",
                    ));
                }
                EntryPayload::Blank
            }
            EntryPayloadProto::Normal => {
                if proto.membership.is_some() {
                    return Err(LabError::invalid("normal entry must not carry membership"));
                }
                EntryPayload::Normal(LabCommand::new(proto.normal))
            }
            EntryPayloadProto::Membership => {
                if !proto.normal.is_empty() {
                    return Err(LabError::invalid(
                        "membership entry must not carry normal payload",
                    ));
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
                port: node.port,
            })
            .collect();

        MembershipProto { configs, nodes }
    }

    pub fn membership_from_proto(proto: MembershipProto) -> LabResult<MembershipOf<Config>> {
        let mut configs = Vec::with_capacity(proto.configs.len());
        for config in proto.configs {
            let mut voter_ids = BTreeSet::new();
            for node_id in config.node_ids {
                if !voter_ids.insert(node_id) {
                    return Err(LabError::invalid(format!(
                        "duplicate node id {node_id} in membership config"
                    )));
                }
            }
            configs.push(voter_ids);
        }

        let mut nodes: BTreeMap<u64, LabNode> = BTreeMap::new();
        for node in proto.nodes {
            let node_id = node.node_id;
            if nodes
                .insert(node_id, LabNode::new(node.hostname, node.port))
                .is_some()
            {
                return Err(LabError::invalid(format!(
                    "duplicate node id {node_id} in membership"
                )));
            }
        }

        MembershipOf::<Config>::new(configs, nodes)
            .map_err(|e| LabError::invalid(format!("invalid membership: {}", e)))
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
        let log_id = proto.log_id.map(Self::log_id_from_proto).transpose()?;
        let membership = proto
            .membership
            .ok_or_else(|| LabError::invalid("stored membership has no membership"))?;
        let membership = Self::membership_from_proto(membership)?;
        Ok(StoredMembershipOf::<Config>::new(log_id, membership))
    }

    pub fn snapshot_file_info_to_proto(info: &SnapshotFileInfo) -> SnapshotFileInfoProto {
        SnapshotFileInfoProto {
            path: info.path.clone(),
            mtime: info.mtime,
            len: info.len,
        }
    }

    pub fn snapshot_file_info_from_proto(proto: SnapshotFileInfoProto) -> SnapshotFileInfo {
        SnapshotFileInfo {
            path: proto.path,
            mtime: proto.mtime,
            len: proto.len,
        }
    }

    pub fn snapshot_file_list_to_proto(list: &SnapshotFileList) -> SnapshotFileListProto {
        SnapshotFileListProto {
            dir: list.dir.clone(),
            files: list
                .files
                .iter()
                .map(Self::snapshot_file_info_to_proto)
                .collect(),
        }
    }

    pub fn snapshot_file_list_from_proto(proto: SnapshotFileListProto) -> SnapshotFileList {
        SnapshotFileList {
            dir: proto.dir,
            files: proto
                .files
                .into_iter()
                .map(Self::snapshot_file_info_from_proto)
                .collect(),
        }
    }

    pub fn snapshot_data_to_proto(data: &SnapshotData) -> SnapshotDataProto {
        SnapshotDataProto {
            node_id: data.node_id,
            files_data: Some(Self::snapshot_file_list_to_proto(&data.files_data)),
            ufs_applied: data.ufs_applied.as_ref().map(Self::log_id_to_proto),
            op_id: data.op_id,
        }
    }

    pub fn snapshot_data_from_proto(proto: SnapshotDataProto) -> LabResult<SnapshotData> {
        let files_data = proto
            .files_data
            .ok_or_else(|| LabError::invalid("snapshot has no file list"))?;
        Ok(SnapshotData {
            node_id: proto.node_id,
            files_data: Self::snapshot_file_list_from_proto(files_data),
            ufs_applied: proto.ufs_applied.map(Self::log_id_from_proto).transpose()?,
            op_id: proto.op_id,
        })
    }

    pub fn snapshot_to_proto(snapshot: &StoredSnapshot) -> SnapshotProto {
        SnapshotProto {
            meta: Some(Self::snapshot_meta_to_proto(&snapshot.meta)),
            data: Some(Self::snapshot_data_to_proto(&snapshot.data)),
        }
    }

    pub fn snapshot_from_proto(proto: SnapshotProto) -> LabResult<StoredSnapshot> {
        let meta = proto
            .meta
            .ok_or_else(|| LabError::invalid("snapshot has no meta"))?;
        let data = proto
            .data
            .ok_or_else(|| LabError::invalid("snapshot has no data"))?;
        Ok(StoredSnapshot {
            meta: Self::snapshot_meta_from_proto(meta)?,
            data: Self::snapshot_data_from_proto(data)?,
        })
    }

    pub fn vote_to_proto(vote: &Vote) -> VoteProto {
        VoteProto {
            leader_id: Some(Self::leader_id_to_proto(&vote.leader_id)),
            committed: vote.committed,
        }
    }

    pub fn vote_from_proto(proto: VoteProto) -> LabResult<Vote> {
        let leader_id = proto
            .leader_id
            .ok_or_else(|| LabError::invalid("vote has no leader id"))?;
        Ok(<Vote as RaftVote>::from_leader_id(
            Self::leader_id_from_proto(leader_id),
            proto.committed,
        ))
    }

    pub fn snapshot_meta_to_proto(meta: &SnapshotMetaOf<Config>) -> SnapshotMetaProto {
        SnapshotMetaProto {
            last_log_id: meta.last_log_id.as_ref().map(Self::log_id_to_proto),
            last_membership: Some(Self::stored_membership_to_proto(&meta.last_membership)),
        }
    }

    pub fn snapshot_meta_from_proto(proto: SnapshotMetaProto) -> LabResult<SnapshotMetaOf<Config>> {
        let last_membership = proto
            .last_membership
            .ok_or_else(|| LabError::invalid("snapshot meta has no membership"))?;
        Ok(SnapshotMetaOf::<Config> {
            last_log_id: proto.last_log_id.map(Self::log_id_from_proto).transpose()?,
            last_membership: Self::stored_membership_from_proto(last_membership)?,
        })
    }

    pub fn append_entries_request_to_proto(
        req: &AppendEntriesRequest<Config>,
    ) -> AppendEntriesRequestProto {
        AppendEntriesRequestProto {
            vote: Some(Self::vote_to_proto(&req.vote)),
            prev_log_id: req.prev_log_id.as_ref().map(Self::log_id_to_proto),
            entries: req.entries.iter().map(Self::entry_to_proto).collect(),
            leader_commit: req.leader_commit.as_ref().map(Self::log_id_to_proto),
        }
    }

    pub fn append_entries_request_from_proto(
        proto: AppendEntriesRequestProto,
    ) -> LabResult<AppendEntriesRequest<Config>> {
        let vote = proto
            .vote
            .ok_or_else(|| LabError::invalid("append entries has no vote"))?;
        Ok(AppendEntriesRequest {
            vote: Self::vote_from_proto(vote)?,
            prev_log_id: proto.prev_log_id.map(Self::log_id_from_proto).transpose()?,
            entries: proto
                .entries
                .into_iter()
                .map(Self::entry_from_proto)
                .collect::<LabResult<_>>()?,
            leader_commit: proto
                .leader_commit
                .map(Self::log_id_from_proto)
                .transpose()?,
        })
    }

    pub fn append_entries_response_to_proto(
        result: &StreamAppendResult<Config>,
    ) -> AppendEntriesResponseProto {
        match result {
            Ok(log_id) => AppendEntriesResponseProto {
                success: true,
                log_id: log_id.as_ref().map(Self::log_id_to_proto),
                error: None,
            },
            Err(StreamAppendError::Conflict(log_id)) => AppendEntriesResponseProto {
                success: false,
                log_id: None,
                error: Some(AppendErrorProto {
                    conflict: Some(Self::log_id_to_proto(log_id)),
                    higher_vote: None,
                }),
            },
            Err(StreamAppendError::HigherVote(vote)) => AppendEntriesResponseProto {
                success: false,
                log_id: None,
                error: Some(AppendErrorProto {
                    conflict: None,
                    higher_vote: Some(Self::vote_to_proto(vote)),
                }),
            },
        }
    }

    pub fn append_entries_response_from_proto(
        proto: AppendEntriesResponseProto,
    ) -> LabResult<StreamAppendResult<Config>> {
        if proto.success {
            if proto.error.is_some() {
                return Err(LabError::invalid(
                    "successful append entries response must not carry an error",
                ));
            }
            return Ok(Ok(proto.log_id.map(Self::log_id_from_proto).transpose()?));
        }

        if proto.log_id.is_some() {
            return Err(LabError::invalid(
                "append entries rejection must not carry log_id",
            ));
        }

        let error = proto
            .error
            .ok_or_else(|| LabError::invalid("append entries rejection has no error"))?;
        if error.conflict.is_some() && error.higher_vote.is_some() {
            return Err(LabError::invalid(
                "append entries rejection has both conflict and higher_vote",
            ));
        }
        if let Some(log_id) = error.conflict {
            return Ok(Err(StreamAppendError::Conflict(Self::log_id_from_proto(
                log_id,
            )?)));
        }
        if let Some(vote) = error.higher_vote {
            return Ok(Err(StreamAppendError::HigherVote(Self::vote_from_proto(
                vote,
            )?)));
        }
        Err(LabError::invalid("append entries rejection is empty"))
    }

    pub fn vote_request_to_proto(req: &VoteRequest<Config>) -> VoteRequestProto {
        VoteRequestProto {
            vote: Some(Self::vote_to_proto(&req.vote)),
            last_log_id: req.last_log_id.as_ref().map(Self::log_id_to_proto),
            leadership_transfer_from: req
                .leadership_transfer_from
                .as_ref()
                .map(Self::vote_to_proto),
        }
    }

    pub fn vote_request_from_proto(proto: VoteRequestProto) -> LabResult<VoteRequest<Config>> {
        let vote = proto
            .vote
            .ok_or_else(|| LabError::invalid("vote request has no vote"))?;
        Ok(VoteRequest {
            vote: Self::vote_from_proto(vote)?,
            last_log_id: proto.last_log_id.map(Self::log_id_from_proto).transpose()?,
            leadership_transfer_from: proto
                .leadership_transfer_from
                .map(Self::vote_from_proto)
                .transpose()?,
        })
    }

    pub fn vote_response_to_proto(resp: &VoteResponse<Config>) -> VoteResponseProto {
        VoteResponseProto {
            vote: Some(Self::vote_to_proto(&resp.vote)),
            vote_granted: resp.vote_granted,
            last_log_id: resp.last_log_id.as_ref().map(Self::log_id_to_proto),
        }
    }

    pub fn vote_response_from_proto(proto: VoteResponseProto) -> LabResult<VoteResponse<Config>> {
        let vote = proto
            .vote
            .ok_or_else(|| LabError::invalid("vote response has no vote"))?;
        Ok(VoteResponse {
            vote: Self::vote_from_proto(vote)?,
            vote_granted: proto.vote_granted,
            last_log_id: proto.last_log_id.map(Self::log_id_from_proto).transpose()?,
        })
    }

    pub fn transfer_leader_request_to_proto(
        req: &TransferLeaderRequest<Config>,
    ) -> TransferLeaderRequestProto {
        TransferLeaderRequestProto {
            from_leader: Some(Self::vote_to_proto(req.from_leader())),
            to_node_id: *req.to_node_id(),
            last_log_id: req.last_log_id().map(Self::log_id_to_proto),
        }
    }

    pub fn transfer_leader_request_from_proto(
        proto: TransferLeaderRequestProto,
    ) -> LabResult<TransferLeaderRequest<Config>> {
        let from_leader = proto
            .from_leader
            .ok_or_else(|| LabError::invalid("transfer leader has no sender vote"))?;
        Ok(TransferLeaderRequest::new(
            Self::vote_from_proto(from_leader)?,
            proto.to_node_id,
            proto.last_log_id.map(Self::log_id_from_proto).transpose()?,
        ))
    }

    pub fn transfer_leader_response_to_proto(
        result: &TransferLeaderResponse<Config>,
    ) -> TransferLeaderResponseProto {
        let error = match result {
            Ok(()) => None,
            Err(TransferLeaderError::VoteChanged { expected, actual }) => {
                Some(TransferLeaderErrorProto {
                    kind: transfer_leader_error_proto::Kind::VoteChanged as i32,
                    expected_vote: Some(Self::vote_to_proto(expected)),
                    actual_vote: Some(Self::vote_to_proto(actual)),
                    expected_log_id: None,
                    actual_log_id: None,
                })
            }
            Err(TransferLeaderError::LogNotFlushed { expected, actual }) => {
                Some(TransferLeaderErrorProto {
                    kind: transfer_leader_error_proto::Kind::LogNotFlushed as i32,
                    expected_vote: None,
                    actual_vote: None,
                    expected_log_id: expected.as_ref().map(Self::log_id_to_proto),
                    actual_log_id: actual.as_ref().map(Self::log_id_to_proto),
                })
            }
        };

        TransferLeaderResponseProto {
            ok: error.is_none(),
            error,
        }
    }

    pub fn transfer_leader_response_from_proto(
        proto: TransferLeaderResponseProto,
    ) -> LabResult<TransferLeaderResponse<Config>> {
        if proto.ok {
            if proto.error.is_some() {
                return Err(LabError::invalid(
                    "successful transfer leader response must not carry an error",
                ));
            }
            return Ok(Ok(()));
        }

        let error = proto
            .error
            .ok_or_else(|| LabError::invalid("transfer leader rejection has no error"))?;
        let kind = transfer_leader_error_proto::Kind::from_i32(error.kind).ok_or_else(|| {
            LabError::invalid(format!("unknown transfer leader error: {}", error.kind))
        })?;
        match kind {
            transfer_leader_error_proto::Kind::VoteChanged => {
                if error.expected_log_id.is_some() || error.actual_log_id.is_some() {
                    return Err(LabError::invalid(
                        "vote changed error must not carry log ids",
                    ));
                }
                let expected = error
                    .expected_vote
                    .ok_or_else(|| LabError::invalid("vote changed has no expected vote"))?;
                let actual = error
                    .actual_vote
                    .ok_or_else(|| LabError::invalid("vote changed has no actual vote"))?;
                Ok(Err(TransferLeaderError::VoteChanged {
                    expected: Self::vote_from_proto(expected)?,
                    actual: Self::vote_from_proto(actual)?,
                }))
            }
            transfer_leader_error_proto::Kind::LogNotFlushed => {
                if error.expected_vote.is_some() || error.actual_vote.is_some() {
                    return Err(LabError::invalid(
                        "log not flushed error must not carry votes",
                    ));
                }
                Ok(Err(TransferLeaderError::LogNotFlushed {
                    expected: error
                        .expected_log_id
                        .map(Self::log_id_from_proto)
                        .transpose()?,
                    actual: error
                        .actual_log_id
                        .map(Self::log_id_from_proto)
                        .transpose()?,
                }))
            }
            transfer_leader_error_proto::Kind::Unknown => {
                Err(LabError::invalid("transfer leader error kind is unset"))
            }
        }
    }

    pub fn snapshot_response_to_proto(resp: &SnapshotResponse<Config>) -> SnapshotResponseProto {
        SnapshotResponseProto {
            vote: Some(Self::vote_to_proto(&resp.vote)),
        }
    }

    pub fn snapshot_response_from_proto(
        proto: SnapshotResponseProto,
    ) -> LabResult<SnapshotResponse<Config>> {
        let vote = proto
            .vote
            .ok_or_else(|| LabError::invalid("snapshot response has no vote"))?;
        Ok(SnapshotResponse {
            vote: Self::vote_from_proto(vote)?,
        })
    }

    pub fn full_snapshot_request_to_proto(
        vote: &Vote,
        snapshot: &SnapshotOf<Config, SnapshotData>,
    ) -> FullSnapshotRequestProto {
        FullSnapshotRequestProto {
            vote: Some(Self::vote_to_proto(vote)),
            snapshot: Some(SnapshotProto {
                meta: Some(Self::snapshot_meta_to_proto(&snapshot.meta)),
                data: Some(Self::snapshot_data_to_proto(&snapshot.snapshot)),
            }),
        }
    }

    pub fn full_snapshot_request_from_proto(
        proto: FullSnapshotRequestProto,
    ) -> LabResult<(Vote, SnapshotOf<Config, SnapshotData>)> {
        let vote = proto
            .vote
            .ok_or_else(|| LabError::invalid("full snapshot has no vote"))?;
        let snapshot = proto
            .snapshot
            .ok_or_else(|| LabError::invalid("full snapshot has no snapshot"))?;
        Ok((
            Self::vote_from_proto(vote)?,
            Self::snapshot_from_proto(snapshot)?.into(),
        ))
    }

    pub fn report_snapshot_request_to_proto(
        req: &ReportSnapshotRequest,
    ) -> ReportSnapshotRequestProto {
        ReportSnapshotRequestProto {
            snapshot: Some(Self::snapshot_to_proto(&req.snapshot)),
        }
    }

    pub fn report_snapshot_request_from_proto(
        proto: ReportSnapshotRequestProto,
    ) -> LabResult<ReportSnapshotRequest> {
        let snapshot = proto
            .snapshot
            .ok_or_else(|| LabError::invalid("report snapshot has no snapshot"))?;
        Ok(ReportSnapshotRequest {
            snapshot: Self::snapshot_from_proto(snapshot)?,
        })
    }

    pub fn report_snapshot_response_to_proto(
        resp: &ReportSnapshotResponse,
    ) -> ReportSnapshotResponseProto {
        ReportSnapshotResponseProto {
            accepted: resp.accepted,
        }
    }

    pub fn report_snapshot_response_from_proto(
        proto: ReportSnapshotResponseProto,
    ) -> LabResult<ReportSnapshotResponse> {
        Ok(ReportSnapshotResponse {
            accepted: proto.accepted,
        })
    }
}

#[cfg(test)]
mod tests {
    use openraft_core::entry::EntryPayload;
    use openraft_core::type_config::alias::LeaderIdOf;

    use super::*;

    fn leader_id(term: u64) -> LeaderIdOf<Config> {
        <LeaderIdOf<Config> as RaftLeaderId>::new(term, 1)
    }

    fn vote(term: u64) -> Vote {
        <Vote as RaftVote>::from_leader_id(leader_id(term), true)
    }

    fn log_id(term: u64, index: u64) -> LogId {
        LogId::new(leader_id(term), index)
    }

    #[test]
    fn append_entries_request_round_trip() {
        let req = AppendEntriesRequest {
            vote: vote(2),
            prev_log_id: Some(log_id(1, 7)),
            entries: vec![<Entry as RaftEntry>::new(log_id(2, 8), EntryPayload::Blank)],
            leader_commit: Some(log_id(2, 8)),
        };

        let back = ProtoUtils::append_entries_request_from_proto(
            ProtoUtils::append_entries_request_to_proto(&req),
        )
        .unwrap();

        assert_eq!(back.vote, req.vote);
        assert_eq!(back.prev_log_id, req.prev_log_id);
        assert_eq!(back.entries, req.entries);
        assert_eq!(back.leader_commit, req.leader_commit);
    }

    #[test]
    fn append_entries_response_round_trip() {
        let cases: Vec<StreamAppendResult<Config>> = vec![
            Ok(None),
            Ok(Some(log_id(3, 9))),
            Err(StreamAppendError::Conflict(log_id(3, 4))),
            Err(StreamAppendError::HigherVote(vote(5))),
        ];

        for case in cases {
            let back = ProtoUtils::append_entries_response_from_proto(
                ProtoUtils::append_entries_response_to_proto(&case),
            )
            .unwrap();
            assert_eq!(back, case);
        }
    }

    #[test]
    fn vote_round_trip() {
        let req = VoteRequest {
            vote: vote(4),
            last_log_id: Some(log_id(3, 10)),
            leadership_transfer_from: Some(vote(3)),
        };
        let back =
            ProtoUtils::vote_request_from_proto(ProtoUtils::vote_request_to_proto(&req)).unwrap();
        assert_eq!(back, req);

        let resp = VoteResponse {
            vote: vote(4),
            vote_granted: false,
            last_log_id: None,
        };
        let back = ProtoUtils::vote_response_from_proto(ProtoUtils::vote_response_to_proto(&resp))
            .unwrap();
        assert_eq!(back, resp);
    }

    #[test]
    fn report_snapshot_round_trip() {
        let snapshot = StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(2, 9)),
                last_membership: StoredMembershipOf::<Config>::default(),
            },
            data: SnapshotData {
                node_id: 2,
                files_data: SnapshotFileList {
                    dir: "ck-9".to_string(),
                    files: vec![],
                },
                ufs_applied: Some(log_id(2, 8)),
                op_id: 42,
            },
        };
        let req = ReportSnapshotRequest { snapshot };
        let back = ProtoUtils::report_snapshot_request_from_proto(
            ProtoUtils::report_snapshot_request_to_proto(&req),
        )
        .unwrap();
        assert_eq!(back.snapshot, req.snapshot);

        for accepted in [true, false] {
            let resp = ReportSnapshotResponse { accepted };
            let back = ProtoUtils::report_snapshot_response_from_proto(
                ProtoUtils::report_snapshot_response_to_proto(&resp),
            )
            .unwrap();
            assert_eq!(back.accepted, accepted);
        }
    }

    #[test]
    fn snapshot_response_round_trip() {
        let resp = SnapshotResponse { vote: vote(6) };
        let back =
            ProtoUtils::snapshot_response_from_proto(ProtoUtils::snapshot_response_to_proto(&resp))
                .unwrap();
        assert_eq!(back, resp);
    }

    #[test]
    fn transfer_leader_request_round_trip() {
        for last_log_id in [Some(log_id(3, 9)), None] {
            let req = TransferLeaderRequest::<Config>::new(vote(4), 2, last_log_id);
            let back = ProtoUtils::transfer_leader_request_from_proto(
                ProtoUtils::transfer_leader_request_to_proto(&req),
            )
            .unwrap();
            assert_eq!(back, req);
        }
    }

    #[test]
    fn full_snapshot_request_round_trip() {
        let snapshot: SnapshotOf<Config, SnapshotData> = openraft_core::storage::Snapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id(5, 12)),
                last_membership: StoredMembershipOf::<Config>::default(),
            },
            snapshot: SnapshotData {
                node_id: 3,
                files_data: SnapshotFileList {
                    dir: "ck-12".to_string(),
                    files: vec![SnapshotFileInfo {
                        path: "sst/0001.sst".to_string(),
                        mtime: 123456789,
                        len: 4096,
                    }],
                },
                ufs_applied: Some(log_id(5, 11)),
                op_id: 77,
            },
        };
        let vote = vote(5);
        let back = ProtoUtils::full_snapshot_request_from_proto(
            ProtoUtils::full_snapshot_request_to_proto(&vote, &snapshot),
        )
        .unwrap();
        assert_eq!(back.0, vote);
        assert_eq!(back.1.meta, snapshot.meta);
        assert_eq!(back.1.snapshot, snapshot.snapshot);
    }

    #[test]
    fn transfer_leader_response_round_trip() {
        let cases = [
            Ok(()),
            Err(TransferLeaderError::VoteChanged {
                expected: vote(2),
                actual: vote(3),
            }),
            Err(TransferLeaderError::LogNotFlushed {
                expected: Some(log_id(2, 5)),
                actual: None,
            }),
        ];

        for case in cases {
            let back = ProtoUtils::transfer_leader_response_from_proto(
                ProtoUtils::transfer_leader_response_to_proto(&case),
            )
            .unwrap();
            assert_eq!(back, case);
        }
    }

    #[test]
    fn membership_from_proto_rejects_duplicate_node_ids() {
        let proto = MembershipProto {
            configs: vec![MembershipConfig {
                node_ids: vec![1, 2],
            }],
            nodes: vec![
                MembershipNode {
                    node_id: 1,
                    hostname: "peer-1".to_string(),
                    port: 9000,
                },
                MembershipNode {
                    node_id: 1,
                    hostname: "peer-2".to_string(),
                    port: 9001,
                },
                MembershipNode {
                    node_id: 2,
                    hostname: "peer-3".to_string(),
                    port: 9002,
                },
            ],
        };

        let err = ProtoUtils::membership_from_proto(proto)
            .expect_err("duplicate node ids must be rejected")
            .to_string();
        assert!(err.contains("duplicate node id 1"), "{err}");
    }

    #[test]
    fn append_entries_response_rejects_conflict_with_higher_vote() {
        let mut proto = ProtoUtils::append_entries_response_to_proto(&Err(
            StreamAppendError::Conflict(log_id(3, 4)),
        ));
        proto.error.as_mut().unwrap().higher_vote = Some(ProtoUtils::vote_to_proto(&vote(5)));

        let err = ProtoUtils::append_entries_response_from_proto(proto)
            .expect_err("conflict and higher_vote together must be rejected")
            .to_string();
        assert!(err.contains("conflict"), "{err}");
        assert!(err.contains("higher_vote"), "{err}");
    }

    #[test]
    fn entry_from_proto_rejects_mismatched_payload_fields() {
        let mut blank_with_normal = ProtoUtils::entry_to_proto(&Entry::new_blank(log_id(1, 1)));
        blank_with_normal.normal = b"extra".to_vec();
        assert!(ProtoUtils::entry_from_proto(blank_with_normal).is_err());

        let mut blank_with_membership = ProtoUtils::entry_to_proto(&Entry::new_blank(log_id(1, 2)));
        blank_with_membership.membership = Some(MembershipProto::default());
        assert!(ProtoUtils::entry_from_proto(blank_with_membership).is_err());

        let mut normal_with_membership =
            ProtoUtils::entry_to_proto(&Entry::new_normal(log_id(1, 3), LabCommand::new(vec![1])));
        normal_with_membership.membership = Some(MembershipProto::default());
        assert!(ProtoUtils::entry_from_proto(normal_with_membership).is_err());

        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1])],
            BTreeMap::from([(1, LabNode::new("peer-1".to_string(), 9000))]),
        )
        .unwrap();
        let mut membership_with_normal =
            ProtoUtils::entry_to_proto(&Entry::new_membership(log_id(1, 4), membership));
        membership_with_normal.normal = b"extra".to_vec();
        assert!(ProtoUtils::entry_from_proto(membership_with_normal).is_err());
    }

    #[test]
    fn membership_from_proto_rejects_duplicate_config_node_ids() {
        let proto = MembershipProto {
            configs: vec![MembershipConfig {
                node_ids: vec![1, 1, 2],
            }],
            nodes: vec![
                MembershipNode {
                    node_id: 1,
                    hostname: "peer-1".to_string(),
                    port: 9000,
                },
                MembershipNode {
                    node_id: 2,
                    hostname: "peer-2".to_string(),
                    port: 9001,
                },
            ],
        };

        let err = ProtoUtils::membership_from_proto(proto)
            .expect_err("duplicate voter ids in a config must be rejected")
            .to_string();
        assert!(err.contains("duplicate node id 1"), "{err}");
    }

    #[test]
    fn append_entries_response_rejects_contradictory_success_and_error() {
        let mut success_with_error =
            ProtoUtils::append_entries_response_to_proto(&Ok(Some(log_id(2, 3))));
        success_with_error.error = Some(AppendErrorProto {
            conflict: Some(ProtoUtils::log_id_to_proto(&log_id(2, 2))),
            higher_vote: None,
        });
        assert!(ProtoUtils::append_entries_response_from_proto(success_with_error).is_err());

        let mut rejection_with_log_id = ProtoUtils::append_entries_response_to_proto(&Err(
            StreamAppendError::Conflict(log_id(2, 2)),
        ));
        rejection_with_log_id.log_id = Some(ProtoUtils::log_id_to_proto(&log_id(2, 3)));
        assert!(ProtoUtils::append_entries_response_from_proto(rejection_with_log_id).is_err());
    }

    #[test]
    fn transfer_leader_response_rejects_contradictory_fields() {
        let mut ok_with_error = ProtoUtils::transfer_leader_response_to_proto(&Ok(()));
        ok_with_error.error = Some(TransferLeaderErrorProto {
            kind: transfer_leader_error_proto::Kind::LogNotFlushed as i32,
            expected_vote: None,
            actual_vote: None,
            expected_log_id: None,
            actual_log_id: None,
        });
        assert!(ProtoUtils::transfer_leader_response_from_proto(ok_with_error).is_err());

        let mut vote_changed_with_log =
            ProtoUtils::transfer_leader_response_to_proto(&Err(TransferLeaderError::VoteChanged {
                expected: vote(1),
                actual: vote(2),
            }));
        vote_changed_with_log
            .error
            .as_mut()
            .unwrap()
            .expected_log_id = Some(ProtoUtils::log_id_to_proto(&log_id(1, 5)));
        assert!(ProtoUtils::transfer_leader_response_from_proto(vote_changed_with_log).is_err());

        let mut log_not_flushed_with_vote = ProtoUtils::transfer_leader_response_to_proto(&Err(
            TransferLeaderError::LogNotFlushed {
                expected: Some(log_id(1, 5)),
                actual: None,
            },
        ));
        log_not_flushed_with_vote
            .error
            .as_mut()
            .unwrap()
            .expected_vote = Some(ProtoUtils::vote_to_proto(&vote(1)));
        assert!(
            ProtoUtils::transfer_leader_response_from_proto(log_not_flushed_with_vote).is_err()
        );
    }
}
