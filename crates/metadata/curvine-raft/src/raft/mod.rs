// Copyright 2025 OPPO.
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

use crate::proto::raft::{FsmState, SnapshotData};
use raft::eraftpb;

mod raft_node;
mod recovery;
mod wire;
pub use self::raft_node::RaftNode;

mod raft_client;
pub use self::raft_client::RaftClient;

mod raft_code;
pub use self::raft_code::RaftCode;

mod raft_server;
pub use self::raft_server::{RaftServer, RetryCache, RetryState};

pub mod storage;

mod raft_journal;
pub use self::raft_journal::RaftJournal;

mod raft_group;
pub use self::raft_group::RaftGroup;

pub use curvine_config::RaftPeer;

mod raft_error;
pub use self::raft_error::RaftError;

mod role_monitor;
pub use self::role_monitor::*;

mod follower_readiness;
pub use self::follower_readiness::*;

pub mod snapshot;

mod raft_utils;
pub use self::raft_utils::{OwedEntriesWriter, RaftUtils, OWED_ENTRIES_FILE, OWED_ENTRIES_PAGE};

pub type NodeId = u64;

pub type RaftResult<T> = Result<T, RaftError>;

pub type LibRaftResult<T> = raft::Result<T>;

pub type LibRaftMessage = eraftpb::Message;

// The default leader id means that the current cluster has no leader generated.
pub const DEFAULT_LEADER_ID: u64 = 0;

pub const LOG_START_INDEX: u64 = 0;

impl FsmState {
    /// Compact only through the prefix both metadata apply and UFS replay have
    /// passed: a UFS side effect that is still owed stays in the log even when
    /// metadata apply has already run past it.
    pub fn compact(&self) -> u64 {
        self.applied
            .index
            .min(self.ufs_applied.index)
            .saturating_sub(1)
    }

    pub fn compact_upto(&self, min_commit: Option<u64>) -> u64 {
        let compact = self.compact();
        match min_commit {
            Some(min_commit) => compact.min(min_commit),
            None => compact,
        }
    }

    pub fn op_id(&self) -> u64 {
        self.applied.op_id.max(self.ufs_applied.op_id)
    }
}

impl SnapshotData {
    pub fn data_dir(&self) -> String {
        match &self.files_data {
            Some(files_data) => files_data.dir.clone(),
            None => "".to_string(),
        }
    }
}
pub mod grpc_error;
pub mod grpc_server;
