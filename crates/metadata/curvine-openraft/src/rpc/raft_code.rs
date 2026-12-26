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

/// RPC codes of the raft protocol, carried in the `curvine-rpc` message code.
#[repr(i8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftCode {
    Unknown = 0,
    AppendEntries = 1,
    Vote = 2,
    PreVote = 3,
    FullSnapshot = 4,
    TransferLeader = 5,
    SnapshotDownload = 6,
    ReportSnapshot = 7,
}

impl From<i8> for RaftCode {
    fn from(code: i8) -> Self {
        match code {
            1 => Self::AppendEntries,
            2 => Self::Vote,
            3 => Self::PreVote,
            4 => Self::FullSnapshot,
            5 => Self::TransferLeader,
            6 => Self::SnapshotDownload,
            7 => Self::ReportSnapshot,
            _ => Self::Unknown,
        }
    }
}

impl From<RaftCode> for i8 {
    fn from(code: RaftCode) -> i8 {
        code as i8
    }
}
