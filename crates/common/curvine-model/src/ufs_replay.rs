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

use serde::{Deserialize, Serialize};

/// One UFS-affecting operation of a journal entry.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplayOp {
    pub kind: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dst: Option<String>,
}

/// The journal entry the UFS replayer is currently retrying.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplayFailing {
    pub index: u64,
    /// Failed attempts on the current leader; a new leader counts from zero.
    pub failures: u64,
    pub failing_for_ms: u64,
    pub error: String,
    pub ops: Vec<UfsReplayOp>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplayStatus {
    pub applied: u64,
    pub ufs_applied: u64,
    pub pending: u64,
    pub stalled: bool,
    pub is_leader: bool,
    /// Indexes registered for skipping that the replayer has not reached yet.
    pub skip_indexes: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failing: Option<UfsReplayFailing>,
}

/// One journal entry a skip request named, and what skipping it gives up.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplayEntry {
    pub index: u64,
    /// The UFS operations the entry carries; empty when it owes the UFS
    /// nothing, or when `error` is set.
    pub ops: Vec<UfsReplayOp>,
    /// Why the operations are unknown: the entry could not be read or decoded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Answer to a skip request.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplaySkipResult {
    /// The status right after the registration.
    pub status: UfsReplayStatus,
    /// The entries the request named, in ascending index order. Empty when
    /// the master predates the field.
    pub entries: Vec<UfsReplayEntry>,
}

/// Answer to an unskip request.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UfsReplayUnskipResult {
    /// The status right after the withdrawal.
    pub status: UfsReplayStatus,
    /// Registrations removed before the replayer used them: these entries are
    /// replayed as usual.
    pub withdrawn: Vec<u64>,
    /// Indexes that had no registration left. The replayer is already past
    /// the ones at or below `status.ufs_applied`.
    pub not_registered: Vec<u64>,
}
