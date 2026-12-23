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

/// Handshake capability for the capacity RPC at wire ID 69.
/// Unreleased builds of this change used IDs 59 and 64; both now belong to
/// other RPCs.
pub const FILESYSTEM_CAPACITY_CAPABILITY: &str = "filesystem-capacity-v1";

/// Allocatable filesystem capacity reported by `statfs(2)`.
///
/// Only `Live` workers contribute, matching the current statfs semantics.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FilesystemCapacity {
    /// Total allocatable capacity in bytes across Live workers.
    pub capacity: i64,
    /// Available allocatable bytes across Live workers, excluding scheduled bytes.
    pub available: i64,
}
