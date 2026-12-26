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

mod client_owner_index;
pub(crate) use self::client_owner_index::ClientOwnerIndex;

mod inode_store;
pub use self::inode_store::{InodeStore, LinkAliases, OwnerKind, PurgeItem, PurgeTarget};

mod rocks_inode_store;
pub use self::rocks_inode_store::*;

#[cfg(test)]
mod client_owner_tests;
