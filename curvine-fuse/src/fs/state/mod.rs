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

mod node_state;
#[cfg(test)]
pub(crate) use self::node_state::export_test_support;
pub use self::node_state::{EvictStats, NodeState};

mod file_handle;
pub use self::file_handle::*;

mod dir_handle;
pub use self::dir_handle::DirHandle;

mod backend_handle;
pub use self::backend_handle::BackendHandle;

mod dir_tree_lock;
pub use self::dir_tree_lock::{DirTreeLock, DirTreeReadGuard, DirTreeWriteGuard};

#[cfg(test)]
mod reader_release_tests;
