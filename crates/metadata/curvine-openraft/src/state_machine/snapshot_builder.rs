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

use std::io;

use openraft_core::storage::RaftSnapshotBuilder;
use openraft_core::type_config::alias::SnapshotOf;

use crate::{Config, IoResult, LabResult, SnapshotData, StoredSnapshot};

pub struct SnapshotBuilder {
    prepared: Option<LabResult<StoredSnapshot>>,
}

impl SnapshotBuilder {
    pub fn new(prepared: LabResult<StoredSnapshot>) -> Self {
        Self {
            prepared: Some(prepared),
        }
    }
}

impl RaftSnapshotBuilder<Config> for SnapshotBuilder {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> IoResult<SnapshotOf<Config, SnapshotData>> {
        let prepared = self
            .prepared
            .take()
            .ok_or_else(|| io::Error::other("snapshot builder already consumed"))?;
        Ok(prepared.map_err(io::Error::from)?.into())
    }
}
