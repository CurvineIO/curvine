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

use std::future::Future;

use crate::{Config, LabResult, StoredSnapshot};
use openraft_core::storage::RaftLogStorage;
use openraft_core::OptionalSend;
use openraft_core::RaftLogReader;

pub trait LogStorage: RaftLogReader<Config> + RaftLogStorage<Config> + Clone {
    fn save_snapshot(
        &mut self,
        snapshot: StoredSnapshot,
    ) -> impl Future<Output = LabResult<Option<StoredSnapshot>>> + OptionalSend;

    fn read_snapshot(
        &self,
    ) -> impl Future<Output = LabResult<Option<StoredSnapshot>>> + OptionalSend;

    fn last_snapshot_index(&self) -> impl Future<Output = LabResult<u64>> + OptionalSend {
        async move {
            Ok(self
                .read_snapshot()
                .await?
                .map(|stored| stored.index())
                .unwrap_or(0))
        }
    }

    fn wait_idle(&self) -> impl Future<Output = ()> + OptionalSend {
        async {}
    }
}
