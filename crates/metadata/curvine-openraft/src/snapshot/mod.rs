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

mod file_reader;
pub use file_reader::FileReader;

mod file_writer;
pub use file_writer::FileWriter;

mod snapshot_client;
pub use snapshot_client::SnapshotClient;

mod download_handler;
pub use download_handler::SnapshotDownloadHandler;

mod download_job;
pub use download_job::DownloadJob;

mod snapshot_fetcher;
pub use snapshot_fetcher::{FetchedSnapshot, SnapshotFetcher};

mod staging;
pub use staging::{StagingCleanup, StagingDir};

use std::future::Future;

use crate::{Config, LabResult, SnapshotData, StoredSnapshot};
use log::warn;
use openraft_core::storage::RaftStateMachine;
use openraft_core::OptionalSend;

pub trait SnapshotReportHandler: RaftStateMachine<Config, SnapshotData = SnapshotData> {
    fn handle_report_snapshot(
        &mut self,
        snapshot: StoredSnapshot,
    ) -> impl Future<Output = LabResult<bool>> + OptionalSend;

    /// Removes the staging directory of a rejected snapshot report. The
    /// directory must be preserved when it is the selected snapshot or when
    /// selection cannot be verified.
    fn remove_unselected_staging_dir(
        &mut self,
        dir: &str,
    ) -> impl Future<Output = ()> + OptionalSend {
        async move {
            warn!(
                "keeping rejected snapshot staging directory {}: this state machine does not support cleanup",
                dir
            );
        }
    }
}
