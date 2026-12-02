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

use curvine_error::FsResult;
use curvine_model::{TransferJobRecord, TransferTaskReport};

/// Stable identities on Worker RPCs are independent of requesting jobs. A shared
/// file can outlive the manifest which first requested it.
pub const BATCH_FILE_PREFIX: &str = "batch-file-";
pub const BATCH_RUN_PREFIX: &str = "batch-run-";

pub struct BatchFile {
    pub id: i64,
    pub attempt: u64,
    pub job: TransferJobRecord,
}

pub trait LoadBatchStore: Send + Sync {
    /// Probe without creating any tables when disabled. Existing tables let an
    /// upgraded standalone server drain work after admission is turned off.
    fn configure(&self, enable: bool) -> FsResult<bool>;
    fn admit(
        &self,
        job: TransferJobRecord,
        files: Vec<(String, String)>,
        size: usize,
        cold: bool,
    ) -> FsResult<TransferJobRecord>;
    fn advance(&self, max_jobs: u64) -> FsResult<()>;
    fn claim(&self, lease_ms: i64, max_attempts: usize) -> FsResult<Vec<BatchFile>>;
    fn start_file(
        &self,
        id: i64,
        attempt: u64,
        total_bytes: i64,
        worker: u32,
        session: String,
    ) -> FsResult<bool>;
    fn complete_files(
        &self,
        successes: Vec<(String, i64)>,
    ) -> FsResult<std::collections::HashSet<String>>;
    fn report(&self, report: TransferTaskReport) -> FsResult<bool>;
    fn skipped(&self, id: i64, bytes: i64) -> FsResult<()>;
    fn defer(&self, id: i64, attempt: u64, message: String, backpressure: bool) -> FsResult<()>;
}

pub(super) fn report_file_id(job: &str, run: u64, task: &str) -> Option<String> {
    if run != 1 || task.strip_suffix("_task_0") != Some(job) {
        return None;
    }
    uuid::Uuid::parse_str(job.strip_prefix(BATCH_FILE_PREFIX)?).ok()?;
    Some(job.to_owned())
}
