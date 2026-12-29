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
use curvine_model::{TransferJobRecord, TransferTaskCounts, TransferTaskReport};

/// Stable identities on Worker RPCs are independent of requesting jobs. A shared
/// file can outlive the manifest which first requested it.
pub const BATCH_FILE_PREFIX: &str = "batch-file-";
pub const BATCH_RUN_PREFIX: &str = "batch-run-";

/// Snapshot of the expired assignment. The due time fences a probe racing a report.
#[derive(Clone)]
pub struct BatchProbe {
    pub worker_id: u32,
    pub session: String,
    pub due: std::time::SystemTime,
    pub overdue_ms: i64,
}

impl BatchProbe {
    /// A missing task is confirmed by the recorded worker or by its session being replaced.
    /// An RPC error is inconclusive until the original lease has exceeded the stale grace.
    pub fn reconcile(
        self,
        file: &BatchFile,
        store: &dyn LoadBatchStore,
        result: FsResult<Option<curvine_proto::QueryTransferTaskResponse>>,
        lease_ms: i64,
        stale_ms: i64,
    ) -> FsResult<()> {
        use curvine_proto::TransferTaskStateProto::*;
        let renewal = match result {
            Ok(Some(response)) => match response.state() {
                TransferTaskCompleted => {
                    store.complete_files(vec![(
                        file.job.job_id.clone(),
                        response.progress.loaded_size,
                    )])?;
                    return Ok(());
                }
                TransferTaskRunning | TransferTaskPending => Some(lease_ms),
                _ => None,
            },
            Ok(None) => None,
            Err(_) if self.overdue_ms < stale_ms => return Ok(()),
            Err(err) => {
                log::warn!(
                    "batch Load probe for file {} attempt {} exceeded the stale timeout: {}",
                    file.id,
                    file.attempt,
                    err
                );
                None
            }
        };
        store.finish_probe(file.id, file.attempt, self, renewal)
    }
}

pub struct BatchFile {
    pub probe: Option<BatchProbe>,
    pub id: i64,
    pub attempt: u64,
    pub job: TransferJobRecord,
}

impl BatchFile {
    /// Once START_FILE commits, only a definite rejection can requeue the copy.
    pub fn finish_submission(
        &self,
        store: &dyn LoadBatchStore,
        result: FsResult<curvine_proto::SubmitTaskResponse>,
    ) -> FsResult<()> {
        match result {
            Ok(reply) if !reply.accepted.unwrap_or(true) => store.defer(
                self.id,
                self.attempt,
                reply.reject_reason.unwrap_or_default(),
                reply.retryable.unwrap_or(false),
            ),
            Err(err) => {
                log::warn!(
                    "ambiguous batch Load submit for file {} attempt {}: {}",
                    self.id,
                    self.attempt,
                    err
                );
                Ok(())
            }
            Ok(_) => Ok(()),
        }
    }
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
    fn advance(&self, max_jobs: u64) -> FsResult<bool>;
    /// Public job metadata for summary-only polling, without reading task rows.
    fn batch_metadata(&self, job_id: &str) -> FsResult<TransferJobRecord>;
    /// Display metadata and counts for the same visible members as the task page.
    fn batch_status(&self, job_id: &str) -> FsResult<(TransferJobRecord, TransferTaskCounts)>;
    /// Stable file job ID, Worker ID and Worker session for each cancellation RPC.
    fn claim_cancellations(&self, limit: usize) -> FsResult<Vec<(String, u32, String)>>;
    fn claim(&self, lease_ms: i64, max_attempts: usize, limit: usize) -> FsResult<Vec<BatchFile>>;
    /// None requeues the expired assignment. Some extends it after the worker confirms ownership.
    fn finish_probe(
        &self,
        id: i64,
        attempt: u64,
        probe: BatchProbe,
        renewal_ms: Option<i64>,
    ) -> FsResult<()>;
    fn renew_preparation(&self, id: i64, attempt: u64, lease_ms: i64) -> FsResult<bool>;
    fn start_file(
        &self,
        id: i64,
        attempt: u64,
        total_bytes: i64,
        worker: u32,
        session: String,
        lease_ms: i64,
    ) -> FsResult<bool>;
    fn complete_files(
        &self,
        successes: Vec<(String, i64)>,
    ) -> FsResult<std::collections::HashSet<String>>;
    fn report(&self, report: TransferTaskReport) -> FsResult<bool>;
    fn skipped(&self, id: i64, attempt: u64, bytes: i64) -> FsResult<()>;
    fn defer(&self, id: i64, attempt: u64, message: String, backpressure: bool) -> FsResult<()>;
}

pub(super) fn report_file_id(job: &str, run: u64, task: &str) -> Option<String> {
    if run != 1 || task.strip_suffix("_task_0") != Some(job) {
        return None;
    }
    uuid::Uuid::parse_str(job.strip_prefix(BATCH_FILE_PREFIX)?).ok()?;
    Some(job.to_owned())
}

pub(super) fn manifest_files(
    command: &curvine_model::TransferCommand,
    limit: usize,
) -> FsResult<Vec<(String, String)>> {
    use super::planner::{append_relative_path, resolve_file_list_path};
    use curvine_error::FsError;
    use curvine_fs_api::Path;
    use std::collections::HashSet;
    let source = Path::from_str(&command.source_path)?;
    let target = Path::from_str(&command.target_path)?;
    let mut files = Vec::new();
    let mut seen = HashSet::new();
    for raw in &command.files {
        let entry = resolve_file_list_path(&source, raw)?;
        super::service::reject_relative_segments(&entry)?;
        let dest = append_relative_path(&source, &target, &entry)?;
        if seen.insert(dest.clone_uri()) {
            if files.len() >= limit {
                return Err(FsError::common(
                    "batch Load manifest exceeds transfer.max_tasks_per_transfer",
                ));
            }
            files.push((entry.clone_uri(), dest.clone_uri()));
        }
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::manifest_files;
    use curvine_model::TransferCommand;
    #[test]
    fn manifest_deduplicates_normalized_entries_and_enforces_containment() {
        let mut cmd = TransferCommand {
            source_path: "s3://bucket/root".into(),
            target_path: "/cache".into(),
            files: vec!["a".into(), "s3://bucket/root/a".into(), "dir/b".into()],
            ..Default::default()
        };
        let files = manifest_files(&cmd, 2).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(
            files[1],
            ("s3://bucket/root/dir/b".into(), "/cache/dir/b".into())
        );
        assert!(manifest_files(&cmd, 1).is_err());
        for entry in ["s3://other/root/a", "s3://bucket/rooted/a", "../outside"] {
            cmd.files = vec![entry.into()];
            assert!(manifest_files(&cmd, 2).is_err(), "{entry}");
        }
    }
}
