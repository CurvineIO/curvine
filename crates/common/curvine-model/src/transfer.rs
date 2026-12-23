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

use curvine_error::{ErrorKind, FsError};
use curvine_runtime::common::Utils;
use num_enum::{FromPrimitive, IntoPrimitive, TryFromPrimitive};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::{MountInfo, StorageType, TtlAction};

pub const TRANSFER_TEMP_PATH_MARKER: &str = ".curvine-transfer-tmp-";

/// Inode marker written when a transfer temp output is created. It lets the
/// master TTL executor recognize a temp output that was renamed into place
/// before its attributes could be replaced, and therefore must not be deleted
/// by the temporary 24h policy.
pub const TRANSFER_TEMP_XATTR: &str = "curvine.transfer.temp";

/// Prefix of the failure message [`transfer_failure_message`] reports when an
/// export's source is gone.
///
/// The master's journal replay inspects the progress message of a failed
/// export to turn a vanished source into a no-op replay step, so the marker is
/// shared instead of duplicated: rewording the message cannot silently turn
/// every delete-while-replaying into a failed entry.
pub const SOURCE_NOT_FOUND_MARKER: &str = "source file not found:";

pub fn is_transfer_temp_path(path: &str) -> bool {
    path.contains(TRANSFER_TEMP_PATH_MARKER)
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    IntoPrimitive,
    TryFromPrimitive,
    Serialize,
    Deserialize,
)]
#[repr(i32)]
pub enum TransferKind {
    #[default]
    Load = 1,
    Export = 2,
    /// Reconcile an fs_mode mount's Curvine metadata with its UFS (UFS source,
    /// Curvine target). Tasks rewrite metadata only; no data is copied.
    Resync = 3,
}

impl TransferKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Load => "load",
            Self::Export => "export",
            Self::Resync => "resync",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "load" => Some(Self::Load),
            "export" => Some(Self::Export),
            "resync" => Some(Self::Resync),
            _ => None,
        }
    }
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    IntoPrimitive,
    FromPrimitive,
    Serialize,
    Deserialize,
)]
#[repr(i32)]
pub enum TransferState {
    #[default]
    Pending = 1,
    Planning = 2,
    Dispatching = 3,
    Running = 4,
    Canceling = 5,
    Completed = 6,
    Failed = 7,
    Canceled = 8,
    PartialSuccess = 9,
}

impl TransferState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TransferState::Completed
                | TransferState::Failed
                | TransferState::Canceled
                | TransferState::PartialSuccess
        )
    }

    pub fn is_runnable(self) -> bool {
        matches!(
            self,
            TransferState::Pending
                | TransferState::Planning
                | TransferState::Dispatching
                | TransferState::Running
                | TransferState::Canceling
        )
    }

    pub fn is_executing(self) -> bool {
        matches!(
            self,
            TransferState::Planning
                | TransferState::Dispatching
                | TransferState::Running
                | TransferState::Canceling
        )
    }
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    IntoPrimitive,
    FromPrimitive,
    Serialize,
    Deserialize,
)]
#[repr(i32)]
pub enum TransferTaskState {
    #[default]
    Pending = 1,
    Running = 2,
    Completed = 3,
    Failed = 4,
    Canceled = 5,
    Stale = 6,
}

impl TransferTaskState {
    pub fn is_running(self) -> bool {
        matches!(
            self,
            TransferTaskState::Pending | TransferTaskState::Running
        )
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TransferTaskState::Completed | TransferTaskState::Failed | TransferTaskState::Canceled
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferCommand {
    pub kind: TransferKind,
    pub source_path: String,
    pub target_path: String,
    pub client_request_id: String,
    pub submitter: String,
    pub tenant: String,
    pub options: BTreeMap<String, String>,
    /// Explicit file list for a load job. Empty means "use source_path".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
}

impl TransferCommand {
    pub const OVERWRITE_OPTION: &'static str = "overwrite";
    pub const REPLICAS_OPTION: &'static str = "replicas";
    /// Resync only: plan and count without changing Curvine metadata.
    pub const DRY_RUN_OPTION: &'static str = "dry_run";
    /// Resync only: copy the data of every entry the resync creates, instead
    /// of leaving it as UFS-only metadata to be read through on first access.
    pub const LOAD_OPTION: &'static str = "load";
    /// Per-job overrides of the mount's create policy, carried by the
    /// submitting client (see [`Self::apply_mount_policy`]).
    pub const TTL_MS_OPTION: &'static str = "ttl_ms";
    pub const TTL_ACTION_OPTION: &'static str = "ttl_action";
    pub const BLOCK_SIZE_OPTION: &'static str = "block_size";
    pub const STORAGE_TYPE_OPTION: &'static str = "storage_type";
    /// Version stamped into file-list request ids. Bump it together with any
    /// change to [`Self::files_digest`] so request ids persisted by an older
    /// build stay distinguishable.
    pub const FILES_REQUEST_ID_VERSION: &'static str = "v2";

    pub fn job_key(&self) -> String {
        let key = format!("{:?}:{}:{}", self.kind, self.source_path, self.target_path);
        match self.files_digest() {
            Some(digest) => format!("{key}:files={digest}"),
            None => key,
        }
    }

    pub fn files_digest(&self) -> Option<String> {
        if self.files.is_empty() {
            return None;
        }
        // Length-prefix every entry: joining with "\n" would give ["a\nb"] and
        // ["a", "b"] the same digest, collapsing two different submissions
        // into one idempotency key. REST request ids stamp this digest with
        // FILES_REQUEST_ID_VERSION; legacy_files_digest keeps the pre-upgrade
        // encoding so a retry spanning the upgrade still resolves.
        let mut canonical = String::new();
        for file in &self.files {
            let _ = write!(canonical, "{}:{}", file.len(), file);
        }
        Some(Utils::md5(canonical))
    }

    /// The file-list digest older builds produced (entries joined with "\n").
    /// Used only to resolve a retry of a submit accepted before the digest was
    /// versioned; never use it for new request ids.
    pub fn legacy_files_digest(&self) -> Option<String> {
        if self.files.is_empty() {
            return None;
        }
        Some(Utils::md5(self.files.join("\n")))
    }

    /// The request id for a file-list submission. Every submit entry point
    /// (REST and CLI) composes it here so the version stamp cannot drift
    /// between them.
    pub fn file_list_request_id(base_request_id: &str, digest: &str) -> String {
        format!(
            "{base_request_id}_files_{}_{digest}",
            Self::FILES_REQUEST_ID_VERSION
        )
    }

    /// The versioned request id this command submits under, when it carries
    /// an explicit file list.
    pub fn file_list_request_id_for(&self, base_request_id: &str) -> Option<String> {
        self.files_digest()
            .map(|digest| Self::file_list_request_id(base_request_id, &digest))
    }

    pub fn default_client_request_id(
        kind: TransferKind,
        source_path: impl AsRef<str>,
        target_path: impl AsRef<str>,
    ) -> String {
        format!(
            "job_{}",
            Utils::md5(format!(
                "{:?}:{}:{}",
                kind,
                source_path.as_ref(),
                target_path.as_ref()
            ))
        )
    }

    pub fn default_client_request_id_with_overwrite(
        kind: TransferKind,
        source_path: impl AsRef<str>,
        target_path: impl AsRef<str>,
        overwrite: bool,
    ) -> String {
        format!(
            "job_{}",
            Utils::md5(format!(
                "{:?}:{}:{}:overwrite={}",
                kind,
                source_path.as_ref(),
                target_path.as_ref(),
                overwrite
            ))
        )
    }

    pub fn default_client_request_id_with_overwrite_and_replicas(
        kind: TransferKind,
        source_path: impl AsRef<str>,
        target_path: impl AsRef<str>,
        overwrite: bool,
        replicas: Option<i32>,
    ) -> String {
        let Some(replicas) = replicas else {
            return Self::default_client_request_id_with_overwrite(
                kind,
                source_path,
                target_path,
                overwrite,
            );
        };
        format!(
            "job_{}",
            Utils::md5(format!(
                "{:?}:{}:{}:overwrite={}:replicas={}",
                kind,
                source_path.as_ref(),
                target_path.as_ref(),
                overwrite,
                replicas
            ))
        )
    }

    pub fn overwrite(&self) -> bool {
        self.options
            .get(Self::OVERWRITE_OPTION)
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(true)
    }

    pub fn set_overwrite(&mut self, overwrite: bool) {
        self.options
            .insert(Self::OVERWRITE_OPTION.to_string(), overwrite.to_string());
    }

    pub fn replicas(&self) -> Option<i32> {
        self.options
            .get(Self::REPLICAS_OPTION)
            .and_then(|value| value.parse::<i32>().ok())
            .filter(|replicas| *replicas > 0)
    }

    pub fn set_replicas(&mut self, replicas: i32) {
        self.options
            .insert(Self::REPLICAS_OPTION.to_string(), replicas.to_string());
    }

    pub fn dry_run(&self) -> bool {
        self.options
            .get(Self::DRY_RUN_OPTION)
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(false)
    }

    pub fn load(&self) -> bool {
        self.options
            .get(Self::LOAD_OPTION)
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(false)
    }

    /// Resync only: also load the data of the entries the resync creates.
    pub fn with_load(mut self, load: bool) -> Self {
        if load {
            self.options
                .insert(Self::LOAD_OPTION.to_string(), "true".to_string());
        } else {
            self.options.remove(Self::LOAD_OPTION);
        }
        self
    }

    /// A resync of the UFS directory (or object) `ufs_path` into `cv_path`.
    ///
    /// Every call gets a fresh request id: a resync reconciles the state of
    /// the UFS *now*, so a finished run must never be replayed for a new
    /// request. A second submission while one is still active for the same
    /// paths is refused by the job-key check instead.
    pub fn resync(
        ufs_path: impl Into<String>,
        cv_path: impl Into<String>,
        dry_run: bool,
        submitter: impl Into<String>,
    ) -> Self {
        let mut options = BTreeMap::new();
        if dry_run {
            options.insert(Self::DRY_RUN_OPTION.to_string(), "true".to_string());
        }
        Self {
            kind: TransferKind::Resync,
            source_path: ufs_path.into(),
            target_path: cv_path.into(),
            client_request_id: format!("resync_{}", Utils::uuid()),
            submitter: submitter.into(),
            tenant: String::new(),
            options,
            files: Vec::new(),
        }
    }

    pub fn ttl_ms(&self) -> Option<i64> {
        self.options
            .get(Self::TTL_MS_OPTION)
            .and_then(|value| value.parse::<i64>().ok())
    }

    pub fn ttl_action(&self) -> Option<TtlAction> {
        self.options
            .get(Self::TTL_ACTION_OPTION)
            .and_then(|value| TtlAction::try_from(value.as_str()).ok())
    }

    pub fn block_size(&self) -> Option<i64> {
        self.options
            .get(Self::BLOCK_SIZE_OPTION)
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|block_size| *block_size > 0)
    }

    pub fn storage_type(&self) -> Option<StorageType> {
        self.options
            .get(Self::STORAGE_TYPE_OPTION)
            .and_then(|value| StorageType::try_from(value.as_str()).ok())
    }

    /// Carries a mount's create policy on the command.
    ///
    /// The transfer service picks its policy from the mount it resolves for the
    /// job, and an automatic cache load submits the *canonical* target so a
    /// view and its source share one job key. Without this the load would use
    /// the source's policy even when it was triggered through a view; the
    /// command's options are the per-job overrides that keep the view's policy
    /// on a shared job. The policy is deliberately **not** part of the request
    /// id: a source and its views must share one job key, and a concurrent
    /// load with a different policy is joined by waiting on the inode (see
    /// `UnifiedFileSystem::wait_job_complete`).
    pub fn apply_mount_policy(&mut self, mount: &MountInfo) {
        self.options
            .insert(Self::TTL_MS_OPTION.to_string(), mount.ttl_ms.to_string());
        self.options.insert(
            Self::TTL_ACTION_OPTION.to_string(),
            format!("{:?}", mount.ttl_action),
        );
        if let Some(block_size) = mount.block_size {
            self.options
                .insert(Self::BLOCK_SIZE_OPTION.to_string(), block_size.to_string());
        }
        if let Some(replicas) = mount.replicas {
            self.set_replicas(replicas);
        }
        if let Some(storage_type) = mount.storage_type {
            self.options.insert(
                Self::STORAGE_TYPE_OPTION.to_string(),
                storage_type.as_str_name().to_string(),
            );
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferProgress {
    pub loaded_size: i64,
    pub total_size: i64,
    /// Files that need transferring (planned tasks), excluding skipped ones.
    #[serde(default)]
    pub total_files: u64,
    /// Planned files that have completed.
    #[serde(default)]
    pub loaded_files: u64,
    /// Files an incremental plan skipped instead of transferring: load skips
    /// targets that are already cached; resync skips unchanged entries and
    /// entries it must leave alone. Not part of `total_files`.
    #[serde(default)]
    pub skipped_files: u64,
    /// Bytes covered by `skipped_files` when the planner knows them; resync
    /// counts entries only and leaves this at 0.
    #[serde(default)]
    pub skipped_size: i64,
    pub update_time: i64,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferJobRecord {
    pub job_key: String,
    pub job_id: String,
    pub run_id: u64,
    pub kind: TransferKind,
    /// Primary input; multi-input specs belong in `spec_blob`.
    pub source_path: String,
    /// Primary output used for display and target-conflict checks.
    pub target_path: String,
    pub command_json: String,
    pub mount_snapshot_json: String,
    pub secret_ref_json: String,
    pub cluster_snapshot_version: u64,
    pub cv_metadata_epoch: Option<u64>,
    pub state: TransferState,
    pub owner: String,
    pub lease_epoch: u64,
    pub lease_expire_at: i64,
    pub cancel_requested: bool,
    pub summary: TransferProgress,
    pub client_request_id: String,
    pub submitter: String,
    pub tenant: String,
    pub created_at: i64,
    pub updated_at: i64,
    /// Zero denotes a legacy job with no opaque spec.
    #[serde(default)]
    pub spec_version: u32,
    #[serde(default)]
    pub spec_blob: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferTaskRecord {
    pub job_id: String,
    pub run_id: u64,
    pub task_id: String,
    pub attempt_id: u64,
    pub source_path: String,
    pub target_path: String,
    pub worker_id: u32,
    pub worker_session_id: String,
    pub source_read_plan_json: String,
    pub report_target_json: String,
    pub state: TransferTaskState,
    pub progress: TransferProgress,
    pub retry_count: u32,
    pub attempt_started_at: i64,
    pub last_report_at: i64,
    pub stale_deadline_at: i64,
    pub updated_at: i64,
    #[serde(default)]
    pub spec_blob: Vec<u8>,
    #[serde(default)]
    pub result_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferTaskSummary {
    pub progress: TransferProgress,
    pub counts: TransferTaskCounts,
    pub has_task: bool,
    pub has_failed: bool,
    pub all_completed: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransferTaskCounts {
    pub pending: u64,
    pub running: u64,
    pub completed: u64,
    pub failed: u64,
    pub canceled: u64,
    pub stale: u64,
    pub completed_size: i64,
}

/// Incremental task summary so callers can aggregate task rows page by page
/// without materializing a whole job's task table in memory.
#[derive(Clone, Debug)]
pub struct TransferSummaryAccumulator {
    summary: TransferTaskSummary,
    first_error: String,
    last_message: String,
}

impl TransferSummaryAccumulator {
    pub fn new(update_time: i64) -> Self {
        Self {
            summary: TransferTaskSummary {
                progress: TransferProgress {
                    update_time,
                    ..Default::default()
                },
                counts: TransferTaskCounts::default(),
                has_task: false,
                has_failed: false,
                all_completed: true,
            },
            first_error: String::new(),
            last_message: String::new(),
        }
    }

    pub fn push(&mut self, task: &TransferTaskRecord) {
        self.summary.has_task = true;
        self.summary.has_failed |= task.state == TransferTaskState::Failed;
        self.summary.all_completed &= task.state == TransferTaskState::Completed;
        self.summary.progress.loaded_size += task.progress.loaded_size;
        self.summary.progress.total_size += task.progress.total_size;

        match task.state {
            TransferTaskState::Pending => self.summary.counts.pending += 1,
            TransferTaskState::Running => self.summary.counts.running += 1,
            TransferTaskState::Completed => {
                self.summary.counts.completed += 1;
                self.summary.counts.completed_size += task.progress.loaded_size.max(0);
            }
            TransferTaskState::Failed => self.summary.counts.failed += 1,
            TransferTaskState::Canceled => self.summary.counts.canceled += 1,
            TransferTaskState::Stale => self.summary.counts.stale += 1,
        }

        if !task.progress.message.is_empty() {
            self.last_message = task.progress.message.clone();
        }
        if task.state == TransferTaskState::Failed
            && self.first_error.is_empty()
            && !task.progress.message.is_empty()
        {
            self.first_error = task.progress.message.clone();
        }
    }

    pub fn finish(mut self) -> TransferTaskSummary {
        if self.summary.counts.failed > 0 {
            let first_error = if self.first_error.is_empty() {
                "transfer task failed".to_string()
            } else {
                self.first_error
            };
            self.summary.progress.message = format!(
                "{} transfer task(s) failed: {}",
                self.summary.counts.failed,
                normalize_summary_message(&first_error)
            );
        } else {
            self.summary.progress.message = self.last_message;
        }
        self.summary
    }
}

pub fn summarize_transfer_tasks<'a>(
    tasks: impl IntoIterator<Item = &'a TransferTaskRecord>,
    update_time: i64,
) -> TransferTaskSummary {
    let mut accumulator = TransferSummaryAccumulator::new(update_time);
    for task in tasks {
        accumulator.push(task);
    }
    accumulator.finish()
}

pub fn normalize_summary_message(message: &str) -> String {
    message
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(512)
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferLease {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferStateUpdate {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub from_states: Vec<TransferState>,
    pub to_state: TransferState,
    pub message: String,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferPlanningProgress {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub discovered_files: u64,
    pub discovered_size: i64,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAttemptStart {
    pub job_id: String,
    pub run_id: u64,
    pub owner: String,
    pub lease_epoch: u64,
    pub task_id: String,
    pub attempt_id: u64,
    pub worker_id: u32,
    pub worker_session_id: String,
    pub report_target_json: String,
    pub now_ms: i64,
    pub stale_deadline_at: i64,
}

/// Opaque plugin output. Large results are written by the plugin and reported by reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransferTaskResult {
    Inline(Vec<u8>),
    Reference { reference: String, size: u64 },
}

impl TransferTaskResult {
    pub fn into_wire_fields(
        result: Option<Self>,
    ) -> (Option<Vec<u8>>, Option<String>, Option<u64>) {
        match result {
            Some(Self::Inline(bytes)) => {
                let size = bytes.len() as u64;
                (Some(bytes), None, Some(size))
            }
            Some(Self::Reference { reference, size }) => (None, Some(reference), Some(size)),
            None => (None, None, None),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferTaskReport {
    pub job_id: String,
    pub run_id: u64,
    pub task_id: String,
    pub attempt_id: u64,
    pub worker_id: u32,
    pub worker_session_id: String,
    pub state: TransferTaskState,
    pub progress: TransferProgress,
    pub result_inline: Option<Vec<u8>>,
    pub result_ref: Option<String>,
    pub result_size: Option<u64>,
    pub now_ms: i64,
    pub stale_deadline_at: i64,
}

/// The submitter the master's UFS replayer exports under.
pub const JOURNAL_EXPORT_SUBMITTER: &str = "curvine-master-journal";

/// Submitters Curvine starts on its own rather than on behalf of a caller.
///
/// The UFS replayer exports every completed `fs_mode` file under
/// `curvine-master-journal`, so a job list flooded by write-back hides the
/// caller's own work. A list request may exclude these; a submitter a caller
/// chose (the CLI, the SDK, a board username) is never in this set.
pub const INTERNAL_SUBMITTERS: &[&str] = &[JOURNAL_EXPORT_SUBMITTER];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransferListFilter {
    pub kind: Option<TransferKind>,
    pub state: Option<TransferState>,
    pub submitter: Option<String>,
    pub tenant: Option<String>,
    /// Case-insensitive substring match on target_path.
    pub path: Option<String>,
    pub limit: usize,
    pub offset: usize,
    /// Submitters to leave out of the result, in addition to the filters above.
    pub excluded_submitters: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransferTenantSummary {
    pub tenant: String,
    pub pending: u64,
    pub executing: u64,
    pub completed: u64,
    pub failed: u64,
    pub canceled: u64,
    pub partial_success: u64,
    pub total: u64,
}

impl TransferTenantSummary {
    pub fn active(&self) -> u64 {
        self.pending.saturating_add(self.executing)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        transfer_failure_is_retryable, transfer_failure_message, TransferCommand, TransferKind,
        SOURCE_NOT_FOUND_MARKER,
    };
    use curvine_error::FsError;

    /// The master's journal replay skips a failed export whose message carries
    /// this marker (a source deleted after the entry was applied). A reworded
    /// message must keep the marker, or the replay fails forever.
    #[test]
    fn vanished_export_source_keeps_the_replay_marker() {
        for err in [
            FsError::file_not_found("/curvine/a"),
            FsError::file_expired("/curvine/a"),
        ] {
            let message =
                transfer_failure_message(TransferKind::Export, "/curvine/a", "s3://bucket/a", &err);
            assert!(
                message.contains(SOURCE_NOT_FOUND_MARKER),
                "export FileNotFound/Expired message lost the replay marker: {message}"
            );
        }
    }

    /// A retry only helps when the failure was transient. Failures the target's
    /// own state causes must be classified through the same formatting the
    /// worker reports, or a load re-downloads every refused file three times.
    #[test]
    fn target_state_failures_are_permanent() {
        let target = "/curvine/target";
        for err in [
            FsError::file_exists(target),
            FsError::is_a_directory(target),
            FsError::read_only(target),
            FsError::parent_not_dir(target),
            FsError::not_a_directory(target),
        ] {
            let message =
                transfer_failure_message(TransferKind::Load, "s3://bucket/key", target, &err);
            assert!(
                !transfer_failure_is_retryable(&message),
                "target-state failure offered for retry: {message}"
            );
        }
        for transient in [
            transfer_failure_message(
                TransferKind::Load,
                "s3://bucket/key",
                target,
                &FsError::common("connection reset by peer"),
            ),
            String::new(),
        ] {
            assert!(
                transfer_failure_is_retryable(&transient),
                "transient failure lost its retry: {transient}"
            );
        }
    }

    #[test]
    fn mount_policy_travels_on_the_command() {
        let mount = crate::MountInfo {
            ttl_ms: 3_600_000,
            ttl_action: crate::TtlAction::Free,
            block_size: Some(8 * 1024 * 1024),
            replicas: Some(3),
            storage_type: Some(crate::StorageType::Ssd),
            ..Default::default()
        };
        let mut command = TransferCommand {
            kind: TransferKind::Load,
            source_path: "s3://bucket/a".to_string(),
            target_path: "/data/a".to_string(),
            client_request_id: "job_shared".to_string(),
            ..Default::default()
        };
        command.apply_mount_policy(&mount);
        // The policy is a per-job override, not part of the job identity: a
        // source and its view must keep the same key.
        assert_eq!(command.client_request_id, "job_shared");
        assert_eq!(command.ttl_ms(), Some(3_600_000));
        assert_eq!(command.ttl_action(), Some(crate::TtlAction::Free));
        assert_eq!(command.block_size(), Some(8 * 1024 * 1024));
        assert_eq!(command.replicas(), Some(3));
        assert_eq!(command.storage_type(), Some(crate::StorageType::Ssd));
    }

    #[test]
    fn overwrite_changes_default_client_request_id() {
        let overwrite = TransferCommand::default_client_request_id_with_overwrite(
            TransferKind::Export,
            "/source",
            "s3://bucket/target",
            true,
        );
        let no_overwrite = TransferCommand::default_client_request_id_with_overwrite(
            TransferKind::Export,
            "/source",
            "s3://bucket/target",
            false,
        );

        assert_ne!(overwrite, no_overwrite);
    }

    #[test]
    fn files_digest_does_not_confuse_newline_boundaries() {
        let single_multiline = TransferCommand {
            files: vec!["a\nb".to_string()],
            ..Default::default()
        };
        let two_entries = TransferCommand {
            files: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        };

        assert_ne!(single_multiline.files_digest(), two_entries.files_digest());
    }

    #[test]
    fn files_digest_is_stable_but_order_sensitive() {
        let forward = TransferCommand {
            files: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        };
        let same = TransferCommand {
            files: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        };
        let reversed = TransferCommand {
            files: vec!["b".to_string(), "a".to_string()],
            ..Default::default()
        };

        assert_eq!(forward.files_digest(), same.files_digest());
        assert_ne!(forward.files_digest(), reversed.files_digest());
        assert_eq!(TransferCommand::default().files_digest(), None);
    }

    #[test]
    fn file_list_request_id_is_composed_in_one_place() {
        let with_files = TransferCommand {
            files: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        };
        let digest = with_files.files_digest().unwrap();
        let expected = format!(
            "job_test_files_{}_{digest}",
            TransferCommand::FILES_REQUEST_ID_VERSION
        );

        assert_eq!(
            with_files.file_list_request_id_for("job_test"),
            Some(expected.clone())
        );
        assert_eq!(
            TransferCommand::file_list_request_id("job_test", &digest),
            expected
        );
        assert!(with_files
            .file_list_request_id_for("job_test")
            .unwrap()
            .starts_with("job_test_files_"));
        assert_eq!(
            TransferCommand::default().file_list_request_id_for("job_test"),
            None
        );
    }

    #[test]
    fn files_digest_is_versioned_against_the_legacy_encoding() {
        use curvine_runtime::common::Utils;

        let two_entries = TransferCommand {
            files: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        };

        assert_eq!(two_entries.legacy_files_digest(), Some(Utils::md5("a\nb")));
        assert_ne!(
            two_entries.files_digest(),
            two_entries.legacy_files_digest()
        );
        assert_eq!(TransferCommand::default().legacy_files_digest(), None);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleTaskAttempt {
    pub task: TransferTaskRecord,
}

const TARGET_EXISTS_PREFIX: &str = "target already exists: ";
const TARGET_PARENT_NOT_DIR_PREFIX: &str = "target parent is not a directory: ";
const TARGET_IS_DIR_PREFIX: &str = "target is a directory: ";
const TARGET_READ_ONLY_PREFIX: &str = "target is read-only: ";

/// The [`transfer_failure_message`] prefixes that describe the *target's* own
/// state rather than a transient problem. Another attempt copies the same
/// bytes to the same target and gets the same answer.
const PERMANENT_TARGET_PREFIXES: [&str; 4] = [
    TARGET_EXISTS_PREFIX,
    TARGET_PARENT_NOT_DIR_PREFIX,
    TARGET_IS_DIR_PREFIX,
    TARGET_READ_ONLY_PREFIX,
];

/// Whether a retry can plausibly succeed after a failure formatted by
/// [`transfer_failure_message`]. Unknown and empty messages stay retryable so
/// rows written by older workers keep their behaviour.
pub fn transfer_failure_is_retryable(message: &str) -> bool {
    !PERMANENT_TARGET_PREFIXES
        .iter()
        .any(|prefix| message.starts_with(prefix))
}

pub fn transfer_failure_message(
    kind: TransferKind,
    source_path: &str,
    target_path: &str,
    err: &FsError,
) -> String {
    match err.kind() {
        ErrorKind::FileNotFound | ErrorKind::Expired => match kind {
            TransferKind::Export => format!("{SOURCE_NOT_FOUND_MARKER} {source_path}"),
            TransferKind::Load | TransferKind::Resync => {
                format!("source object not found: {source_path}")
            }
        },
        ErrorKind::FileAlreadyExists => format!("{TARGET_EXISTS_PREFIX}{target_path}"),
        ErrorKind::ParentNotDir | ErrorKind::NotADirectory => {
            format!("{TARGET_PARENT_NOT_DIR_PREFIX}{target_path}")
        }
        ErrorKind::IsADirectory => format!("{TARGET_IS_DIR_PREFIX}{target_path}"),
        ErrorKind::ReadOnly => format!("{TARGET_READ_ONLY_PREFIX}{target_path}"),
        ErrorKind::DiskOutOfSpace => {
            format!("Not enough Curvine worker disk space to transfer {source_path}; free space and retry")
        }
        ErrorKind::Timeout => format!(
            "Timed out while accessing {source_path}; verify storage connectivity and retry"
        ),
        ErrorKind::IO | ErrorKind::Ufs | ErrorKind::Pipeline => format!(
            "Cannot access transfer storage for {source_path}; verify the mount, credentials, and network connectivity"
        ),
        ErrorKind::TransferStoreUnavailable => {
            "Transfer metadata store is unavailable; retry after it recovers".to_string()
        }
        ErrorKind::TransferOverloaded => "Transfer service is busy; retry later".to_string(),
        _ => format!("Transfer from {source_path} to {target_path} failed: {err}"),
    }
}
