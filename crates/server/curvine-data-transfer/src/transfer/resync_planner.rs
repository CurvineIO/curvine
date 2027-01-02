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

//! Planner for [`TransferKind::Resync`]: reconcile the Curvine metadata of an
//! fs_mode mount (or one subtree of it) with what its UFS holds.
//!
//! The planner walks the UFS subtree breadth-first, creates the Curvine
//! directories it finds (unless the job is a dry run) and compares every UFS
//! file with the Curvine entry at the same path through [`plan_resync`].
//! Entries that are already in sync are counted as skipped; an entry that has
//! to be rewritten or created becomes one task, and so does an entry that
//! needs a human: its task fails with the reason (and is not retried: it
//! reports no bytes), so the job ends `partial_success` -- or `failed` when
//! nothing else needed a change -- and the task list names the path. The worker decides
//! again from the Curvine status it reads just before writing, so a plan that
//! went stale while it waited is never applied blindly.

use crate::concurrency::{task_price, task_uses_egress};
use crate::job_worker_client::legacy_load_task_request;
use crate::transfer::planner::{
    matches_load_export_mount, report_planning_progress, transfer_command, transfer_job_info,
    PlannedTransfer, PlannerContext, PlanningProgressSink, TaskPayloadBuilder, TaskPricer,
    TransferPlannerPlugin,
};
use crate::transfer::{job_mount_snapshot, ClusterMetadataCache, MountSnapshot};
use async_trait::async_trait;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::Path;
use curvine_model::{
    plan_resync, FileStatus, ListOptions, MountInfo, ResyncAction, ResyncCvSnapshot,
    ResyncTaskPlan, TransferCommand, TransferJobRecord, TransferKind, TransferTaskInfo,
    TransferTaskRecord, TransferTaskReportInfo, TransferTaskState,
};
use curvine_runtime::common::LocalTime;
use futures::StreamExt;
use log::warn;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

/// Page size of the literal Curvine directory listing.
const CV_LIST_PAGE_SIZE: usize = 1_000;

pub struct ResyncPlanner;

impl ResyncPlanner {
    pub const KINDS: &'static [TransferKind] = &[TransferKind::Resync];
}

#[async_trait]
impl TransferPlannerPlugin for ResyncPlanner {
    fn kinds(&self) -> &'static [TransferKind] {
        Self::KINDS
    }

    fn validate_options(&self, command: &TransferCommand) -> FsResult<()> {
        if !command.files.is_empty() {
            return Err(FsError::invalid_argument(
                "resync walks the whole subtree; a file list is not supported",
            ));
        }
        for (key, value) in &command.options {
            if key != TransferCommand::DRY_RUN_OPTION && key != TransferCommand::LOAD_OPTION {
                return Err(FsError::invalid_argument(format!(
                    "resync does not support option {key}"
                )));
            }
            if value.parse::<bool>().is_err() {
                return Err(FsError::invalid_argument(format!(
                    "resync {key} must be true or false, got {value}"
                )));
            }
        }
        Ok(())
    }

    fn validate_direction(
        &self,
        command: &TransferCommand,
        source: &Path,
        target: &Path,
    ) -> FsResult<()> {
        if !source.is_cv() && target.is_cv() {
            Ok(())
        } else {
            Err(FsError::invalid_argument(format!(
                "resync requires a UFS source and a Curvine target: {} -> {}",
                command.source_path, command.target_path
            )))
        }
    }

    fn submit_mount_snapshot(
        &self,
        command: &TransferCommand,
        cache: &ClusterMetadataCache,
    ) -> FsResult<Option<MountSnapshot>> {
        let source = Path::from_str(&command.source_path)?;
        let target = Path::from_str(&command.target_path)?;
        // Refresh first: the planner and the worker compare this snapshot with
        // the live mount, so a cached entry from before a remount or an
        // update would fail the job as "mount changed".
        let snapshot = cache.find_mount_refreshed(command.kind, &source, &target, |mount| {
            matches_load_export_mount(command.kind, &source, &target, mount)
        })?;
        let mount = &snapshot.mount;
        // A bind view shares its source's UFS path and inode subtree, so a
        // resync of the source covers it. Its `bind_of` link does not travel
        // with the job's mount snapshot, which would make every identity check
        // against the live view fail.
        if let Some(source_id) = mount.bind_of {
            let source_path = cache
                .snapshot()
                .mounts
                .iter()
                .find(|m| m.mount_id == source_id)
                .map(|m| m.cv_path.clone())
                .unwrap_or_else(|| format!("mount {source_id}"));
            return Err(FsError::invalid_argument(format!(
                "resync is not allowed on bind view {}: resync its source {} instead",
                mount.cv_path, source_path
            )));
        }
        if !mount.is_fs_mode() {
            return Err(FsError::invalid_argument(format!(
                "resync is only allowed for fs_mode mounts: {} is {:?}",
                mount.cv_path, mount.write_type
            )));
        }
        // Both ends must name the same entry: a mismatched pair would import
        // one UFS subtree under the name of another.
        let expected = mount.get_cv_path(&source)?;
        if expected.path() != target.path() {
            return Err(FsError::invalid_argument(format!(
                "resync target {} does not mirror source {} (expected {})",
                target.full_path(),
                source.full_path(),
                expected.full_path()
            )));
        }
        Ok(Some(snapshot))
    }

    fn task_type(&self, _kind: TransferKind) -> TransferKind {
        TransferKind::Resync
    }

    async fn plan(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
        progress: Option<&PlanningProgressSink>,
    ) -> FsResult<PlannedTransfer> {
        let mount = job_mount_snapshot(job, context.cluster_cache())?;
        let command = transfer_command(job)?;
        ResyncWalk::new(job, context, &mount, command.dry_run(), progress)
            .load(command.load())
            .run()
            .await
    }

    fn prepare_task_pricer(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
    ) -> FsResult<Option<TaskPricer>> {
        if !transfer_command(job)?.load() {
            // Nothing but metadata tasks.
            return Ok(None);
        }
        let job_info = load_job_info(job, context)?;
        Ok(Some(Box::new(move |task| {
            // Only an entry that loads its data holds anything in flight. It
            // is priced from the task description the worker receives, so the
            // scheduler and the worker agree on what it holds.
            let plan = serde_json::from_str::<ResyncTaskPlan>(&task.source_read_plan_json).ok()?;
            if !plan.load {
                return None;
            }
            let info = TransferTaskInfo {
                job: job_info.clone(),
                task_id: task.task_id.clone(),
                worker: Default::default(),
                source_path: task.source_path.clone(),
                target_path: task.target_path.clone(),
                create_time: 0,
                source_read_plan_json: String::new(),
                source_meta: plan.ufs,
                transfer_report: None,
            };
            task_uses_egress(&info).then(|| task_price(&info))
        })))
    }

    fn task_prices_differ(&self) -> bool {
        // Metadata tasks and loading tasks share a job.
        true
    }

    fn prepare_task_payload(
        &self,
        job: &TransferJobRecord,
        context: &PlannerContext,
    ) -> FsResult<TaskPayloadBuilder> {
        let job_info = load_job_info(job, context)?;
        Ok(Box::new(move |dispatch| {
            let task = dispatch.task;
            let worker = dispatch.worker;
            let source_meta = serde_json::from_str::<ResyncTaskPlan>(&task.source_read_plan_json)
                .map(|plan| plan.ufs)
                .map_err(|_| {
                    FsError::common(format!("resync task {} has an invalid plan", task.task_id))
                })?;
            legacy_load_task_request(
                TransferKind::Resync,
                &TransferTaskInfo {
                    job: job_info.clone(),
                    task_id: task.task_id.clone(),
                    worker: worker.address.clone(),
                    source_path: task.source_path.clone(),
                    target_path: task.target_path.clone(),
                    create_time: dispatch.now_ms,
                    source_read_plan_json: task.source_read_plan_json.clone(),
                    source_meta,
                    transfer_report: Some(TransferTaskReportInfo {
                        run_id: task.run_id,
                        attempt_id: dispatch.attempt_id,
                        worker_id: worker.worker_id(),
                        worker_session_id: worker.worker_session_id.clone(),
                        report_target: dispatch
                            .report_endpoints
                            .first()
                            .cloned()
                            .unwrap_or_default(),
                        report_endpoints: dispatch.report_endpoints.to_vec(),
                    }),
                },
            )
        }))
    }
}

/// What the walk found, by outcome.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResyncCounts {
    pub rewrite: u64,
    pub create: u64,
    pub refused: u64,
    pub unchanged: u64,
    pub unflushed: u64,
    pub writing: u64,
}

impl ResyncCounts {
    fn skipped(&self) -> u64 {
        self.unchanged + self.unflushed + self.writing
    }

    pub(crate) fn message(&self, dry_run: bool) -> String {
        format!(
            "{}resync planned: rewrite={} create={} refused={} unchanged={} unflushed={} writing={}",
            if dry_run { "dry run: " } else { "" },
            self.rewrite,
            self.create,
            self.refused,
            self.unchanged,
            self.unflushed,
            self.writing
        )
    }
}

struct ResyncWalk<'a> {
    job: &'a TransferJobRecord,
    context: &'a PlannerContext,
    mount: &'a MountInfo,
    dry_run: bool,
    /// Created entries load their data (`TransferCommand::LOAD_OPTION`).
    load: bool,
    progress: Option<&'a PlanningProgressSink>,
    tasks: Vec<TransferTaskRecord>,
    counts: ResyncCounts,
    discovered: u64,
    last_progress: Instant,
    /// Set once the plan reached `transfer.max_tasks_per_transfer` tasks.
    truncated: bool,
}

impl<'a> ResyncWalk<'a> {
    fn new(
        job: &'a TransferJobRecord,
        context: &'a PlannerContext,
        mount: &'a MountInfo,
        dry_run: bool,
        progress: Option<&'a PlanningProgressSink>,
    ) -> Self {
        Self {
            job,
            context,
            mount,
            dry_run,
            load: false,
            progress,
            tasks: Vec::new(),
            counts: ResyncCounts::default(),
            discovered: 0,
            last_progress: Instant::now(),
            truncated: false,
        }
    }

    fn load(mut self, load: bool) -> Self {
        self.load = load;
        self
    }

    async fn run(mut self) -> FsResult<PlannedTransfer> {
        let start = Path::from_str(&self.job.source_path)?;
        let ufs_root = Path::from_str(&self.mount.ufs_path)?;
        self.check_mount_current(&Path::from_str(&self.job.target_path)?)
            .await?;

        match self.context.get_optional_status(&start, self.mount).await? {
            Some(status) if status.is_dir => {
                // Object stores can hold both `name` (an object) and `name/`
                // (a prefix), and `stat` prefers the directory for an
                // extensionless name. The mount root is exempt: its parent
                // prefix belongs to the bucket, which a mount-scoped
                // credential may not list.
                let at_mount_root = start.full_path().trim_end_matches('/')
                    == ufs_root.full_path().trim_end_matches('/');
                if !at_mount_root && self.ufs_has_exact_object(&start).await? {
                    return err_box!(
                        "ambiguous UFS path {}: an object and a directory prefix both exist; \
                         resync the directory explicitly or remove one of them",
                        start.full_path()
                    );
                }
            }
            Some(status) => {
                // An object that also has children under `name/` is ambiguous
                // the other way round: as a file it would hide the subtree.
                if self.ufs_prefix_has_children(&start, true).await? {
                    return err_box!(
                        "ambiguous UFS path {}: an object and a directory prefix both exist; \
                         resync the directory explicitly or remove one of them",
                        start.full_path()
                    );
                }
                // The request names one object: reconcile it alone and never
                // create a directory over it.
                let cv_path = self.mount.get_cv_path(&start)?;
                let cv_status = self
                    .context
                    .get_optional_status(&cv_path, self.mount)
                    .await?;
                self.discovered += 1;
                self.plan_file(&start, &cv_path, status, cv_status.as_ref())?;
                return Ok(self.finish());
            }
            None => {
                let has_children = self.ufs_prefix_has_children(&start, false).await?;
                // An empty bucket prefix has no directory object: a first
                // mount of it has nothing to import, which is not an error.
                let at_mount_root = start.full_path().trim_end_matches('/')
                    == ufs_root.full_path().trim_end_matches('/');
                if at_mount_root && !has_children {
                    return Ok(self.finish());
                }
                // Object stores answer an empty listing for any prefix, so a
                // typo would otherwise become an empty Curvine directory that
                // the journal then replays to the UFS.
                if !has_children {
                    return err_box!(
                        "no UFS object or directory at {}; refusing to create an empty directory",
                        start.full_path()
                    );
                }
            }
        }

        let mut queue = VecDeque::from([start]);
        while let Some(ufs_dir) = queue.pop_front() {
            if self.truncated {
                break;
            }
            let cv_dir = self.mount.get_cv_path(&ufs_dir)?;
            // The mount can be removed or replaced while the walk runs; the
            // snapshot would otherwise keep importing into a namespace that is
            // no longer this mount.
            self.check_mount_current(&cv_dir).await?;

            let ufs_entries = match self.list_ufs(&ufs_dir).await {
                Ok(entries) => entries,
                Err(err) => {
                    let reason =
                        format!("cannot list UFS directory {}: {}", ufs_dir.full_path(), err);
                    self.refuse(&ufs_dir, &cv_dir, directory_status(&ufs_dir), reason)?;
                    continue;
                }
            };

            if !self.dry_run {
                if let Err(err) = self.context.filesystem().mkdir(&cv_dir, true).await {
                    let reason = format!(
                        "cannot create Curvine directory {}: {}",
                        cv_dir.full_path(),
                        err
                    );
                    self.refuse(&ufs_dir, &cv_dir, directory_status(&ufs_dir), reason)?;
                    continue;
                }
            } else if let Some(status) = self
                .context
                .get_optional_status(&cv_dir, self.mount)
                .await?
            {
                // A dry run must predict the mkdir failure instead of counting
                // the children of a path that is a file in Curvine.
                if !status.is_dir {
                    let reason = format!(
                        "{} is a file in Curvine but a directory in the UFS",
                        cv_dir.full_path()
                    );
                    self.refuse(&ufs_dir, &cv_dir, directory_status(&ufs_dir), reason)?;
                    continue;
                }
            }

            let cv_entries = self.list_cv(&cv_dir).await?;

            // A listing can return `name` (an object) and `name/` (a prefix)
            // with the same path. Importing either would shadow the other, so
            // the path and its subtree are refused.
            let dir_paths: HashSet<&str> = ufs_entries
                .iter()
                .filter(|entry| entry.is_dir)
                .map(|entry| entry.path.as_str())
                .collect();
            let file_paths: HashSet<&str> = ufs_entries
                .iter()
                .filter(|entry| !entry.is_dir)
                .map(|entry| entry.path.as_str())
                .collect();

            for (index, entry) in ufs_entries.iter().enumerate() {
                if self.truncated {
                    break;
                }
                if index > 0 && index.is_multiple_of(256) {
                    // A flat prefix can hold a million keys; yield so the
                    // scheduler keeps renewing the plan lease.
                    tokio::task::yield_now().await;
                }
                let ufs_path = Path::from_str(&entry.path)?;
                let cv_path = self.mount.get_cv_path(&ufs_path)?;
                if entry.is_dir {
                    if !file_paths.contains(entry.path.as_str()) {
                        queue.push_back(ufs_path);
                    }
                    continue;
                }
                self.discovered += 1;
                if dir_paths.contains(entry.path.as_str()) {
                    let reason = format!(
                        "{} is both an object and a directory prefix in the UFS",
                        entry.path
                    );
                    self.refuse(&ufs_path, &cv_path, entry.clone(), reason)?;
                    continue;
                }
                let cv_status = cv_entries.get(cv_path.full_path());
                self.plan_file(&ufs_path, &cv_path, entry.clone(), cv_status)?;
            }
        }

        Ok(self.finish())
    }

    fn plan_file(
        &mut self,
        ufs_path: &Path,
        cv_path: &Path,
        ufs: FileStatus,
        cv: Option<&FileStatus>,
    ) -> FsResult<()> {
        self.report_progress(false);
        match plan_resync(cv, &ufs) {
            ResyncAction::SkipUnchanged => self.counts.unchanged += 1,
            ResyncAction::SkipUnflushed => self.counts.unflushed += 1,
            ResyncAction::SkipWriting => self.counts.writing += 1,
            ResyncAction::Conflict => {
                let reason = format!(
                    "Curvine and UFS disagree on the file type of {}",
                    cv_path.full_path()
                );
                self.refuse(ufs_path, cv_path, ufs, reason)?;
            }
            ResyncAction::Multilink => {
                let reason = format!(
                    "{} shares its inode with another name; detach it first",
                    cv_path.full_path()
                );
                self.refuse(ufs_path, cv_path, ufs, reason)?;
            }
            ResyncAction::Rewrite { .. } => {
                if self.push_task(ufs_path, cv_path, ufs, cv.map(ResyncCvSnapshot::of), None) {
                    self.counts.rewrite += 1;
                }
            }
            ResyncAction::Create { .. } => {
                if self.push_task(ufs_path, cv_path, ufs, None, None) {
                    self.counts.create += 1;
                }
            }
        }
        Ok(())
    }

    /// An entry that needs a human. It becomes a task that fails with
    /// `reason`, so the job reports it; a dry run only counts it.
    fn refuse(
        &mut self,
        ufs_path: &Path,
        cv_path: &Path,
        ufs: FileStatus,
        reason: String,
    ) -> FsResult<()> {
        warn!("resync {}: {}", self.job.job_id, reason);
        if self.push_task(ufs_path, cv_path, ufs, None, Some(reason)) {
            self.counts.refused += 1;
        }
        Ok(())
    }

    fn push_task(
        &mut self,
        ufs_path: &Path,
        cv_path: &Path,
        ufs: FileStatus,
        cv: Option<ResyncCvSnapshot>,
        refuse: Option<String>,
    ) -> bool {
        if self.dry_run {
            // Counted, never stored.
            return true;
        }
        if self.tasks.len() >= self.context.max_tasks_per_transfer() {
            // Stop here instead of failing the whole plan: the entries already
            // planned are applied, so each re-run reconciles the next batch
            // and a large first import converges.
            self.truncated = true;
            return false;
        }
        // Only an entry the resync creates carries its data: a rewrite
        // re-points an existing inode, and the master's CAS on the planned
        // snapshot is what keeps it safe.
        let load = self.load && cv.is_none() && refuse.is_none();
        let plan = ResyncTaskPlan {
            ufs,
            cv,
            refuse,
            load,
        };
        let task = self.task_record(ufs_path.clone_uri(), cv_path.clone_uri(), &plan);
        self.tasks.push(task);
        true
    }

    fn task_record(
        &self,
        source_path: String,
        target_path: String,
        plan: &ResyncTaskPlan,
    ) -> TransferTaskRecord {
        TransferTaskRecord {
            job_id: self.job.job_id.clone(),
            run_id: self.job.run_id,
            task_id: format!("{}_task_{}", self.job.job_id, self.tasks.len()),
            attempt_id: 0,
            source_path,
            target_path,
            worker_id: 0,
            worker_session_id: String::new(),
            // A plan of plain data fields always serializes.
            source_read_plan_json: serde_json::to_string(plan)
                .expect("a resync task plan serializes"),
            report_target_json: String::new(),
            state: TransferTaskState::Pending,
            progress: Default::default(),
            spec_blob: Vec::new(),
            result_json: String::new(),
            retry_count: 0,
            attempt_started_at: 0,
            last_report_at: 0,
            stale_deadline_at: 0,
            updated_at: LocalTime::mills() as i64,
        }
    }

    fn finish(mut self) -> PlannedTransfer {
        self.report_progress(true);
        let mut message = self.counts.message(self.dry_run);
        if self.load && self.counts.create > 0 {
            message = format!("{message}; created entries load their data");
        }
        if self.truncated {
            // One task beyond the limit on purpose: it fails with the reason,
            // so the job does not report a complete resync.
            let reason = format!(
                "resync stopped after {} entries (transfer.max_tasks_per_transfer); \
                 re-run it to reconcile the rest",
                self.tasks.len()
            );
            message = format!("{message}; {reason}");
            let plan = ResyncTaskPlan {
                ufs: Path::from_str(&self.job.source_path)
                    .map(|path| directory_status(&path))
                    .unwrap_or_default(),
                cv: None,
                refuse: Some(reason),
                load: false,
            };
            let marker = self.task_record(
                self.job.source_path.clone(),
                self.job.target_path.clone(),
                &plan,
            );
            self.tasks.push(marker);
        }
        PlannedTransfer {
            tasks: self.tasks,
            total_size: 0,
            skipped_files: self.counts.skipped() as usize,
            skipped_size: 0,
            cv_metadata_epoch: None,
            message: Some(message),
        }
    }

    fn report_progress(&mut self, force: bool) {
        report_planning_progress(
            self.progress,
            self.discovered,
            0,
            &mut self.last_progress,
            force,
        );
    }

    async fn check_mount_current(&self, cv_path: &Path) -> FsResult<()> {
        match self.context.filesystem().get_mount_info(cv_path).await? {
            Some(current) if current == *self.mount => Ok(()),
            Some(_) => err_box!(
                "mount {} changed during resync; re-run it",
                self.mount.cv_path
            ),
            None => err_box!("mount {} disappeared during resync", self.mount.cv_path),
        }
    }

    async fn list_ufs(&self, dir: &Path) -> FsResult<Vec<FileStatus>> {
        let mut stream = self.context.list_stream(dir, self.mount).await?;
        let mut entries = Vec::new();
        while let Some(entry) = stream.next().await {
            entries.push(entry?);
            if entries.len().is_multiple_of(1024) {
                tokio::task::yield_now().await;
            }
        }
        Ok(entries)
    }

    /// The Curvine directory, keyed by path. `list_options` is literal: a
    /// directory named `run[1]` is a name, not a pattern.
    async fn list_cv(&self, dir: &Path) -> FsResult<HashMap<String, FileStatus>> {
        let fs = self.context.filesystem();
        let mut entries = HashMap::new();
        let mut start_after = None;
        loop {
            let options = ListOptions {
                limit: Some(CV_LIST_PAGE_SIZE),
                start_after: start_after.clone(),
            };
            let mut page = match fs.list_options(dir, options).await {
                Ok(page) => page,
                Err(FsError::FileNotFound(_)) => break,
                Err(err) => return Err(err),
            };
            if page.is_empty() {
                break;
            }
            start_after = page.last().map(|status| status.name.clone());
            let has_more = page.has_more;
            for status in page.take() {
                entries.insert(status.path.clone(), status);
            }
            if !has_more {
                break;
            }
        }
        Ok(entries)
    }

    /// Whether the parent listing has an object at exactly `path`. Used for
    /// the extensionless `name` + `name/` ambiguity, which `stat` resolves in
    /// favour of the directory.
    async fn ufs_has_exact_object(&self, path: &Path) -> FsResult<bool> {
        let Ok(Some(parent)) = path.parent() else {
            return Ok(false);
        };
        let mut stream = self.context.list_stream(&parent, self.mount).await?;
        while let Some(entry) = stream.next().await {
            let entry = entry?;
            if !entry.is_dir && entry.path == path.full_path() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a prefix has any child. Tells a directory from a typo on
    /// backends without directory objects, and recognises an object that
    /// also has children (`known_file`).
    async fn ufs_prefix_has_children(&self, path: &Path, known_file: bool) -> FsResult<bool> {
        match self.context.list_stream(path, self.mount).await {
            Ok(mut stream) => match stream.next().await {
                Some(Ok(_)) => Ok(true),
                Some(Err(err)) => Err(err),
                None => Ok(false),
            },
            // Listing a real file is an error on some backends; that is not a
            // directory with children.
            Err(_) if known_file => Ok(false),
            Err(err) => Err(err),
        }
    }
}

/// The job description a resync task carries, for its payload and its price.
///
/// The raw mount, without the copy tuning load applies: the worker compares
/// this record with the live mount before it writes, and a created entry that
/// loads its data falls back to the default stream count. A loading entry must
/// never replace something that appeared after the plan, so the load commit
/// runs with overwrite=false.
fn load_job_info(
    job: &TransferJobRecord,
    context: &PlannerContext,
) -> FsResult<curvine_model::TransferJobInfo> {
    let mount = job_mount_snapshot(job, context.cluster_cache())?;
    let mut job_info = transfer_job_info(job, &mount, context.client_conf());
    job_info.overwrite = Some(false);
    Ok(job_info)
}

fn directory_status(path: &Path) -> FileStatus {
    FileStatus {
        path: path.full_path().to_string(),
        is_dir: true,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(options: &[(&str, &str)]) -> TransferCommand {
        let mut command = TransferCommand::resync("s3://bucket/a", "/mnt/a", false, "test");
        command.options = options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        command
    }

    #[test]
    fn only_boolean_dry_run_and_load_options_are_accepted() {
        let planner = ResyncPlanner;
        assert!(planner.validate_options(&command(&[])).is_ok());
        assert!(planner
            .validate_options(&command(&[("dry_run", "true")]))
            .is_ok());
        assert!(planner
            .validate_options(&command(&[("dry_run", "yes")]))
            .is_err());
        assert!(planner
            .validate_options(&command(&[("load", "true"), ("dry_run", "false")]))
            .is_ok());
        assert!(planner
            .validate_options(&command(&[("load", "1")]))
            .is_err());
        // Load-job options such as overwrite must not silently ride along.
        assert!(planner
            .validate_options(&command(&[("overwrite", "false")]))
            .is_err());

        let mut with_files = command(&[]);
        with_files.files = vec!["a".to_string()];
        assert!(planner.validate_options(&with_files).is_err());
    }

    #[test]
    fn resync_reads_the_ufs_and_writes_curvine() {
        let planner = ResyncPlanner;
        let ufs = Path::from_str("s3://bucket/a").unwrap();
        let cv = Path::from_str("/mnt/a").unwrap();
        let command = command(&[]);
        assert!(planner.validate_direction(&command, &ufs, &cv).is_ok());
        assert!(planner.validate_direction(&command, &cv, &ufs).is_err());
        assert!(planner.validate_direction(&command, &cv, &cv).is_err());
    }

    #[test]
    fn every_resync_request_gets_a_fresh_id() {
        // A finished resync must never be replayed for a new request.
        let first = TransferCommand::resync("s3://bucket/a", "/mnt/a", false, "test");
        let second = TransferCommand::resync("s3://bucket/a", "/mnt/a", false, "test");
        assert_ne!(first.client_request_id, second.client_request_id);
        assert_eq!(first.job_key(), second.job_key());
        assert!(!first.dry_run());
        assert!(TransferCommand::resync("s3://bucket/a", "/mnt/a", true, "test").dry_run());
        let loading =
            TransferCommand::resync("s3://bucket/a", "/mnt/a", false, "test").with_load(true);
        assert!(loading.load());
        assert!(!loading.with_load(false).load());
    }
}
