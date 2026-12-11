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

//! Worker side of [`TransferKind::Resync`]: reconcile one Curvine entry with
//! the UFS object the planner listed for it.
//!
//! The task carries the planner's UFS status and the Curvine state the planner
//! decided against. The Curvine entry is read again here, right before the
//! write: if it moved since the plan (created, deleted, or exported at another
//! snapshot) the task changes nothing and the next resync decides afresh.
//! Otherwise [`plan_resync`] decides once more, and a rewrite carries the
//! planned snapshot so the master refuses it if the inode changes in between.
//! No data is copied for a rewrite: the inode is re-pointed at the UFS object
//! (`sync_ufs_meta`), which is one journal entry and never replays to the UFS.
//! A created entry is metadata only as well, unless the job asked for its data
//! (`ResyncTaskPlan::load`): then the task runs the load copy for that object,
//! with the same commit protocol a load job uses.

use super::{
    JobExecutor, JobFuture, JobPlugin, ProgressReporter, ResourceClass, TaskContext, TaskExecCtx,
    TaskExecution, TaskOutcome, TaskTerminalReport,
};
use crate::common::UfsFactory;
use crate::worker::task::transfer_task_runner::TransferTaskRunner;
use curvine_client_core::file::CurvineFileSystem;
use curvine_error::{ErrorKind, FsError, FsResult};
use curvine_fs_api::Path;
use curvine_model::{
    plan_resync, resync_plan_is_stale, ResyncAction, ResyncTaskPlan, TransferKind,
    TransferTaskInfo, WorkerTaskProgress, WorkerTaskState,
};
use log::{info, warn};
use std::sync::Arc;

pub struct ResyncPlugin {
    fs: CurvineFileSystem,
    factory: Arc<UfsFactory>,
    progress_interval_ms: u64,
    task_timeout_ms: u64,
}

impl ResyncPlugin {
    pub fn new(
        fs: CurvineFileSystem,
        factory: Arc<UfsFactory>,
        progress_interval_ms: u64,
        task_timeout_ms: u64,
    ) -> Self {
        Self {
            fs,
            factory,
            progress_interval_ms,
            task_timeout_ms,
        }
    }

    /// Whether the task loads the entry it creates. The planner prices
    /// exactly these tasks against the cluster-wide budget; every other
    /// resync task only talks to the master.
    pub(crate) fn loads_data(task: &TransferTaskInfo) -> bool {
        serde_json::from_str::<ResyncTaskPlan>(&task.source_read_plan_json)
            .is_ok_and(|plan| plan.load)
    }
}

impl JobPlugin for ResyncPlugin {
    fn task_kinds(&self) -> Vec<TransferKind> {
        vec![TransferKind::Resync]
    }

    fn name(&self) -> &'static str {
        "resync"
    }

    fn resource_class(&self) -> ResourceClass {
        // Two master RPCs per metadata task; a created entry that loads its
        // data also copies the object (see `ResyncTaskPlan::load`).
        ResourceClass::Remote
    }

    fn copies_data(&self, task: &TransferTaskInfo) -> bool {
        Self::loads_data(task)
    }

    fn create_executor(
        &self,
        task: Arc<TaskContext>,
        reporter: ProgressReporter,
    ) -> FsResult<Box<dyn JobExecutor>> {
        Ok(Box::new(ResyncExecutor {
            task,
            fs: self.fs.clone(),
            factory: self.factory.clone(),
            reporter,
            progress_interval_ms: self.progress_interval_ms,
            task_timeout_ms: self.task_timeout_ms,
        }))
    }
}

struct ResyncExecutor {
    task: Arc<TaskContext>,
    fs: CurvineFileSystem,
    factory: Arc<UfsFactory>,
    reporter: ProgressReporter,
    progress_interval_ms: u64,
    task_timeout_ms: u64,
}

impl JobExecutor for ResyncExecutor {
    fn run(self: Box<Self>, _ctx: TaskExecCtx) -> JobFuture {
        Box::pin(async move { Ok(self.execute().await) })
    }
}

/// What one task did, for the task's progress message.
enum Reconciled {
    Done(String),
    /// The entry needs a human (or a re-run); the task fails with the reason.
    Refused(String),
    Canceled,
    /// A created entry whose data the job asked for: run the load copy.
    Load,
}

impl ResyncExecutor {
    async fn execute(self) -> TaskExecution {
        if self.task.is_cancel() {
            let progress = self
                .task
                .set_canceled("resync task canceled before it started");
            return self.finish(TaskOutcome::Canceled, progress);
        }
        self.task
            .update_state(WorkerTaskState::Loading, "resync task started");

        match self.reconcile().await {
            Ok(Reconciled::Done(message)) => {
                info!(
                    "resync task {} of job {}: {}",
                    self.task.info.task_id, self.task.info.job.job_id, message
                );
                self.task.update_state(WorkerTaskState::Completed, message);
                let progress = self.task.progress();
                self.finish(TaskOutcome::Completed, progress)
            }
            Ok(Reconciled::Canceled) => {
                let progress = self.task.set_canceled("resync task canceled");
                self.finish(TaskOutcome::Canceled, progress)
            }
            Ok(Reconciled::Refused(message)) => self.fail(message),
            Ok(Reconciled::Load) => {
                info!(
                    "resync task {} of job {}: loading {}",
                    self.task.info.task_id, self.task.info.job.job_id, self.task.info.target_path
                );
                // The load runner owns the copy, its commit (temp output and
                // rename, overwrite=false), progress and terminal report.
                TransferTaskRunner::new(
                    self.task.clone(),
                    self.fs.clone(),
                    self.factory.clone(),
                    self.reporter,
                    self.progress_interval_ms,
                    self.task_timeout_ms,
                )
                .run()
                .await
            }
            Err(err) => self.fail(err.to_string()),
        }
    }

    fn fail(&self, message: String) -> TaskExecution {
        warn!(
            "resync task {} of job {} failed: {}",
            self.task.info.task_id, self.task.info.job.job_id, message
        );
        let progress = self.task.set_failed(message.clone());
        self.finish(
            TaskOutcome::Failed {
                retryable: false,
                message,
            },
            progress,
        )
    }

    async fn reconcile(&self) -> FsResult<Reconciled> {
        let info = &self.task.info;
        let plan: ResyncTaskPlan =
            serde_json::from_str(&info.source_read_plan_json).map_err(|_| {
                FsError::common(format!("resync task {} has an invalid plan", info.task_id))
            })?;
        if let Some(reason) = plan.refuse {
            return Ok(Reconciled::Refused(reason));
        }

        let cv_path = Path::from_str(&info.target_path)?;
        let mount = &info.job.mount_info;
        let client = self.fs.fs_client();
        // The plan can be minutes old: the path must still belong to the
        // mount (and configuration) it was planned against.
        match client.get_mount_info(&cv_path).await? {
            Some(current) if current == *mount => {}
            Some(_) => {
                return Ok(Reconciled::Refused(format!(
                    "mount {} changed after the resync was planned; re-run it",
                    mount.cv_path
                )))
            }
            None => {
                return Ok(Reconciled::Refused(format!(
                    "mount {} disappeared after the resync was planned",
                    mount.cv_path
                )))
            }
        }

        let cv_status = match self.fs.get_status(&cv_path).await {
            Ok(status) => Some(status),
            Err(err) if matches!(err.kind(), ErrorKind::FileNotFound | ErrorKind::Expired) => None,
            Err(err) => return Err(err),
        };
        if self.task.is_cancel() {
            return Ok(Reconciled::Canceled);
        }

        let path = cv_path.full_path();
        if resync_plan_is_stale(plan.cv, cv_status.as_ref()) {
            return Ok(Reconciled::Done(format!(
                "skipped, changed since the resync was planned: {path}; re-run the resync"
            )));
        }
        let done = match plan_resync(cv_status.as_ref(), &plan.ufs) {
            ResyncAction::SkipUnchanged => format!("unchanged: {path}"),
            ResyncAction::SkipUnflushed => format!("skipped, not exported yet: {path}"),
            ResyncAction::SkipWriting => format!("skipped, being written: {path}"),
            ResyncAction::Conflict => {
                return Ok(Reconciled::Refused(format!(
                    "Curvine and UFS disagree on the file type of {path}"
                )))
            }
            ResyncAction::Multilink => {
                return Ok(Reconciled::Refused(format!(
                    "{path} shares its inode with another name; detach it first"
                )))
            }
            ResyncAction::Rewrite { ufs_mtime, ufs_len } => {
                let mut opts = mount.get_sync_opts(&self.fs.conf().client, ufs_mtime, ufs_len);
                if let Some(planned) = plan.cv {
                    // Refused by the master if the inode no longer carries the
                    // snapshot this rewrite was decided against.
                    opts.expected_ufs_mtime = Some(planned.ufs_mtime);
                    opts.expected_len = Some(planned.len);
                }
                client.create_with_opts(&cv_path, opts, true).await?;
                format!("rewritten: {path} (ufs_mtime={ufs_mtime}, len={ufs_len})")
            }
            ResyncAction::Create { .. } if plan.load => return Ok(Reconciled::Load),
            ResyncAction::Create { ufs_mtime, ufs_len } => {
                let opts = mount.get_sync_opts(&self.fs.conf().client, ufs_mtime, ufs_len);
                match client.create_with_opts(&cv_path, opts, false).await {
                    Ok(_) => format!("created: {path} (ufs_mtime={ufs_mtime}, len={ufs_len})"),
                    // The entry appeared after the planner's listing. Never
                    // overwrite it here: the next resync reconciles it with the
                    // normal checks.
                    Err(FsError::FileAlreadyExists(_)) => {
                        format!("skipped, created concurrently: {path}")
                    }
                    Err(err) => return Err(err),
                }
            }
        };
        Ok(Reconciled::Done(done))
    }

    /// The terminal report is delivered by the task manager after this
    /// attempt releases its execution slot.
    fn finish(&self, outcome: TaskOutcome, progress: WorkerTaskProgress) -> TaskExecution {
        TaskExecution {
            outcome,
            remove_task: true,
            terminal_report: Some(TaskTerminalReport {
                progress,
                result: None,
                client: self.reporter.client(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_config::ClusterConf;
    use curvine_model::{
        FileStatus, MountInfo, StorageType, TransferJobInfo, TransferTaskInfo, TtlAction,
        WorkerAddress,
    };
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};

    fn refused_task(reason: &str) -> TransferTaskInfo {
        let plan = ResyncTaskPlan {
            ufs: FileStatus::default(),
            cv: None,
            refuse: Some(reason.to_string()),
            load: false,
        };
        TransferTaskInfo {
            job: TransferJobInfo {
                job_id: "resync-job".to_string(),
                source_path: "s3://bucket/a".to_string(),
                target_path: "/mnt/a".to_string(),
                block_size: 4096,
                replicas: 1,
                storage_type: StorageType::default(),
                ttl_ms: 0,
                ttl_action: TtlAction::default(),
                mount_info: MountInfo::default(),
                create_time: 0,
                overwrite: None,
            },
            task_id: "resync-task".to_string(),
            worker: WorkerAddress::default(),
            source_path: "s3://bucket/a/f".to_string(),
            target_path: "/mnt/a/f".to_string(),
            create_time: 0,
            source_read_plan_json: serde_json::to_string(&plan).unwrap(),
            source_meta: FileStatus::default(),
            transfer_report: None,
        }
    }

    #[test]
    fn a_refused_entry_fails_its_task_without_touching_metadata() {
        // No master runs here: the task must fail on the planner's reason
        // before it issues any RPC.
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
        let task = Arc::new(TaskContext::new(refused_task(
            "Curvine and UFS disagree on the file type of /mnt/a/f",
        )));
        let reporter = ProgressReporter::new(task.clone(), &fs, None, usize::MAX).unwrap();
        let factory = Arc::new(crate::common::UfsFactory::with_rt(
            &ClusterConf::default().client,
            rt.clone(),
        ));
        let executor = ResyncPlugin::new(fs, factory, 60_000, 60_000)
            .create_executor(task.clone(), reporter)
            .unwrap();

        let execution = rt
            .block_on(executor.run(TaskExecCtx::new(task.clone())))
            .unwrap();
        match execution.outcome {
            TaskOutcome::Failed { retryable, message } => {
                assert!(!retryable);
                assert!(message.contains("disagree on the file type"), "{message}");
            }
            other => panic!("expected a failed task, got {other:?}"),
        }
        let report = execution.terminal_report.expect("terminal report");
        assert_eq!(report.progress.state, WorkerTaskState::Failed);
    }

    #[test]
    fn only_an_entry_that_loads_its_data_copies_data() {
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
        let factory = Arc::new(crate::common::UfsFactory::with_rt(
            &ClusterConf::default().client,
            rt,
        ));
        let plugin = ResyncPlugin::new(fs, factory, 60_000, 60_000);
        let mut task = refused_task("unused");
        let mut copies_data = |load| {
            let plan = ResyncTaskPlan {
                ufs: FileStatus::default(),
                cv: None,
                refuse: None,
                load,
            };
            task.source_read_plan_json = serde_json::to_string(&plan).unwrap();
            plugin.copies_data(&task)
        };
        assert!(copies_data(true));
        assert!(!copies_data(false));
        task.source_read_plan_json = "not a plan".to_string();
        assert!(!plugin.copies_data(&task));
    }
}
