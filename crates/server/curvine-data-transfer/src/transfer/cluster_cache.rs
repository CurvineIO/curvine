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

use curvine_client_core::file::CurvineFileSystem;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_model::{MountInfo, TransferKind, WorkerAddress, WorkerInfo};
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::RpcRuntime;
use log::warn;
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::transfer::TransferMetrics;

#[derive(Clone, Default)]
pub struct ClusterSnapshot {
    pub version: u64,
    pub mounts: Vec<MountInfo>,
    pub workers: Vec<WorkerInfo>,
    pub updated_at: i64,
}

type RejectedWorkerKinds = HashMap<(u32, String), HashSet<TransferKind>>;

#[derive(Clone)]
pub struct ClusterMetadataCache {
    fs: CurvineFileSystem,
    /// Client used by the refresh loop. Its RPC futures run on this client's
    /// runtime, so the loop must own a client built on a runtime of its own;
    /// sharing the scheduler's runtime kept the snapshot stale while dispatch
    /// parked every worker.
    refresh_fs: CurvineFileSystem,
    snapshot: Arc<RwLock<ClusterSnapshot>>,
    rejected_worker_sessions: Arc<RwLock<HashSet<(u32, String)>>>,
    rejected_worker_kinds: Arc<RwLock<RejectedWorkerKinds>>,
    refresh_lock: Arc<Mutex<()>>,
    max_staleness: Duration,
    allow_stale_snapshot: bool,
}

impl ClusterMetadataCache {
    pub fn new(fs: CurvineFileSystem) -> Self {
        Self::with_snapshot_policy(fs, Duration::MAX, true)
    }

    pub fn with_snapshot_policy(
        fs: CurvineFileSystem,
        max_staleness: Duration,
        allow_stale_snapshot: bool,
    ) -> Self {
        let refresh_fs = fs.clone();
        Self::with_refresh_fs(fs, refresh_fs, max_staleness, allow_stale_snapshot)
    }

    /// `refresh_fs` is used only by the refresh loop; pass a client built on a
    /// dedicated runtime when the caller shares `fs` with the scheduler.
    pub fn with_refresh_fs(
        fs: CurvineFileSystem,
        refresh_fs: CurvineFileSystem,
        max_staleness: Duration,
        allow_stale_snapshot: bool,
    ) -> Self {
        Self {
            fs,
            refresh_fs,
            snapshot: Arc::new(RwLock::new(ClusterSnapshot::default())),
            rejected_worker_sessions: Arc::new(RwLock::new(HashSet::new())),
            rejected_worker_kinds: Arc::new(RwLock::new(HashMap::new())),
            refresh_lock: Arc::new(Mutex::new(())),
            max_staleness,
            allow_stale_snapshot,
        }
    }

    pub fn snapshot(&self) -> ClusterSnapshot {
        self.snapshot.read().clone()
    }

    /// Address of the worker that ran a task attempt.
    ///
    /// An exact `(worker_id, session)` match is preferred. A restarted worker
    /// keeps its numeric id but gets a new session, so the lookup falls back to
    /// the id: the id identifies the node that ran the task, and historical
    /// tasks keep their address after a restart. Only live workers are in the
    /// snapshot, so a removed worker still resolves to `None`.
    pub fn worker_address(&self, worker_id: u32, worker_session_id: &str) -> Option<WorkerAddress> {
        if worker_id == 0 {
            return None;
        }
        worker_address_in(&self.snapshot.read().workers, worker_id, worker_session_id)
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_for_test(&self, snapshot: ClusterSnapshot) {
        *self.snapshot.write() = snapshot;
    }

    /// Live worker count of *this* cache's snapshot, or `None` before the first
    /// successful refresh.
    ///
    /// The `transfer_cluster_snapshot_*` gauges are process-global, so several
    /// transfer instances in one process overwrite each other's value. This reads
    /// the snapshot this instance actually plans from, which is what a caller
    /// (e.g. the transfer worker-removal barrier in tests) needs to attribute.
    pub fn snapshot_live_workers(&self) -> Option<usize> {
        let snapshot = self.snapshot();
        (snapshot.updated_at > 0).then(|| worker_counts(&snapshot.workers).0)
    }

    #[cfg(test)]
    pub(crate) fn set_test_snapshot(&self, snapshot: ClusterSnapshot) {
        *self.snapshot.write() = snapshot;
    }

    pub fn check_ready(&self) -> FsResult<()> {
        let snapshot = self.snapshot();
        if snapshot.updated_at <= 0 {
            return Err(FsError::common(
                "Cluster metadata is unavailable; retry shortly",
            ));
        }
        self.check_snapshot_fresh(&snapshot)
    }

    pub fn remove_worker_session(&self, worker_id: u32, worker_session_id: &str) {
        self.rejected_worker_sessions
            .write()
            .insert((worker_id, worker_session_id.to_string()));
        let mut snapshot = self.snapshot.write();
        snapshot.workers.retain(|worker| {
            !(worker.worker_id() == worker_id && worker.worker_session_id == worker_session_id)
        });
    }

    pub(crate) fn reject_worker_kind(
        &self,
        worker_id: u32,
        worker_session_id: &str,
        kind: TransferKind,
    ) {
        self.rejected_worker_kinds
            .write()
            .entry((worker_id, worker_session_id.to_owned()))
            .or_default()
            .insert(kind);
    }

    pub(crate) fn exclude_rejected_kind(
        &self,
        mut workers: Vec<WorkerInfo>,
        kind: TransferKind,
    ) -> Vec<WorkerInfo> {
        let rejected = self.rejected_worker_kinds.read();
        workers.retain(|worker| {
            !rejected
                .get(&(worker.worker_id(), worker.worker_session_id.clone()))
                .is_some_and(|kinds| kinds.contains(&kind))
        });
        workers
    }

    pub async fn refresh(&self) -> FsResult<()> {
        let start = Instant::now();
        let result = self.refresh_inner().await;
        let snapshot = self.snapshot();
        let (live_workers, capable_workers) = worker_counts(&snapshot.workers);
        if let Ok(metrics) = TransferMetrics::get() {
            metrics.observe_cluster_snapshot_refresh(
                if result.is_ok() { "success" } else { "failure" },
                start.elapsed().as_micros(),
                if result.is_ok() {
                    Some(snapshot.version)
                } else {
                    None
                },
                if snapshot.updated_at > 0 {
                    Some(snapshot.updated_at)
                } else {
                    None
                },
                Some(live_workers),
                Some(capable_workers),
            );
        }
        result
    }

    async fn refresh_inner(&self) -> FsResult<()> {
        let mounts = self.refresh_fs.get_mount_table().await?;
        let fs_info = self.refresh_fs.get_filesystem_info().await?;
        let mut workers = fs_info.live_workers;
        {
            let mut rejected = self.rejected_worker_sessions.write();
            rejected.retain(|(worker_id, worker_session_id)| {
                workers.iter().any(|worker| {
                    worker.worker_id() == *worker_id
                        && worker.worker_session_id == *worker_session_id
                })
            });
            workers.retain(|worker| {
                !rejected.contains(&(worker.worker_id(), worker.worker_session_id.clone()))
            });
        }
        self.rejected_worker_kinds
            .write()
            .retain(|(id, session), _| {
                workers
                    .iter()
                    .any(|worker| worker.worker_id() == *id && worker.worker_session_id == *session)
            });
        let mut snapshot = self.snapshot.write();
        snapshot.version = snapshot.version.saturating_add(1);
        snapshot.mounts = mounts;
        snapshot.workers = workers;
        snapshot.updated_at = LocalTime::mills() as i64;
        Ok(())
    }

    /// Resolve the default Curvine target for a UFS source (or the default UFS
    /// target for a Curvine source) from the mount table. Used by the HTTP
    /// submit endpoint when the caller omits `target_path`.
    pub fn target_path_for_source(&self, kind: TransferKind, source: &Path) -> FsResult<String> {
        let mut snapshot = self.snapshot();
        if self.check_snapshot_fresh(&snapshot).is_err() || snapshot.mounts.is_empty() {
            let _guard = self.refresh_lock.lock();
            snapshot = self.snapshot();
            if self.check_snapshot_fresh(&snapshot).is_err() || snapshot.mounts.is_empty() {
                self.refresh_blocking()?;
                snapshot = self.snapshot();
            }
        }
        if self.check_snapshot_fresh(&snapshot).is_err() || snapshot.mounts.is_empty() {
            // The mount table is still unusable after refreshing (fresh
            // cluster, master starting, metadata push in flight). That is a
            // transient server-side condition, so it must not become the
            // permanent 400 an unmounted source earns; a 4xx would stop the
            // client from retrying.
            return Err(FsError::common(
                "Cluster mount snapshot is unavailable; retry shortly",
            ));
        }
        let source_text = if source.is_cv() {
            source.path()
        } else {
            source.full_path()
        };
        for mount in &snapshot.mounts {
            if let Some(target) = target_path_from_mount(kind, source_text, mount) {
                return Ok(target);
            }
        }
        // The snapshot is present and simply does not cover the source: the
        // caller chose an unmounted path, so surface it as an invalid argument
        // so the HTTP layer can return 400 instead of 500.
        Err(FsError::invalid_argument(format!(
            "No mount found for {:?} source {}",
            kind,
            source.full_path()
        )))
    }

    pub fn find_mount(
        &self,
        kind: TransferKind,
        source: &Path,
        target: &Path,
        matches: impl Fn(&MountInfo) -> bool,
    ) -> FsResult<MountInfo> {
        self.find_mount_with_version(kind, source, target, &matches)
            .map(|snapshot| snapshot.mount)
    }

    fn find_mount_with_version(
        &self,
        kind: TransferKind,
        source: &Path,
        target: &Path,
        matches: &impl Fn(&MountInfo) -> bool,
    ) -> FsResult<MountSnapshot> {
        let snapshot = self.snapshot();
        if snapshot.mounts.is_empty() {
            return Err(FsError::common("Cluster mount snapshot is unavailable"));
        }
        self.check_snapshot_fresh(&snapshot)?;
        Self::matching_mount_snapshot(&snapshot, matches).ok_or_else(|| {
            // Reached at dispatch, not submit: the job was accepted with a
            // mount the snapshot no longer carries, so the failure is
            // server-side and stays FsError::common (HTTP 500 in the submit
            // handler). Submit-time resolution of the same text is
            // invalid_argument because there the caller picked the path.
            FsError::common(format!(
                "No mount found for {:?}: {} -> {}",
                kind,
                source.full_path(),
                target.full_path()
            ))
        })
    }

    pub fn find_mount_with_refresh(
        &self,
        kind: TransferKind,
        source: &Path,
        target: &Path,
        matches: impl Fn(&MountInfo) -> bool,
    ) -> FsResult<MountSnapshot> {
        let snapshot = self.snapshot();
        if self.check_snapshot_fresh(&snapshot).is_ok() {
            if let Some(snapshot) = Self::matching_mount_snapshot(&snapshot, &matches) {
                return Ok(snapshot);
            }
        }

        let _guard = self.refresh_lock.lock();
        let snapshot = self.snapshot();
        if self.check_snapshot_fresh(&snapshot).is_ok() {
            if let Some(snapshot) = Self::matching_mount_snapshot(&snapshot, &matches) {
                return Ok(snapshot);
            }
        }

        // SubmitTransfer is synchronous and may run within a Tokio task.
        self.refresh_blocking()?;
        self.find_mount_with_version(kind, source, target, &matches)
    }

    /// Like [`Self::find_mount_with_refresh`], but always refreshes first. A
    /// job that compares its snapshot with the live mount (resync) must not
    /// start from an entry the cache kept across an unmount/mount or update.
    pub fn find_mount_refreshed(
        &self,
        kind: TransferKind,
        source: &Path,
        target: &Path,
        matches: impl Fn(&MountInfo) -> bool,
    ) -> FsResult<MountSnapshot> {
        {
            let _guard = self.refresh_lock.lock();
            // SubmitTransfer is synchronous and may run within a Tokio task.
            self.refresh_blocking()?;
        }
        self.find_mount_with_version(kind, source, target, &matches)
    }

    fn matching_mount_snapshot(
        snapshot: &ClusterSnapshot,
        matches: &impl Fn(&MountInfo) -> bool,
    ) -> Option<MountSnapshot> {
        snapshot
            .mounts
            .iter()
            .find(|mount| matches(mount))
            .cloned()
            .map(|mount| MountSnapshot {
                mount,
                version: snapshot.version,
            })
    }

    fn refresh_blocking(&self) -> FsResult<()> {
        let cache = self.clone();
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    let rt = cache.fs.clone_runtime();
                    rt.block_on(cache.refresh())
                })
                .join()
                .map_err(|_| FsError::common("Transfer cluster metadata refresh thread panicked"))?
        })
    }

    /// Blocking CV `get_status` for transfer submit/repair decisions.
    ///
    /// `TransferService::submit_transfer` is synchronous, so callers use this helper
    /// instead of awaiting `CurvineFileSystem::get_status` directly.
    pub fn get_status_blocking(&self, path: &Path) -> FsResult<curvine_model::FileStatus> {
        let fs = self.fs.clone();
        let path = path.clone();
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    let rt = fs.clone_runtime();
                    rt.block_on(fs.get_status(&path))
                })
                .join()
                .map_err(|_| FsError::common("Transfer get_status thread panicked"))?
        })
    }

    pub fn live_workers(&self) -> FsResult<Vec<WorkerInfo>> {
        let snapshot = self.snapshot();
        self.check_snapshot_fresh(&snapshot)?;
        let (live_count, capable_count) = worker_counts(&snapshot.workers);
        if let Ok(metrics) = TransferMetrics::get() {
            metrics.set_cluster_snapshot(
                Some(snapshot.version),
                if snapshot.updated_at > 0 {
                    Some(snapshot.updated_at)
                } else {
                    None
                },
                Some(live_count),
                Some(capable_count),
            );
        }
        let workers: Vec<_> = snapshot
            .workers
            .into_iter()
            .filter(|worker| {
                worker.is_live()
                    && !worker.worker_session_id.is_empty()
                    && worker.transfer_capabilities.supports_transfer()
            })
            .collect();
        if workers.is_empty() {
            return Err(FsError::common(
                "No live worker with required transfer capabilities is available",
            ));
        }
        Ok(workers)
    }

    /// Return live workers that can execute the requested transfer kind.
    ///
    /// Legacy workers are represented with Load/Export by `ProtoUtils` when they
    /// advertise transfer submission but omit the task-type field.
    pub fn live_workers_for_task(&self, task_type: TransferKind) -> FsResult<Vec<WorkerInfo>> {
        let snapshot = self.snapshot();
        self.check_snapshot_fresh(&snapshot)?;
        let workers: Vec<_> = snapshot
            .workers
            .into_iter()
            .filter(|worker| {
                worker.is_live()
                    && !worker.worker_session_id.is_empty()
                    && worker.transfer_capabilities.supports_transfer()
                    && worker_supports_task(worker, task_type)
            })
            .collect();
        let workers = self.exclude_rejected_kind(workers, task_type);
        if workers.is_empty() {
            return Err(missing_task_capability(task_type));
        }
        Ok(workers)
    }

    fn check_snapshot_fresh(&self, snapshot: &ClusterSnapshot) -> FsResult<()> {
        if self.allow_stale_snapshot {
            return Ok(());
        }
        let updated_at = snapshot.updated_at;
        if updated_at <= 0 {
            return Err(FsError::common(
                "Transfer cluster metadata is unavailable; retry shortly",
            ));
        }
        let max_staleness_ms = self.max_staleness.as_millis().min(i64::MAX as u128) as i64;
        let staleness_ms = (LocalTime::mills() as i64).saturating_sub(updated_at);
        if staleness_ms > max_staleness_ms {
            return Err(FsError::common(
                "Cluster metadata snapshot is stale; retry shortly",
            ));
        }
        Ok(())
    }

    pub fn start_refresh_loop(self, interval: Duration, stop: Arc<AtomicBool>) {
        let rt = self.refresh_fs.clone_runtime();
        rt.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                if let Err(err) = self.refresh().await {
                    warn!("refresh transfer cluster metadata failed: {}", err);
                }
                if wait_or_stopped(interval, &stop).await {
                    break;
                }
            }
        });
    }
}

fn worker_supports_task(worker: &WorkerInfo, task_type: TransferKind) -> bool {
    worker.transfer_capabilities.task_types.contains(&task_type)
}

fn worker_address_in(
    workers: &[WorkerInfo],
    worker_id: u32,
    worker_session_id: &str,
) -> Option<WorkerAddress> {
    let exact = workers.iter().find(|worker| {
        !worker_session_id.is_empty()
            && worker.worker_id() == worker_id
            && worker.worker_session_id == worker_session_id
    });
    exact
        .or_else(|| {
            workers
                .iter()
                .find(|worker| worker.worker_id() == worker_id)
        })
        .map(|worker| worker.address.clone())
}

fn missing_task_capability(task_type: TransferKind) -> FsError {
    FsError::common(format!(
        "No live worker supports transfer task type {}",
        task_type.as_str(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{TransferKind, TransferWorkerCapabilities, WorkerAddress};

    fn worker(task_types: Vec<TransferKind>) -> WorkerInfo {
        let mut worker = WorkerInfo::new(WorkerAddress::default(), 1);
        worker.transfer_capabilities = TransferWorkerCapabilities {
            task_submit: true,
            report_target: true,
            query_task: true,
            attempt_safe_output: true,
            source_read_plan: true,
            task_result: true,
            task_types,
        };
        worker
    }

    #[test]
    fn task_not_dispatched_to_incapable_worker() {
        let workers = [worker(vec![TransferKind::Load])];
        assert!(workers
            .iter()
            .all(|worker| !worker_supports_task(worker, TransferKind::Export)));
        assert!(workers
            .iter()
            .any(|worker| worker_supports_task(worker, TransferKind::Load)));
    }

    #[test]
    fn pending_message_names_missing_capability() {
        assert!(missing_task_capability(TransferKind::Export)
            .to_string()
            .contains("export"));
    }

    #[test]
    fn source_mount_resolves_a_default_target_path() {
        let mount = MountInfo {
            ufs_path: "s3://bucket/dir".to_string(),
            cv_path: "/data/dir".to_string(),
            ..Default::default()
        };
        assert_eq!(
            target_path_from_mount(TransferKind::Load, "s3://bucket/dir/sub/a.parquet", &mount)
                .as_deref(),
            Some("/data/dir/sub/a.parquet")
        );
        assert_eq!(
            target_path_from_mount(TransferKind::Load, "s3://bucket/other/a", &mount),
            None
        );
    }

    #[test]
    fn legacy_worker_still_receives_load() {
        let legacy = worker(vec![TransferKind::Load, TransferKind::Export]);
        assert!(worker_supports_task(&legacy, TransferKind::Load));
    }

    #[test]
    fn worker_address_requires_the_matching_session() {
        let mut first = worker(vec![TransferKind::Load]);
        first.address.worker_id = 7;
        first.address.hostname = "host-a".to_string();
        first.address.ip_addr = "192.0.2.7".to_string();
        first.address.rpc_port = 8995;
        first.worker_session_id = "session-a".to_string();
        let mut second = first.clone();
        second.worker_session_id = "session-b".to_string();

        let workers = [first, second];
        let address = worker_address_in(&workers, 7, "session-a").unwrap();
        assert_eq!(address.worker_id, 7);
        assert_eq!(address.ip_addr, "192.0.2.7");
        assert_eq!(address.rpc_port, 8995);
        // A restarted worker keeps the id with a new session; historical tasks
        // still resolve to the node, while an unknown id resolves to nothing.
        assert_eq!(
            worker_address_in(&workers, 7, "session-old")
                .unwrap()
                .ip_addr,
            "192.0.2.7"
        );
        assert_eq!(
            worker_address_in(&workers, 7, "").unwrap().ip_addr,
            "192.0.2.7"
        );
        assert!(worker_address_in(&workers, 8, "session-a").is_none());
    }
}

fn target_path_from_mount(kind: TransferKind, source: &str, mount: &MountInfo) -> Option<String> {
    // A view shares the source's objects (its ufs_path is the resolved source
    // subdirectory); preferring it would produce a view target and a different
    // transfer job key.
    if mount.bind_of.is_some() {
        return None;
    }
    let (from, to) = match kind {
        TransferKind::Load | TransferKind::Resync => (&mount.ufs_path, &mount.cv_path),
        TransferKind::Export => (&mount.cv_path, &mount.ufs_path),
    };
    if !Path::has_prefix(source, from) {
        return None;
    }
    let suffix = source
        .strip_prefix(from)
        .unwrap_or_default()
        .trim_start_matches('/');
    let target = to.trim_end_matches('/');
    Some(if suffix.is_empty() {
        target.to_string()
    } else {
        format!("{target}/{suffix}")
    })
}

fn worker_counts(workers: &[WorkerInfo]) -> (usize, usize) {
    let live = workers.iter().filter(|worker| worker.is_live()).count();
    let capable = workers
        .iter()
        .filter(|worker| worker.is_live() && worker.transfer_capabilities.supports_transfer())
        .count();
    (live, capable)
}

async fn wait_or_stopped(interval: Duration, stop: &AtomicBool) -> bool {
    let deadline = Instant::now() + interval;
    while !stop.load(Ordering::Relaxed) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return false;
        }
        tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
    }
    true
}

#[derive(Clone)]
pub struct MountSnapshot {
    pub mount: MountInfo,
    pub version: u64,
}
