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

//! Server-side `cv mount resync`, started from the master web API.
//!
//! The CLI does the same walk from the caller's host, which is the right place
//! when only that host can reach the UFS (a `role` mount, or an identity that
//! only exists cluster-side). This copy exists so a caller that cannot reach
//! the UFS — ClusterBoard, a scheduled job — can still reconcile one mount.
//!
//! The decision logic (`plan_resync`) and the subpath mapping
//! (`resync_ufs_start`) are shared with the CLI so both entry points rewrite
//! exactly the same files.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use log::{info, warn};

use curvine_config::ClientConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path as UfsPath};
use curvine_model::{
    plan_resync, resync_ufs_start, FileStatus, ListOptions, MountInfo, OpenFlags, ResyncAction,
};
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_unified_fs::UfsFileSystem;
use futures::StreamExt;

use crate::master::fs::MasterFilesystem;
use crate::master::mount::MountManager;

/// Finished jobs kept for `GET /api/mounts/resync`. A resync is a one-shot
/// operation: after this many the oldest result is dropped, not persisted.
const MAX_RETAINED_JOBS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResyncState {
    Running,
    Completed,
    Failed,
}

/// Counters of one resync. `rewritten` covers inodes that existed in Curvine
/// with a different UFS snapshot; `created` covers paths that only existed in
/// the UFS.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct ResyncStats {
    pub scanned: u64,
    pub skipped_unchanged: u64,
    pub skipped_unflushed: u64,
    pub skipped_writing: u64,
    pub rewritten: u64,
    pub created: u64,
    pub skipped_existing: u64,
    pub conflicts: u64,
    pub failed: u64,
}

/// The JSON shape of one resync job, both in the start response and in the
/// status endpoint.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ResyncJobView {
    pub id: String,
    pub cv_path: String,
    /// The UFS directory this job walks: the mount root, or the requested
    /// subpath.
    pub ufs_path: String,
    pub mount_id: u32,
    pub dry_run: bool,
    pub state: ResyncState,
    #[serde(flatten)]
    pub stats: ResyncStats,
    pub error: Option<String>,
    pub started_ms: i64,
    pub finished_ms: Option<i64>,
}

#[derive(Default)]
struct Jobs {
    order: VecDeque<String>,
    map: HashMap<String, Arc<Mutex<ResyncJobView>>>,
}

/// Leader-local registry of resync jobs. A job dies with the process and is
/// not resumed on failover; the caller re-triggers it.
pub struct ResyncManager {
    rt: Arc<Runtime>,
    client_conf: ClientConf,
    seq: AtomicU64,
    jobs: Mutex<Jobs>,
}

impl ResyncManager {
    pub fn new(rt: Arc<Runtime>, client_conf: ClientConf) -> Self {
        Self {
            rt,
            client_conf,
            seq: AtomicU64::new(0),
            jobs: Mutex::new(Jobs::default()),
        }
    }

    /// Validates the request, registers a job and starts the walk in the
    /// background. Returns the 202 body; the walk's result is visible through
    /// [`Self::status`].
    pub fn start(
        &self,
        fs: &MasterFilesystem,
        mount_manager: &Arc<MountManager>,
        path: &str,
        dry_run: bool,
    ) -> Result<ResyncJobView, (StatusCode, String)> {
        if let Err(err) = fs.master_monitor.check_serving() {
            return Err((StatusCode::SERVICE_UNAVAILABLE, err.to_string()));
        }
        let raw = crate::master::mount_http::normalize_cv_path(path)
            .map_err(|message| (StatusCode::BAD_REQUEST, message))?;
        let cv_path =
            UfsPath::from_str(&raw).map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;
        if cv_path.path() == "/" {
            return Err((StatusCode::BAD_REQUEST, "refusing to resync /".to_string()));
        }

        let mount = mount_manager
            .get_mount_info(&cv_path)
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    format!("no mount covers Curvine path {raw}"),
                )
            })?;
        if !mount.is_fs_mode() {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "resync is only allowed for fs_mode mounts: {} is {}",
                    mount.cv_path,
                    if mount.is_cache_mode() {
                        "cache_mode"
                    } else {
                        "not fs_mode"
                    }
                ),
            ));
        }
        let ufs_start = resync_ufs_start(&mount, &cv_path)
            .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;

        // The sequence restarts with the process and status reads follow the
        // leader, so the wall clock keeps ids distinct across restarts and
        // failovers.
        let id = format!(
            "resync-{}-{}",
            LocalTime::mills(),
            self.seq.fetch_add(1, Ordering::Relaxed) + 1
        );
        let view = ResyncJobView {
            id: id.clone(),
            cv_path: cv_path.path().to_string(),
            ufs_path: ufs_start.full_path().to_string(),
            mount_id: mount.mount_id,
            dry_run,
            state: ResyncState::Running,
            stats: ResyncStats::default(),
            error: None,
            started_ms: LocalTime::mills() as i64,
            finished_ms: None,
        };

        let job = Arc::new(Mutex::new(view.clone()));
        {
            let mut jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(running_id) = jobs.map.iter().find_map(|(running_id, job)| {
                let job = job.lock().unwrap_or_else(|e| e.into_inner());
                (job.state == ResyncState::Running && job.mount_id == mount.mount_id)
                    .then(|| running_id.clone())
            }) {
                return Err((
                    StatusCode::CONFLICT,
                    format!(
                        "a resync of mount {} is already running ({})",
                        mount.cv_path, running_id
                    ),
                ));
            }
            jobs.map.insert(id.clone(), job.clone());
            jobs.order.push_back(id.clone());
            // Drop the oldest *finished* job first: a running one has to stay
            // visible (and keep blocking a second resync of its mount).
            while jobs.order.len() > MAX_RETAINED_JOBS {
                let Some(position) = jobs.order.iter().position(|id| {
                    jobs.map.get(id).is_none_or(|job| {
                        job.lock().unwrap_or_else(|e| e.into_inner()).state != ResyncState::Running
                    })
                }) else {
                    break;
                };
                if let Some(oldest) = jobs.order.remove(position) {
                    jobs.map.remove(&oldest);
                }
            }
        }

        info!(
            "mount resync {} started: {} -> {} (dry_run={})",
            id, view.cv_path, view.ufs_path, dry_run
        );
        let fs = fs.clone();
        let mount_manager = mount_manager.clone();
        let start = ufs_start;
        let client_conf = self.client_conf.clone();
        self.rt.spawn(async move {
            let result = run_resync(
                &fs,
                &mount_manager,
                &mount,
                &start,
                &client_conf,
                dry_run,
                |stats| {
                    if let Ok(mut job) = job.lock() {
                        job.stats = *stats;
                    }
                },
            )
            .await;
            let mut job = job.lock().unwrap_or_else(|e| e.into_inner());
            job.finished_ms = Some(LocalTime::mills() as i64);
            match result {
                Ok(stats) => {
                    // The per-file callback stops after the last file; a
                    // directory-level failure (or a file that was the only
                    // entry) must still be published.
                    job.stats = stats;
                    job.state = ResyncState::Completed;
                    info!("mount resync {} completed: {:?}", id, job.stats);
                }
                Err(err) => {
                    job.state = ResyncState::Failed;
                    job.error = Some(err.to_string());
                    warn!("mount resync {} failed: {}", id, err);
                }
            }
        });

        Ok(view)
    }

    pub fn status(&self, id: &str) -> Option<ResyncJobView> {
        let jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map
            .get(id)
            .map(|job| job.lock().unwrap_or_else(|e| e.into_inner()).clone())
    }

    pub fn list(&self) -> Vec<ResyncJobView> {
        let jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.order
            .iter()
            .rev()
            .filter_map(|id| jobs.map.get(id))
            .map(|job| job.lock().unwrap_or_else(|e| e.into_inner()).clone())
            .collect()
    }
}

/// Walks the UFS subtree rooted at `start` and reconciles Curvine metadata.
///
/// `start` must name an existing UFS directory or file. A path that only looks
/// like a prefix is refused: object stores answer an empty listing for any
/// prefix, and materializing it as a Curvine directory would create a
/// directory that shadows a real object (or a typo) and write a marker to the
/// UFS on replay.
///
/// Directories are created as they are found so a nested subtree can be
/// resynced before its parent exists in Curvine. Everything else follows
/// [`plan_resync`]; a per-file failure is counted and the walk continues, so
/// one bad object does not block the rest.
pub async fn run_resync(
    fs: &MasterFilesystem,
    mount_manager: &MountManager,
    mount: &MountInfo,
    start: &UfsPath,
    client_conf: &ClientConf,
    dry_run: bool,
    mut progress: impl FnMut(&ResyncStats),
) -> CommonResult<ResyncStats> {
    let ufs_root = UfsPath::from_str(&mount.ufs_path)?;
    let ufs = UfsFileSystem::new(&ufs_root, mount.properties.clone(), mount.provider)?;

    let mut stats = ResyncStats::default();
    let start_status = match ufs.get_status(start).await {
        Ok(status) => Some(status),
        Err(FsError::FileNotFound(_)) => None,
        Err(err) => return Err(err.into()),
    };

    if let Some(status) = start_status.as_ref() {
        if status.is_dir {
            // Object stores can hold both `name` (an object) and `name/`
            // (a prefix). `stat` prefers the directory for extensionless
            // names, so check for the exact object before walking a directory
            // over it. The mount root is exempt: its parent prefix belongs to
            // the bucket, which a mount-scoped credential may not list.
            let at_mount_root = start.full_path().trim_end_matches('/')
                == ufs_root.full_path().trim_end_matches('/');
            if !at_mount_root && ufs_has_exact_object(&ufs, start).await? {
                return err_box!(
                    "ambiguous UFS path {}: an object and a directory prefix both exist; \
                     resync the directory explicitly or remove one of them",
                    start.full_path()
                );
            }
        } else {
            // An object that also has children under `name/` is ambiguous:
            // treating it as a directory would shadow the object, and
            // treating it as a file would ignore the subtree.
            if ufs_prefix_has_children(&ufs, start, true).await? {
                return err_box!(
                    "ambiguous UFS path {}: an object and a directory prefix both exist; \
                     resync the directory explicitly or remove one of them",
                    start.full_path()
                );
            }
            // The request names one object, not a directory: reconcile it
            // directly and never create a directory over it.
            stats.scanned = 1;
            let cv_path = mount.get_cv_path(start)?;
            mount_still_current(mount_manager, mount, &cv_path)?;
            let cv_status = match fs.file_status(cv_path.clone_uri()) {
                Ok(status) => Some(status),
                Err(FsError::FileNotFound(_)) => None,
                Err(err) => return Err(err.into()),
            };
            reconcile_file(
                fs,
                mount_manager,
                mount,
                &cv_path,
                status,
                cv_status.as_ref(),
                dry_run,
                client_conf,
                &mut stats,
            )?;
            progress(&stats);
            return Ok(stats);
        }
    } else if !ufs_prefix_has_children(&ufs, start, false).await? {
        return err_box!(
            "no UFS object or directory at {}; refusing to create an empty directory",
            start.full_path()
        );
    }

    let mut queue = VecDeque::from([start.clone()]);

    while let Some(ufs_dir) = queue.pop_front() {
        // A demoted master must stop mutating metadata; the caller re-triggers
        // the walk on the new leader.
        fs.master_monitor.check_serving()?;
        let cv_dir = mount.get_cv_path(&ufs_dir)?;
        // The mount can be removed while the walk runs; the cloned MountInfo
        // would otherwise keep writing into a namespace that is no longer a
        // mount.
        mount_still_current(mount_manager, mount, &cv_dir)?;

        let ufs_entries = match ufs.list_status(&ufs_dir).await {
            Ok(entries) => entries,
            Err(err) => {
                stats.failed += 1;
                warn!(
                    "mount resync: cannot list {}, skipping it: {}",
                    ufs_dir.full_path(),
                    err
                );
                progress(&stats);
                continue;
            }
        };

        if !dry_run {
            if let Err(err) = fs.mkdir(cv_dir.clone_uri(), true) {
                warn!(
                    "mount resync: cannot create {}: {}",
                    cv_dir.full_path(),
                    err
                );
                stats.failed += 1;
                progress(&stats);
                continue;
            }
        } else if let Ok(status) = fs.file_status(cv_dir.clone_uri()) {
            // Dry run must predict the mkdir failure instead of counting the
            // children of a path that is a file in Curvine.
            if !status.is_dir {
                stats.conflicts += 1;
                progress(&stats);
                continue;
            }
        }

        let cv_entries = match fs.list_options_literal(cv_dir.clone_uri(), ListOptions::default()) {
            Ok(page) => page.statuses,
            Err(FsError::FileNotFound(_)) => Vec::new(),
            Err(err) => return Err(err.into()),
        };
        let mut cv_map: HashMap<String, FileStatus> = HashMap::with_capacity(cv_entries.len());
        for entry in cv_entries {
            cv_map.insert(entry.path.clone(), entry);
        }

        // A listing can return `name` (an object) and `name/` (a prefix) with
        // the same path. Importing both would shadow one of them; leave the
        // ambiguous path and its subtree untouched and report it.
        let dir_paths: std::collections::HashSet<&str> = ufs_entries
            .iter()
            .filter(|entry| entry.is_dir)
            .map(|entry| entry.path.as_str())
            .collect();
        let file_paths: std::collections::HashSet<&str> = ufs_entries
            .iter()
            .filter(|entry| !entry.is_dir)
            .map(|entry| entry.path.as_str())
            .collect();
        let mut ambiguous_reported: std::collections::HashSet<String> =
            std::collections::HashSet::new();

        for ufs_entry in &ufs_entries {
            let ufs_path = UfsPath::from_str(&ufs_entry.path)?;
            let both_object_and_dir =
                !ufs_entry.is_dir && dir_paths.contains(ufs_entry.path.as_str());
            if both_object_and_dir {
                if ambiguous_reported.insert(ufs_entry.path.clone()) {
                    stats.conflicts += 1;
                    warn!(
                        "mount resync: {} is both an object and a directory prefix; skipping it",
                        ufs_entry.path
                    );
                    progress(&stats);
                }
                continue;
            }
            if ufs_entry.is_dir {
                if file_paths.contains(ufs_entry.path.as_str()) {
                    // Already counted when the file entry was visited; do not
                    // descend into a path we refused to import. Hash lookup,
                    // not a rescan of the listing.
                    continue;
                }
                queue.push_back(ufs_path);
                continue;
            }

            // A mount change must abort the walk, not count one file and
            // continue.
            mount_still_current(mount_manager, mount, &cv_dir)?;

            if stats.scanned.is_multiple_of(256) {
                // A flat prefix can hold a million keys; the loop must yield
                // between listings or it monopolises the shared master
                // runtime with metadata writes. The mount can also disappear
                // mid-directory, so re-check it on the same cadence.
                tokio::task::yield_now().await;
                mount_still_current(mount_manager, mount, &cv_dir)?;
            }
            stats.scanned += 1;
            let cv_path = mount.get_cv_path(&ufs_path)?;
            let cv_key = cv_path.full_path().to_string();
            if let Err(err) = reconcile_file(
                fs,
                mount_manager,
                mount,
                &cv_path,
                ufs_entry,
                cv_map.get(&cv_key),
                dry_run,
                client_conf,
                &mut stats,
            ) {
                stats.failed += 1;
                warn!(
                    "mount resync: cannot reconcile {}: {}",
                    cv_path.full_path(),
                    err
                );
                if !fs.master_monitor.is_serving() {
                    return err_box!("leadership lost during resync");
                }
            }
            progress(&stats);
        }
    }

    Ok(stats)
}

/// Fails when `cv_dir` no longer resolves to the mount (and configuration)
/// this walk started on. An update keeps the mount id but may replace the UFS
/// endpoint or credentials, so compare the whole record.
fn mount_still_current(
    mount_manager: &MountManager,
    mount: &MountInfo,
    cv_dir: &UfsPath,
) -> CommonResult<()> {
    match mount_manager.get_mount_info(cv_dir) {
        Ok(Some(current)) if current == *mount => Ok(()),
        Ok(Some(_)) => err_box!("mount {} changed during resync; re-run it", mount.cv_path),
        Ok(None) => err_box!("mount {} disappeared during resync", mount.cv_path),
        Err(err) => Err(err.into()),
    }
}

/// Whether the parent listing has an object at exactly `path` (not a
/// directory entry). Used for the extensionless `name` + `name/` ambiguity,
/// which `stat` resolves in favour of the directory.
async fn ufs_has_exact_object(ufs: &UfsFileSystem, path: &UfsPath) -> CommonResult<bool> {
    let parent = match path.parent() {
        Ok(Some(parent)) => parent,
        _ => return Ok(false),
    };
    let mut stream = match ufs.list_stream(&parent, ListOptions::default()).await {
        Ok(stream) => stream,
        Err(_) => {
            return Ok(ufs
                .list_status(&parent)
                .await?
                .into_iter()
                .any(|entry| !entry.is_dir && entry.path == path.full_path()));
        }
    };
    while let Some(entry) = stream.next().await {
        let entry = entry?;
        if !entry.is_dir && entry.path == path.full_path() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether an object-store prefix that is not a `stat`-able directory has any
/// child. Used to tell a directory from a typo on backends without directory
/// objects, and to recognise a slashless directory marker (`known_file`).
async fn ufs_prefix_has_children(
    ufs: &UfsFileSystem,
    path: &UfsPath,
    known_file: bool,
) -> CommonResult<bool> {
    match ufs.list_stream(path, ListOptions::default()).await {
        Ok(mut stream) => match stream.next().await {
            Some(Ok(_)) => Ok(true),
            Some(Err(err)) => Err(err.into()),
            None => Ok(false),
        },
        // Listing a real file is an error on some backends; that is not a
        // directory with children. OSS-HDFS has no list_stream at all, and the
        // walk itself would pay the same scan.
        Err(_) if known_file => Ok(false),
        Err(_) => Ok(!ufs.list_status(path).await?.is_empty()),
    }
}

#[allow(clippy::too_many_arguments)]
fn reconcile_file(
    fs: &MasterFilesystem,
    mount_manager: &MountManager,
    mount: &MountInfo,
    cv_path: &UfsPath,
    ufs_status: &FileStatus,
    cv_status: Option<&FileStatus>,
    dry_run: bool,
    client_conf: &ClientConf,
    stats: &mut ResyncStats,
) -> CommonResult<()> {
    match plan_resync(cv_status, ufs_status) {
        ResyncAction::SkipUnchanged => stats.skipped_unchanged += 1,
        ResyncAction::SkipUnflushed => stats.skipped_unflushed += 1,
        ResyncAction::SkipWriting => stats.skipped_writing += 1,
        ResyncAction::Conflict => {
            stats.conflicts += 1;
            warn!(
                "mount resync: Curvine and UFS disagree on the file type: {}",
                cv_path.full_path()
            );
        }
        ResyncAction::Multilink => {
            stats.conflicts += 1;
            warn!(
                "mount resync: {} shares its inode with another name; detach it first",
                cv_path.full_path()
            );
        }
        ResyncAction::Rewrite { ufs_mtime, ufs_len } => {
            if dry_run {
                stats.rewritten += 1;
                return Ok(());
            }
            // The listing can be minutes old: the mount must still own the
            // path, and the inode must still carry the snapshot we planned
            // against (checked again under the fs_dir lock).
            mount_still_current(mount_manager, mount, cv_path)?;
            let expect = cv_status.map(|cv| (cv.storage_policy.ufs_mtime, cv.len));
            reimport_inode(
                fs,
                mount,
                cv_path,
                ufs_mtime,
                ufs_len,
                client_conf,
                true,
                expect,
            )?;
            stats.rewritten += 1;
        }
        ResyncAction::Create { ufs_mtime, ufs_len } => {
            if dry_run {
                stats.created += 1;
                return Ok(());
            }
            mount_still_current(mount_manager, mount, cv_path)?;
            match reimport_inode(
                fs,
                mount,
                cv_path,
                ufs_mtime,
                ufs_len,
                client_conf,
                false,
                None,
            ) {
                Ok(()) => stats.created += 1,
                // The inode appeared after the listing (or the listing
                // unfolded a glob). Never overwrite it here: the next pass
                // reconciles it with the normal checks.
                Err(FsError::FileAlreadyExists(_)) => stats.skipped_existing += 1,
                Err(err) => return Err(err.into()),
            }
        }
    }
    Ok(())
}

/// Replaces (or creates) the Curvine inode with UFS-only metadata for the
/// object at `path`.
///
/// `create_with_opts(..., overwrite)` drops the stale blocks (releasing them
/// from workers) and `sync_ufs_meta` records the UFS snapshot without starting
/// a writer, so this is one journal entry and never replays against the UFS.
#[allow(clippy::too_many_arguments)]
fn reimport_inode(
    fs: &MasterFilesystem,
    mount: &MountInfo,
    path: &UfsPath,
    ufs_mtime: i64,
    ufs_len: i64,
    client_conf: &ClientConf,
    overwrite: bool,
    expect: Option<(i64, i64)>,
) -> curvine_error::FsResult<()> {
    let mut opts = mount.get_sync_opts(client_conf, ufs_mtime, ufs_len);
    if let Some((expected_mtime, expected_len)) = expect {
        opts.expected_ufs_mtime = Some(expected_mtime);
        opts.expected_len = Some(expected_len);
    }
    fs.create_with_opts(
        path.clone_uri(),
        opts,
        OpenFlags::new_create().set_overwrite(overwrite),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::journal::JournalSystem;
    use curvine_config::ClusterConf;
    use curvine_model::{TtlAction, WriteType};
    use curvine_runtime::common::Utils;

    fn test_fs(name: &str) -> MasterFilesystem {
        crate::master::Master::init_test_metrics();
        let mut conf = ClusterConf::format();
        conf.testing = true;
        conf.journal.enable = false;
        conf.master.meta_dir = Utils::test_sub_dir(format!(
            "master-resync-test/meta-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        conf.journal.journal_dir = Utils::test_sub_dir(format!(
            "master-resync-test/journal-{}-{}",
            name,
            Utils::rand_str(6)
        ));
        JournalSystem::fs_only_for_test(&conf).unwrap()
    }

    fn local_mount(root: &std::path::Path, cv_path: &str) -> MountInfo {
        MountInfo {
            cv_path: cv_path.to_string(),
            ufs_path: format!("file://{}", root.display()),
            mount_id: 1,
            // A real fs_mode mount is created with Free, which is what lets
            // `free` release the stale Curvine copy during a rewrite.
            ttl_action: TtlAction::Free,
            write_type: WriteType::FsMode,
            ..Default::default()
        }
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        let root =
            std::env::temp_dir().join(format!("curvine-resync-{}-{}", name, Utils::rand_str(8)));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn ufs_mtime(path: &std::path::Path) -> i64 {
        let meta = std::fs::metadata(path).unwrap();
        curvine_runtime::common::LocalTime::system_time_millis(meta.modified().unwrap())
    }

    #[tokio::test]
    async fn resync_rewrites_a_changed_object_without_touching_ufs() {
        let fs = test_fs("rewrite");
        let root = temp_root("rewrite");
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        std::fs::write(root.join("sub").join("b.txt"), "b1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        let start = UfsPath::from_str(&mount.ufs_path).unwrap();

        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.created, 2, "both files need metadata");
        let a = fs.file_status("/mnt/a.txt").unwrap();
        assert!(a.storage_policy.ufs_only());
        assert_eq!(a.len, 2);
        assert_eq!(a.storage_policy.ufs_mtime, ufs_mtime(&root.join("a.txt")));

        // Replace the object out of band. Filesystem mtimes have millisecond
        // resolution in the adapter, so the change has to be visible.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(root.join("a.txt"), "a2-longer").unwrap();

        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.rewritten, 1);
        assert_eq!(stats.skipped_unchanged, 1);
        let a = fs.file_status("/mnt/a.txt").unwrap();
        assert!(
            a.storage_policy.ufs_only(),
            "the rewrite must stay UFS-only"
        );
        assert_eq!(a.len, 9);
        assert_eq!(a.storage_policy.ufs_mtime, ufs_mtime(&root.join("a.txt")));
        // The resync must not delete the object it is following.
        assert_eq!(
            std::fs::read_to_string(root.join("a.txt")).unwrap(),
            "a2-longer"
        );
    }

    #[tokio::test]
    async fn resync_of_a_subpath_only_walks_that_subtree() {
        let fs = test_fs("subpath");
        let root = temp_root("subpath");
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("c.txt"), "c1").unwrap();
        std::fs::write(root.join("sub").join("b.txt"), "b1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();

        let requested = UfsPath::from_str("/mnt/sub").unwrap();
        let start = resync_ufs_start(&mount, &requested).unwrap();
        assert_eq!(start.full_path(), format!("{}/sub", mount.ufs_path));

        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.created, 1);
        assert!(fs.file_status("/mnt/sub/b.txt").is_ok());
        assert!(
            matches!(fs.file_status("/mnt/c.txt"), Err(FsError::FileNotFound(_))),
            "a subpath resync must not create metadata outside its subtree"
        );
    }

    #[tokio::test]
    async fn http_start_returns_a_job_that_finishes_in_the_background() {
        let fs = test_fs("http-start");
        let root = temp_root("http-start");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();

        let conf = ClusterConf::format();
        let manager = ResyncManager::new(
            Arc::new(Runtime::new("resync-http-test", 1, 1)),
            conf.client.clone(),
        );
        let response = crate::master::mount_http::mount_resync(
            &manager,
            &fs,
            &mount_manager,
            crate::master::mount_http::ResyncBody {
                path: "/mnt".to_string(),
                dry_run: false,
            },
        )
        .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let jobs = manager.list();
            assert_eq!(jobs.len(), 1);
            if jobs[0].state != ResyncState::Running {
                assert_eq!(jobs[0].state, ResyncState::Completed, "{:?}", jobs[0].error);
                assert_eq!(jobs[0].stats.created, 1);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "resync job did not finish: {:?}",
                jobs[0]
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(fs.file_status("/mnt/a.txt").is_ok());
    }

    #[tokio::test]
    async fn resync_of_a_file_path_reconciles_only_that_object() {
        let fs = test_fs("file-start");
        let root = temp_root("file-start");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        std::fs::write(root.join("b.txt"), "b1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let conf = ClusterConf::format();
        let requested = UfsPath::from_str("/mnt/a.txt").unwrap();
        let start = resync_ufs_start(&mount, &requested).unwrap();

        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!((stats.scanned, stats.created), (1, 1));
        let a = fs.file_status("/mnt/a.txt").unwrap();
        assert!(!a.is_dir);
        assert!(a.storage_policy.ufs_only());
        // The sibling was not walked, and no directory was created over the
        // file path.
        assert!(matches!(
            fs.file_status("/mnt/b.txt"),
            Err(FsError::FileNotFound(_))
        ));
    }

    #[tokio::test]
    async fn resync_refuses_a_prefix_that_does_not_exist() {
        let fs = test_fs("missing-start");
        let root = temp_root("missing-start");
        let mount = local_mount(&root, "/mnt");
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let conf = ClusterConf::format();
        let requested = UfsPath::from_str("/mnt/missing").unwrap();
        let start = resync_ufs_start(&mount, &requested).unwrap();

        assert!(run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .is_err());
        assert!(matches!(
            fs.file_status("/mnt/missing"),
            Err(FsError::FileNotFound(_))
        ));
    }

    #[test]
    fn resync_overwrite_refuses_an_inode_with_a_live_writer() {
        let fs = test_fs("writer-guard");
        let root = temp_root("writer-guard");
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        // A normal create leaves the inode open for writing.
        let opts = mount.get_create_opts(&conf.client);
        fs.create_with_opts("/mnt/a.txt", opts, OpenFlags::new_create())
            .unwrap();

        let sync = mount.get_sync_opts(&conf.client, 10, 3);
        let err = fs
            .create_with_opts(
                "/mnt/a.txt",
                sync,
                OpenFlags::new_create().set_overwrite(true),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("refusing a resync overwrite"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn resync_lists_a_glob_named_directory_literally() {
        let fs = test_fs("glob-name");
        let root = temp_root("glob-name");
        std::fs::create_dir(root.join("run[1]")).unwrap();
        std::fs::write(root.join("run[1]").join("f.txt"), "one").unwrap();
        let mount = local_mount(&root, "/mnt");
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let conf = ClusterConf::format();
        let start = UfsPath::from_str(&mount.ufs_path).unwrap();

        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.created, 1);
        assert!(fs.file_status("/mnt/run[1]/f.txt").is_ok());

        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(root.join("run[1]").join("f.txt"), "two-longer").unwrap();
        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            false,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.rewritten, 1, "{stats:?}");
        assert_eq!(stats.skipped_existing, 0);
    }

    #[test]
    fn resync_overwrite_refuses_a_multiply_linked_inode() {
        let fs = test_fs("multilink-guard");
        let root = temp_root("multilink-guard");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        // Import it as UFS-only metadata, then hard-link it.
        let sync = mount.get_sync_opts(&conf.client, 10, 2);
        fs.create_with_opts("/mnt/a.txt", sync, OpenFlags::new_create())
            .unwrap();
        fs.link("/mnt/a.txt", "/mnt/b.txt").unwrap();

        let status = fs.file_status("/mnt/a.txt").unwrap();
        let mut overwrite =
            mount.get_sync_opts(&conf.client, status.storage_policy.ufs_mtime, status.len);
        overwrite.expected_ufs_mtime = Some(status.storage_policy.ufs_mtime);
        overwrite.expected_len = Some(status.len);
        let err = fs
            .create_with_opts(
                "/mnt/a.txt",
                overwrite,
                OpenFlags::new_create().set_overwrite(true),
            )
            .unwrap_err();
        assert!(err.to_string().contains("links"), "unexpected error: {err}");
    }

    #[test]
    fn resync_overwrite_refuses_a_stale_snapshot() {
        let fs = test_fs("stale-guard");
        let root = temp_root("stale-guard");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        let sync = mount.get_sync_opts(&conf.client, 10, 2);
        fs.create_with_opts("/mnt/a.txt", sync, OpenFlags::new_create())
            .unwrap();

        let status = fs.file_status("/mnt/a.txt").unwrap();
        let mut overwrite = mount.get_sync_opts(&conf.client, 11, 3);
        // The plan saw an older snapshot than the inode now carries.
        overwrite.expected_ufs_mtime = Some(status.storage_policy.ufs_mtime - 1);
        overwrite.expected_len = Some(status.len);
        let err = fs
            .create_with_opts(
                "/mnt/a.txt",
                overwrite,
                OpenFlags::new_create().set_overwrite(true),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("snapshot changed"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn resync_overwrite_refuses_a_plan_whose_inode_is_gone() {
        let fs = test_fs("gone-guard");
        let root = temp_root("gone-guard");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        let sync = mount.get_sync_opts(&conf.client, 10, 2);
        fs.create_with_opts("/mnt/a.txt", sync, OpenFlags::new_create())
            .unwrap();
        fs.delete("/mnt/a.txt", false).unwrap();

        let mut overwrite = mount.get_sync_opts(&conf.client, 11, 3);
        overwrite.expected_ufs_mtime = Some(10);
        overwrite.expected_len = Some(2);
        let err = fs
            .create_with_opts(
                "/mnt/a.txt",
                overwrite,
                OpenFlags::new_create().set_overwrite(true),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("planned inode is gone"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn dry_run_reports_without_mutating() {
        let fs = test_fs("dry-run");
        let root = temp_root("dry-run");
        std::fs::write(root.join("a.txt"), "a1").unwrap();
        let mount = local_mount(&root, "/mnt");
        let conf = ClusterConf::format();
        let start = UfsPath::from_str(&mount.ufs_path).unwrap();

        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        mount_manager.unprotected_add_mount(mount.clone()).unwrap();
        let stats = run_resync(
            &fs,
            &mount_manager,
            &mount,
            &start,
            &conf.client,
            true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(stats.created, 1);
        assert!(matches!(
            fs.file_status("/mnt/a.txt"),
            Err(FsError::FileNotFound(_))
        ));
    }
}
